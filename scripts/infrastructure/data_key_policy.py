"""The one key policy of the data key that a checkout approves: ``render`` writes it from the two committed tables and the deployment facts.

The key policy table (``infra/kms_key_policy.json``) holds the statements of the key policy in the order that ``infra/kms.tf`` writes them: each with its Sid,
the kinds of principal that it names (the account root, the administrator, the project user, a reader role and a writer role), its kms actions, its condition
(``none``, the use through S3, or the use through S3 by the project account) and the stage from which it is in the key policy (``key``: the administrator's
first key policy, ``roles-named``: the one update that names the project roles). The project role table (``infra/kms_key_roles.json``) names the project
roles: the name suffixes of the readers and the writers, each delivery role with the IAM switches that create it, the committed value of each switch and the
lakehouse reader and writer. Both tables are read in a closed shape: anything else is refused (``PolicyRefused``).

``render`` takes the tables and the deployment facts (account, region, project, environment, project user, approved administrators) and the stage, and no
plan, state or live value. It names every principal by its exact ARN, leaves out a statement that names no principal (the lifecycle statement while there is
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

REPO_ROOT = Path(__file__).resolve().parents[2]
POLICY_TABLE = Path("infra/kms_key_policy.json")
ROLE_TABLE = Path("infra/kms_key_roles.json")
KEY, ROLES_NAMED = "key", "roles-named"
# The stages in order: a statement is in the key policy from its stage on.
STAGES = (KEY, ROLES_NAMED)
# The kinds of principal of the key policy, with their display names.
KINDS = {
    "account_root": "the account root",
    "administrator": "the administrator",
    "project_user": "the project user",
    "reader_role": "a reader role",
    "writer_role": "a writer role",
}
CONDITIONS = ("none", "through_s3", "through_s3_in_the_account")
STATEMENT_FIELDS = frozenset({"sid", "principal", "action", "condition", "from_stage"})
ROLE_FIELDS = frozenset({"reader_role", "writer_role", "delivery_writer_role", "lakehouse_role", "delivery_switch"})
LAKEHOUSE_KINDS = frozenset({"reader_role", "writer_role"})
SUFFIX = re.compile(r"[A-Za-z0-9_]+")
SWITCH = re.compile(r"[a-z0-9_]+")
IAM_NAME = re.compile(r"[A-Za-z0-9+=,.@_-]{1,64}")
ADMINISTRATOR = re.compile(r"(user|role)/([A-Za-z0-9_+=,.@-]+/)*([A-Za-z0-9_+=,.@-]+)")
POLICY_TABLE_REFUSAL = (
    f"the key policy table {POLICY_TABLE} cannot be read as a nonempty list of statements, each with exactly the fields {sorted(STATEMENT_FIELDS)}: an "
    f"alphanumeric Sid written once, a nonempty list of distinct principal kinds of {sorted(KINDS)}, a nonempty list of distinct kms actions, a condition of "
    f"{list(CONDITIONS)} and a stage of {list(STAGES)}"
)
ROLE_TABLE_REFUSAL = (
    f"the project role table {ROLE_TABLE} cannot be read as exactly {sorted(ROLE_FIELDS)}: the role name suffixes of the reader_role and the writer_role, "
    "each suffix once, each delivery role with the switches that create it, the committed value of each of those switches (true or false) and the "
    "lakehouse_role names of the reader_role and the writer_role, each a separate project role"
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
GOLDEN_IAM = {"project": "healthcare_hai_prediction", "environment": "dev"}
GOLDEN_FILES = (
    "infra/tests/data_key_policy_key.golden.json",
    "infra/tests/data_key_policy_roles_named.golden.json",
    "infra/iam/tests/data_key_roles.golden.json",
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
    """The project roles of a deployment by name: those that the reader and the writer statements name (``named``, by kind, the delivery roles whose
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
    if not (isinstance(sid, str) and SID.fullmatch(sid)) or principal is None or action is None or condition not in CONDITIONS or stage not in STAGES:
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
        or not all(isinstance(name, str) and IAM_NAME.fullmatch(name) for name in lakehouse.values())
    ):
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    return Tables(statements, readers, writers, {suffix: tuple(names or ()) for suffix, names in needs.items()}, dict(switches), dict(lakehouse))


def project_roles(tables: Tables, project: str, environment: str) -> ProjectRoles:
    """The project roles for a deployment as ``infra/kms.tf`` names them: the lakehouse reader and writer of the role table and
    ``PROJECT_SUFFIX_ENVIRONMENT`` for each suffix, the delivery roles in the order of their suffixes, each named while every switch that it needs is on.
    Two project roles of one name are refused."""

    def names(suffixes: Sequence[str]) -> tuple[str, ...]:
        return tuple(f"{project}_{suffix}_{environment}" for suffix in suffixes)

    delivery = sorted(tables.delivery)
    active = [suffix for suffix in delivery if all(tables.switches[name] for name in tables.delivery[suffix])]
    named = {
        "reader_role": (tables.lakehouse["reader_role"], *names(tables.readers)),
        "writer_role": (tables.lakehouse["writer_role"], *names(tables.writers), *names(active)),
    }
    every = (tables.lakehouse["reader_role"], tables.lakehouse["writer_role"], *names([*tables.readers, *tables.writers, *delivery]))
    if len(set(every)) != len(every):
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    return ProjectRoles(named, every)


def principals(tables: Tables, facts: Facts) -> dict[str, tuple[str, ...]]:
    """The principals of each kind by exact ARN. The administrators, the project user and every project role are separate identities: two of one kind and
    name, whatever the path, are refused."""
    if not all(ADMINISTRATOR.fullmatch(name) for name in facts.administrators):
        raise PolicyRefused("an approved administrator is not role/NAME or user/NAME")
    roles = project_roles(tables, facts.project, facts.environment)
    identities = [f"{name.split('/', 1)[0]}/{name.rsplit('/', 1)[1]}" for name in facts.administrators]
    identities += [f"user/{facts.project_user}", *(f"role/{name}" for name in roles.every)]
    if len(set(identities)) != len(identities):
        raise PolicyRefused(IDENTITY_REFUSAL)
    arn = f"arn:aws:iam::{facts.account}:"
    return {
        "account_root": (f"{arn}root",),
        "administrator": tuple(f"{arn}{name}" for name in facts.administrators),
        "project_user": (f"{arn}user/{facts.project_user}",),
        "reader_role": tuple(f"{arn}role/{name}" for name in roles.named["reader_role"]),
        "writer_role": tuple(f"{arn}role/{name}" for name in roles.named["writer_role"]),
    }


def render(tables: Tables, facts: Facts, stage: str) -> dict[str, Any]:
    """The key policy that the tables approve for the deployment ``facts`` at ``stage``: every statement of the table from its stage on, in the table's
    order, an Allow of its actions on the key (``Resource`` ``*``) to the principals of its kinds by ARN, with its condition. A statement that names no
    principal is left out."""
    if stage not in STAGES:
        raise PolicyRefused(f"no stage {stage!r}: the stages are {list(STAGES)}")
    named = principals(tables, facts)
    through_s3 = {"kms:ViaService": f"s3.{facts.region}.amazonaws.com"}
    conditions = {"through_s3": {"StringEquals": through_s3}, "through_s3_in_the_account": {"StringEquals": {**through_s3, "kms:CallerAccount": facts.account}}}
    statements = []
    for statement in tables.statements:
        arns = [arn for kind in statement.principal for arn in named[kind]]
        if STAGES.index(statement.from_stage) > STAGES.index(stage) or not arns:
            continue
        rendered: dict[str, Any] = {"Sid": statement.sid, "Effect": "Allow", "Principal": {"AWS": arns}, "Action": list(statement.action), "Resource": "*"}
        if statement.condition != "none":
            rendered["Condition"] = conditions[statement.condition]
        statements.append(rendered)
    return {"Version": "2012-10-17", "Statement": statements}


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
    key_file, named_file, roles_file = (Path(name) for name in GOLDEN_FILES)
    return {key_file: encoded(policies[KEY]), named_file: encoded(policies[ROLES_NAMED]), roles_file: encoded(role_uses(tables, **GOLDEN_IAM))}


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
