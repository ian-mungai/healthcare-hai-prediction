"""The closed form of a policy document: ``parse_policy`` reads an identity, trust or resource policy into ``PolicyStatement`` values and refuses every shape
outside the form (another version, a key written twice, a JSON constant such as NaN, an unknown field or operator). The data key cutover reads the key
policies it judges with it, and the loopback stand-in of ``state_migration_s3_stand_in`` reads every document that a request stores."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, NoReturn, cast

# The closed form of a policy document: the action, resource, Sid and condition operator forms of the IAM policy grammar and the principal kinds of the project.
ACTION = re.compile(r"\*|[A-Za-z0-9*?-]+:[A-Za-z0-9*?]+")
RESOURCE = re.compile(r"\*|arn:[^:\s]+:[^:\s]*:[^:\s]*:[^:\s]*:\S+")
SID = re.compile(r"[A-Za-z0-9]+")
PRINCIPAL_KINDS = {"AWS", "Federated", "Service"}
OPERATOR = re.compile(
    r"(ForAnyValue:|ForAllValues:)?(Null|(String(Not)?Equals(IgnoreCase)?|String(Not)?Like|Numeric(Not)?Equals|Numeric(Less|Greater)Than(Equals)?"
    r"|Date(Not)?Equals|Date(Less|Greater)Than(Equals)?|Bool|BinaryEquals|(Not)?IpAddress|Arn(Not)?(Equals|Like))(IfExists)?)"
)


class PolicyFormError(ValueError):
    """A policy document outside the closed form of ``parse_policy``."""


@dataclass(frozen=True)
class PolicyStatement:
    """One statement of a policy document in its closed form. ``principal`` is ``"*"``, the principals by kind or ``None`` in an identity policy; ``actions``
    and ``resources`` hold the patterns of ``Action`` or ``NotAction`` and of ``Resource`` or ``NotResource`` (none in a trust document)."""

    sid: str | None
    effect: str
    principal: str | dict[str, tuple[str, ...]] | None
    actions: tuple[str, ...]
    not_action: bool
    resources: tuple[str, ...]
    not_resource: bool
    conditions: dict[str, dict[str, tuple[str | int | float | bool, ...]]]


def strings(value: object, where: str) -> tuple[str, ...]:
    """A policy field that holds one nonempty string or a nonempty list of them; any other shape is refused."""
    items = value if isinstance(value, list) else [value]
    if not items or not all(isinstance(item, str) and item for item in items):
        raise PolicyFormError(f"{where} is not a nonempty string or a nonempty list of nonempty strings")
    return tuple(cast(list[str], items))


def no_constant(name: str) -> NoReturn:
    raise PolicyFormError(f"{name} is not a JSON number")


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    if len({key for key, _ in pairs}) != len(pairs):
        raise PolicyFormError("a key is written twice")
    return dict(pairs)


def parse_policy(text: str, kind: str) -> tuple[PolicyStatement, ...]:
    """The statements of a policy document in their closed form. ``kind`` is ``identity`` (no principal, a resource), ``trust`` (a principal, no resource) or
    ``resource`` (a bucket or key policy: a principal and a resource). Every shape outside this form is refused: another version, a key written twice, an
    empty or missing statement list, an unknown field, a missing or doubled action or resource field, an empty or non-string action, resource or principal
    collection, an action or resource outside the IAM form, ``NotPrincipal``, a principal kind other than AWS, Federated and Service, a Sid that is not
    alphanumeric or is written twice, and a condition that is not a nonempty object of known operators, each a nonempty object of keys whose values are
    scalars or nonempty lists of scalars."""
    try:
        document = json.loads(text, object_pairs_hook=unique_keys, parse_constant=no_constant)
    except PolicyFormError:
        raise
    except ValueError as error:
        raise PolicyFormError(f"no JSON: {error}") from None
    if not isinstance(document, dict) or set(document) != {"Version", "Statement"} or document["Version"] != "2012-10-17":
        raise PolicyFormError("not an object of Version 2012-10-17 and Statement")
    statements = document["Statement"]
    if not isinstance(statements, list) or not statements or not all(isinstance(statement, dict) for statement in statements):
        raise PolicyFormError("Statement is not a nonempty list of objects")
    principal_field, resource_field = kind in ("trust", "resource"), kind in ("identity", "resource")
    allowed = {"Sid", "Effect", "Action", "NotAction", "Condition"} | ({"Principal"} if principal_field else set())
    allowed |= {"Resource", "NotResource"} if resource_field else set()
    parsed = []
    for number, statement in enumerate(statements):
        where = f"statement {number}"
        if unknown := sorted(set(statement) - allowed):
            raise PolicyFormError(f"{where} has {unknown}")
        if len({"Action", "NotAction"} & set(statement)) != 1 or principal_field != ("Principal" in statement):
            raise PolicyFormError(f"{where} has not exactly one action field or its principal field is wrong")
        if resource_field and len({"Resource", "NotResource"} & set(statement)) != 1:
            raise PolicyFormError(f"{where} has not exactly one resource field")
        sid = statement.get("Sid")
        if "Sid" in statement and not (isinstance(sid, str) and SID.fullmatch(sid)):
            raise PolicyFormError(f"{where} has a Sid that is not alphanumeric")
        if statement.get("Effect") not in ("Allow", "Deny"):
            raise PolicyFormError(f"{where} has no Effect of Allow or Deny")
        not_action, not_resource = "NotAction" in statement, "NotResource" in statement
        actions = strings(statement["NotAction" if not_action else "Action"], f"{where} action")
        if not all(ACTION.fullmatch(action) for action in actions):
            raise PolicyFormError(f"{where} has an action outside the IAM form")
        resources = strings(statement["NotResource" if not_resource else "Resource"], f"{where} resource") if resource_field else ()
        if not all(RESOURCE.fullmatch(resource) for resource in resources):
            raise PolicyFormError(f"{where} has a resource outside the IAM form")
        parsed.append(
            PolicyStatement(
                sid=sid,
                effect=statement["Effect"],
                principal=parsed_principal(statement["Principal"], where) if principal_field else None,
                actions=actions,
                not_action=not_action,
                resources=resources,
                not_resource=not_resource,
                conditions=parsed_conditions(statement["Condition"], where) if "Condition" in statement else {},
            )
        )
    sids = [statement.sid for statement in parsed if statement.sid is not None]
    if len(set(sids)) != len(sids):
        raise PolicyFormError("a Sid is written twice")
    return tuple(parsed)


def parsed_principal(value: object, where: str) -> str | dict[str, tuple[str, ...]]:
    if value == "*":
        return "*"
    if not isinstance(value, dict) or not value or not set(value) <= PRINCIPAL_KINDS:
        raise PolicyFormError(f"{where} has a principal that is not * or a nonempty object of AWS, Federated and Service")
    return {name: strings(found, f"{where} principal {name}") for name, found in value.items()}


def parsed_conditions(value: object, where: str) -> dict[str, dict[str, tuple[str | int | float | bool, ...]]]:
    if not isinstance(value, dict) or not value:
        raise PolicyFormError(f"{where} has a condition that is not a nonempty object")
    conditions: dict[str, dict[str, tuple[str | int | float | bool, ...]]] = {}
    for operator, keys in value.items():
        if not OPERATOR.fullmatch(operator) or not isinstance(keys, dict) or not keys:
            raise PolicyFormError(f"{where} has a condition operator that is unknown or not a nonempty object")
        conditions[operator] = {}
        for key, found in keys.items():
            items = found if isinstance(found, list) else [found]
            if not key or not items or not all(isinstance(item, str | int | float) for item in items):
                raise PolicyFormError(f"{where} has a condition value that is not a scalar or a nonempty list of scalars")
            conditions[operator][key] = tuple(items)
    return conditions
