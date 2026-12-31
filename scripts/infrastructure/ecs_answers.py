"""The checks that the replies of four ECS operations and the closing line of the setup log pass before a host session decides from them.

The operations are update-service with a new deployment, describe-services, list-tasks and describe-tasks. The reply of an update-service call that only sets
the wanted count is not used. The replies of run-task, of the two container instance operations and of describe-task-definition pass no reader here.

Each reader takes one reply and what was asked for, and it answers only the asked items. A reply that lacks a demanded field, holds another type or does not
answer exactly what was asked raises ``refuse`` with the field: a value is never defaulted, so an omitted list is no empty list. A reader demands only what
every state of a service or a task has. ``rolloutState``, ``rolloutStateReason``, ``startedBy`` and ``exitCode`` can be absent, which means "not yet".

Accepted limit: a reply that ECS documents as impossible and that agrees with its own request is not looked for. Examples are one deployment ID listed twice
in a service, a listed task of another service group, a MISSING entry whose ARN names another service and a data line beside an empty line of one database.

Each caller passes ``refuse``, which turns the problem into its own error, as in ``s3_listing``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Sequence
from typing import Any

Refuse = Callable[[str], Exception]
MISSING = "MISSING"  # the reason of a failure entry for a service that ECS does not have
ECS_ARN = r"arn:aws[a-z-]*:ecs:[a-z0-9-]+:[0-9]{12}:"
CONTAINER_INSTANCE_ARN = re.compile(ECS_ARN + r"container-instance/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)?")
TASK_ARN = re.compile(ECS_ARN + r"task/(?:[A-Za-z0-9_-]+/)?[A-Za-z0-9_-]+")  # the long form with the cluster name, and the short form of older accounts
TASK_DEFINITION_ARN = re.compile(ECS_ARN + r"task-definition/([A-Za-z0-9_-]+):[1-9][0-9]*")
TASK_STATES = frozenset({"PROVISIONING", "PENDING", "ACTIVATING", "RUNNING", "DEACTIVATING", "STOPPING", "DEPROVISIONING", "STOPPED", "DELETED"})
# The last line of infra/services/scripts/pg_databases.sh: a log without it is not whole. It names the owed ID of the newest restore on the data volume. Only
# this line with the word none says that no restore owes a catalog recovery: a missing task, container, log or line never does.
SETUP_CLOSING_LINE = re.compile(r"postgres_databases: setup complete, catalog recovery owed (none|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})")


def is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def is_text(value: object) -> bool:
    return isinstance(value, str)


def is_token(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def is_list(value: object) -> bool:
    return isinstance(value, list)


def is_object(value: object) -> bool:
    return isinstance(value, dict)


def one_group(value: object) -> bool:
    return isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict)


def arns_matching(pattern: re.Pattern[str]) -> Callable[[object], bool]:
    return lambda value: isinstance(value, list) and all(isinstance(item, str) and pattern.fullmatch(item) is not None for item in value)


def matches(pattern: re.Pattern[str]) -> Callable[[object], bool]:
    return lambda value: isinstance(value, str) and pattern.fullmatch(value) is not None


# The shape of every checked reply: field, its check, and whether a reply without it is a mismatch (a field that may be absent is checked when present).
Shape = dict[str, tuple[Callable[[object], bool], bool]]
TASK_STATE: Shape = {
    "taskArn": (matches(TASK_ARN), True),
    "lastStatus": (lambda value: isinstance(value, str) and value in TASK_STATES, True),
    "taskDefinitionArn": (matches(TASK_DEFINITION_ARN), True),
}
SHAPES: dict[str, Shape] = {
    "groups": {"AutoScalingGroups": (one_group, True)},
    "group": {"AutoScalingGroupName": (is_text, True), "DesiredCapacity": (is_int, True), "Instances": (is_list, True)},
    "container_instances": {"containerInstanceArns": (arns_matching(CONTAINER_INSTANCE_ARN), True), "nextToken": (is_token, False)},
    "task_page": {"taskArns": (arns_matching(TASK_ARN), True), "nextToken": (is_token, False)},
    "task_description": {"tasks": (is_list, True), "failures": (is_list, True)},
    "task": {**TASK_STATE, "group": (is_text, True)},
    "task_state": {**TASK_STATE, "desiredStatus": (is_token, True), "containers": (is_list, True), "startedBy": (is_text, False)},
    "container": {"name": (is_token, True), "lastStatus": (is_token, True), "exitCode": (is_int, False)},
    "service_update": {"service": (is_object, True)},
    "service_description": {"services": (is_list, True), "failures": (is_list, True)},
    "service": {
        "serviceName": (is_token, True),
        "desiredCount": (is_int, True),
        "runningCount": (is_int, True),
        "pendingCount": (is_int, True),
        "deployments": (is_list, True),
    },
    "deployment": {"id": (is_token, True), "status": (is_token, True), "taskDefinition": (is_token, True)},
}


def validated(reply: object, shape: str, refuse: Refuse) -> dict[str, Any]:
    """The reply when it has the exact shape ``SHAPES`` names for it, else ``refuse``: a reply that is not what the caller expects is no evidence. A value is
    never defaulted: an omitted list is a mismatch, not an empty list."""
    if not isinstance(reply, dict):
        raise refuse(f"the {shape} reply is not an object")
    for name, (valid, required) in SHAPES[shape].items():
        if name not in reply:
            if required:
                raise refuse(f"the {shape} reply lacks {name}")
        elif not valid(reply[name]):
            raise refuse(f"the {shape} reply has an invalid {name}")
    return reply


def by_name(items: Iterable[dict[str, Any]], what: str, refuse: Refuse) -> dict[str, dict[str, Any]]:
    """The items by their name. A name that comes twice is refused, because the second item would hide the first."""
    listed = list(items)
    found = {str(item.get("name")): item for item in listed}
    if len(found) != len(listed):
        raise refuse(f"{what} name one more than once")
    return found


def service_of(reply: object, refuse: Refuse) -> dict[str, Any]:
    """One service with its deployments, each in its shape."""
    service = validated(reply, "service", refuse)
    for deployment in service["deployments"]:
        validated(deployment, "deployment", refuse)
    return service


def update_answer(reply: object, name: str, refuse: Refuse) -> dict[str, Any]:
    """The service ``name`` as update-service shows it after the change."""
    service = service_of(validated(reply, "service_update", refuse)["service"], refuse)
    if service["serviceName"] != name:
        raise refuse("the service reply has the serviceName of another service")
    return service


def services_answer(reply: object, asked: Sequence[str], refuse: Refuse) -> dict[str, dict[str, Any]]:
    """The described services by name. Every asked service is described once or has one ``MISSING`` entry, and nothing else is in the reply."""
    described = validated(reply, "service_description", refuse)
    services = [service_of(item, refuse) for item in described["services"]]
    if any(not isinstance(item, dict) or item.get("reason") != MISSING for item in described["failures"]):
        raise refuse("the failures hold an entry other than MISSING")
    found = {str(service["serviceName"]): service for service in services}
    if not set(found) <= set(asked) or len(found) != len(services) or len(services) + len(described["failures"]) != len(asked):
        raise refuse("the services and the MISSING entries are not each asked service once")
    return found


def task_page(reply: object, refuse: Refuse) -> list[str]:
    """The listed task ARNs of a whole listing, each once."""
    page = validated(reply, "task_page", refuse)
    if "nextToken" in page:
        raise refuse("the task_page reply has a nextToken, so the listing was not read to its end")
    arns: list[str] = page["taskArns"]
    if len(set(arns)) != len(arns):
        raise refuse("the taskArns name a task more than once")
    return arns


def tasks_answer(reply: object, asked: Sequence[str], refuse: Refuse) -> list[dict[str, Any]]:
    """The asked tasks in the asked order. Each is described once, with every container once, and nothing else is in the reply."""
    described = validated(reply, "task_description", refuse)
    if described["failures"]:
        raise refuse("the failures are not empty")
    tasks = {str(validated(task, "task_state", refuse)["taskArn"]): task for task in described["tasks"]}
    if set(tasks) != set(asked) or len(described["tasks"]) != len(asked):
        raise refuse("the tasks are not each asked task once")
    for task in tasks.values():
        by_name([validated(container, "container", refuse) for container in task["containers"]], "the containers of a task", refuse)
    return [tasks[arn] for arn in asked]


def closing_value(lines: Iterable[str], refuse: Refuse) -> str:
    """The one value that every closing line of the setup log names. CloudWatch can store a batch of lines twice, so the same line may come again."""
    values = {found.group(1) for found in map(SETUP_CLOSING_LINE.fullmatch, lines) if found is not None}
    if len(values) != 1:
        raise refuse("its closing lines name more than one value" if values else "it has no closing line")
    return values.pop()
