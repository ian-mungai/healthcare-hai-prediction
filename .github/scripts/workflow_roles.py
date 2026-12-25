"""Refuse a workflow or composite action that assumes an AWS role outside the listed jobs, environments, secrets and checks, or that reads a variable that
is not listed.

``.github/scripts/workflow_input_cases.sh`` runs this file from the repository root and holds the listed rows, each as
``environment|file|job|secrets`` with the role secret first::

    .venv/bin/python .github/scripts/workflow_roles.py <root> [--check-script <file>] <row>...

Every YAML file below ``<root>/.github`` is parsed, so the spelling of a value, its quotes and an alias make no difference, and a rule holds for the job that
a step is in and not for its file. Every key and value stays the text that the file holds, as GitHub reads it: ``on`` and ``yes`` are two job names and not
one truth value. A role operation is a step that uses the credentials action (any owner, version or case) or that has the input ``role-to-assume``. Each one
must be in a listed job, in the environment of its row, and take exactly the role secret of its row. The step right before it must check that secret: it holds
a name, the secret alone in ``env`` and a script without an expression, and no condition. The role step itself holds only a name, an ID, its action and the
inputs, so no condition starts it after a failed check, and one input masks the account number in the log. Each listed job has exactly one role operation and
reads every secret of its row. A text of a file that names an assume-role call (the AWS CLI, an API action or an SDK method) is refused anywhere, because no
job makes such a call. A file that does not parse and a key that stands twice in one mapping are refused.

GitHub prints a variable in the public log. So the word ``vars`` stands in a file only as the plain name of a variable of ``VARIABLES`` (``vars.NAME``), and a
role ARN or the Docker ID comes from a secret. This rule, the one for role calls and the one that refuses the names of the credentials action and its role
input outside a role operation read every key and every value as plain text: it makes no difference how GitHub would read the text.

``--check-script`` prints the script of the step that checks the role secret of a listed file, so that the caller can run it.
"""

from __future__ import annotations

import argparse
import importlib
import re
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NamedTuple

yaml = importlib.import_module("yaml")

CREDENTIALS_ACTION = "configure-aws-credentials"
ROLE_INPUT = "role-to-assume"
MASK_INPUT = "mask-aws-account-id"
ROLE_WORDS = re.compile(f"{CREDENTIALS_ACTION}|{ROLE_INPUT}", re.IGNORECASE)
DIRECT_CALL = re.compile(r"assume[-_]?role", re.IGNORECASE)
ROLE_STEP_KEYS = {"name", "id", "uses", "with"}
# The variables that a workflow may read. None of them names an account or a person.
VARIABLES = {
    "AWS_REGION",
    "CODE_RUN_PARAMETER",
    "DEPLOY_ENVIRONMENT",
    "DHI_TOKEN_SECRET_NAME",
    "ECS_CLUSTER_NAME",
    "OIDC_DELIVERY_ENABLED",
    "PROJECT_NAME",
}
VARIABLE_READ = re.compile(r"\bvars\b(?:\.([A-Za-z0-9_-]+))?", re.IGNORECASE)
UNLISTED = "assumes a role and is not in identifying_settings, so no case tests its check of the role secret"


class Row(NamedTuple):
    """One listed job: its environment, its file, its name and the secrets that it reads, the role secret first."""

    environment: str
    file: str
    job: str
    secrets: tuple[str, ...]


class Operation(NamedTuple):
    """One role operation: its file, the job it is in (None outside a job's steps), its place, its roles, the step right before it, whether it holds only
    the keys of ``ROLE_STEP_KEYS`` and whether it masks the account number."""

    file: str
    job: str | None
    place: str
    roles: list[Any]
    before: Any
    plain: bool
    masked: bool


def row(text: str) -> Row:
    """The listed row that ``text`` writes as ``environment|file|job|secrets``."""
    environment, file, job, secrets = text.split("|")
    return Row(environment, file, job, tuple(secrets.split()))


def secret(name: str) -> str:
    """The expression that reads the secret ``name``."""
    return f"${{{{ secrets.{name} }}}}"


def refuse_repeated_keys(node: Any) -> None:
    """Raise ValueError for a key that stands more than once in one mapping, of which the parser keeps the last value only."""
    if isinstance(node, yaml.MappingNode):
        names = [key.value for key, _ in node.value if isinstance(key, yaml.ScalarNode)]
        for name in names:
            if names.count(name) > 1:
                raise ValueError(f"the key {name} stands more than once in one mapping")
        for _, value in node.value:
            refuse_repeated_keys(value)
    elif isinstance(node, yaml.SequenceNode):
        for item in node.value:
            refuse_repeated_keys(item)


def load(path: Path) -> dict[Any, Any]:
    """The mapping that a workflow or action file holds. Raise ValueError for a file that does not parse or holds something else."""
    text = path.read_bytes()
    try:
        refuse_repeated_keys(yaml.compose(text, Loader=yaml.BaseLoader))
        document = yaml.load(text, Loader=yaml.BaseLoader)
    except yaml.YAMLError as error:
        raise ValueError(f"does not parse: {' '.join(str(error).split())}") from error
    if not isinstance(document, dict):
        raise ValueError("holds no mapping")
    return document


def places(value: Any, path: tuple[Any, ...] = ()) -> Iterator[tuple[tuple[Any, ...], Any]]:
    """Every value of a parsed file with the keys and positions that lead to it. An alias is read at each place that uses it."""
    yield path, value
    if isinstance(value, dict):
        items: Any = value.items()
    else:
        items = enumerate(value) if isinstance(value, list) else ()
    for key, item in items:
        yield from places(item, (*path, key))


def texts(document: dict[Any, Any]) -> Iterator[tuple[str, str]]:
    """The place and the text of every key and every value of a parsed file."""
    for path, value in places(document):
        for text in value if isinstance(value, dict) else [value]:
            if isinstance(text, str):
                yield ".".join(map(str, path)), text


def operations(file: str, document: dict[Any, Any]) -> Iterator[Operation]:
    """Every role operation of a parsed file."""
    for path, value in places(document):
        if not isinstance(value, dict):
            continue
        inputs = value.get("with")
        # GitHub reads the names of inputs in any case.
        roles = [role for name, role in inputs.items() if str(name).lower() == ROLE_INPUT] if isinstance(inputs, dict) else []
        if not roles and CREDENTIALS_ACTION not in str(value.get("uses")).lower():
            continue
        masked = isinstance(inputs, dict) and inputs.get(MASK_INPUT) == "true"
        job, before = None, None
        if len(path) == 4 and path[0] == "jobs" and path[2] == "steps":
            job, position = path[1], path[3]
            before = document["jobs"][job]["steps"][position - 1] if position else None
        yield Operation(file, job, f"{file}: {'.'.join(map(str, path))}", roles, before, set(value) <= ROLE_STEP_KEYS, masked)


def checks_the_secret(step: Any, name: str) -> bool:
    """Whether ``step`` always runs a script that gets the secret ``name`` and nothing else."""
    return isinstance(step, dict) and set(step) == {"name", "env", "run"} and step["env"] == {name: secret(name)} and "${{" not in str(step["run"])


def job_problems(listed: Row, document: dict[Any, Any], found: list[Operation]) -> Iterator[str]:
    """What is wrong with one listed job, whose role operations are ``found``."""
    label, role = f"{listed.file}: job {listed.job}", listed.secrets[0]
    if len(found) != 1:
        yield f"{label} assumes a role {len(found)} times, not once"
    jobs = document.get("jobs")
    job = jobs.get(listed.job) if isinstance(jobs, dict) else None
    if not isinstance(job, dict):
        yield f"{label} does not exist"
        return
    environment = job.get("environment")
    if isinstance(environment, dict):
        environment = environment.get("name")
    if environment != listed.environment:
        yield f"{label} runs in the environment {environment!r}, not {listed.environment}"
    read = [value for _, value in places(job) if isinstance(value, str)]
    for name in listed.secrets:
        if secret(name) not in read:
            yield f"{label} does not read secrets.{name}"
    for operation in found:
        if not operation.plain:
            yield f"{operation.place}: the credentials step holds more than a name, an ID, its action and its inputs"
        if not operation.masked:
            yield f"{operation.place}: the credentials step does not mask the account number"
        if operation.roles != [secret(role)]:
            yield f"{operation.place} does not assume secrets.{role}"
        if not checks_the_secret(operation.before, role):
            yield f"{operation.place}: no step checks the secret {role} right before the credentials action"


def main() -> int:
    """Check the files below the root against the rows. Print the asked check script when nothing is wrong."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("root", type=Path)
    parser.add_argument("--check-script", metavar="FILE")
    parser.add_argument("rows", type=row, nargs="+")
    args = parser.parse_args()
    problems: list[str] = []
    documents: dict[str, dict[Any, Any]] = {}
    for path in sorted((args.root / ".github").rglob("*")):
        if path.suffix.lower() not in (".yml", ".yaml") or path.is_dir():
            continue
        file = path.relative_to(args.root).as_posix()
        try:
            documents[file] = load(path)
        except ValueError as error:
            problems.append(f"{file}: {error}")
    found = [operation for file, document in documents.items() for operation in operations(file, document)]
    jobs = {(listed.file, listed.job) for listed in args.rows}
    problems += [f"{operation.place}: {UNLISTED}" for operation in found if (operation.file, operation.job) not in jobs]
    role_places = {operation.place for operation in found}
    for file, document in documents.items():
        for place, text in texts(document):
            # The names stand in the ``uses`` value or as a key of ``with``, one level below the step.
            if ROLE_WORDS.search(text) and f"{file}: {place}".rpartition(".")[0] not in role_places:
                problems.append(f"{file}: {place} names the credentials action or its role input outside a role operation")
            if any(variable.group(1) not in VARIABLES for variable in VARIABLE_READ.finditer(text)):
                problems.append(f"{file}: {place} reads a variable that is not listed, which GitHub prints in the public log")
            if DIRECT_CALL.search(text):
                problems.append(f"{file}: {place} assumes a role outside the credentials action, so no case tests its check of the role secret")
    scripts = {}
    for listed in args.rows:
        own = [operation for operation in found if (operation.file, operation.job) == (listed.file, listed.job)]
        wrong = list(job_problems(listed, documents.get(listed.file, {}), own))
        problems += wrong
        if not wrong:
            scripts[listed.file] = own[0].before["run"]
    if args.check_script and args.check_script not in scripts:
        problems.append(f"{args.check_script}: no listed job of this file has a check of its role secret")
    if problems:
        sys.stderr.write("\n".join(problems) + "\n")
        return 1
    if args.check_script:
        sys.stdout.write(scripts[args.check_script])
    return 0


if __name__ == "__main__":
    sys.exit(main())
