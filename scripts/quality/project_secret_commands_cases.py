"""Offline case of the commands that a person copies: those that ``create_project_secrets`` prints and those of the documents of a new setup.

``run_secret_store_e2e`` runs it with the cases of the store. It reads the options of each command and starts none of them. No module may import
the orchestration scripts, so ``trigger_dag_cases`` checks the start of a DAG that the list prints.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import inspect
import io
import itertools
import re
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Any

from infra.iam.scripts import manage_policies, render_policy
from scripts.infrastructure import (
    access_logging,
    aws_tasks,
    create_airflow_admin_password,
    create_model_api_redis_password,
    create_polaris_db_password,
    create_postgres_exporter_password,
    create_project_secrets,
    create_redis_exporter_password,
    create_serving_secrets,
    data_key_cutover,
    data_key_policy,
    external_secrets,
    host_session,
    mlflow_reader_setup,
    openmetadata_secrets,
    render_project_config,
    secret_metadata_apply,
    state_migration,
)
from scripts.infrastructure.project_secrets_cases import scene
from scripts.infrastructure.secret_store_cases import DATA_KEY, Case
from scripts.lakehouse import catalog, gold_writer_setup, silver_writer_setup
from scripts.quality import install_dvc, upgrade_environments

DOCUMENTS = ("README.md", "docs/terraform_state_migration.md")
PYTHON_COMMAND = re.compile(r"""(?:[A-Z_]+=(?:"[^"]*"|<[^>]*>|\S+)\ )*\S+\ -m\ (?:scripts|infra)\.[^`\n]*""")
SHELL_COMMAND = re.compile(r"(?:bash )?(scripts/[\w/]+\.sh)((?: [^`\n]*)?)")
# A usable value for each placeholder of the commands, and the key for a command that reads it from the storage stack.
FILLED = {
    '"$(terraform -chdir=infra output -raw data_key_arn)"': DATA_KEY,
    "<the key ARN>": DATA_KEY,
    "<run ID>": "bronze_0123abcd",
    "<project profile>": "example",
    "<project-name>": "example-project",
    "<admin>": "example",
    "<region>": "us-west-2",
    "<SHA-256>": "0" * 64,
    "<digest>": "0" * 64,
    "<after>": "2026-01-01T00:00:00Z",
    "<job>": "bronze_load",
    "<stack>": "iam",
    "<stage>": "key",
    "<the saved plan>": "/example/plan",
    "<new folder>": "/example/policies",
}
# Every command that the list or a document names. They are imported by name, so that no command is looked for at run time.
COMMANDS: dict[str, Any] = {
    module.__name__: module
    for module in (
        access_logging,
        aws_tasks,
        catalog,
        create_airflow_admin_password,
        create_model_api_redis_password,
        create_polaris_db_password,
        create_postgres_exporter_password,
        create_project_secrets,
        create_redis_exporter_password,
        create_serving_secrets,
        data_key_cutover,
        data_key_policy,
        external_secrets,
        gold_writer_setup,
        host_session,
        install_dvc,
        manage_policies,
        mlflow_reader_setup,
        openmetadata_secrets,
        render_policy,
        render_project_config,
        secret_metadata_apply,
        silver_writer_setup,
        state_migration,
        upgrade_environments,
    )
}
# How a command reads its options where that is not the function ``build_parser`` alone.
OPTIONS: dict[str, Callable[[Any, list[str]], argparse.Namespace]] = {
    "scripts.infrastructure.state_migration": lambda module, arguments: module.parse(arguments),
    "scripts.infrastructure.secret_metadata_apply": lambda module, arguments: module.command_line().parse_args(arguments),
    "scripts.infrastructure.create_serving_secrets": lambda module, arguments: module.parser().parse_args(arguments),
    "scripts.lakehouse.silver_writer_setup": lambda module, arguments: module.polaris_writer.build_parser("").parse_args(arguments),
    "scripts.lakehouse.gold_writer_setup": lambda module, arguments: module.polaris_writer.build_parser("").parse_args(arguments),
}
# The modules that write a secret under the key that ``DATA_KEY_ARN`` names, and find it nowhere else.
KEY_FROM_THE_ENVIRONMENT = {
    "scripts.infrastructure.mlflow_reader_setup",
    "scripts.infrastructure.openmetadata_secrets",
    "scripts.infrastructure.create_serving_secrets",
    "scripts.lakehouse.catalog",
    "scripts.lakehouse.silver_writer_setup",
    "scripts.lakehouse.gold_writer_setup",
    *(f"scripts.infrastructure.create_{name}_password" for name in ("airflow_admin", "model_api_redis", "polaris_db", "postgres_exporter", "redis_exporter")),
}


def unknown_words(module: Any, arguments: list[str]) -> list[str]:
    """The words of a command that the parser in ``main`` does not define. The code of these modules is part of the reviewed version of each collector, so
    the parser stays inside ``main``, which no case starts, and its definition is read instead."""
    main = next(node for node in ast.parse(inspect.getsource(module)).body if isinstance(node, ast.FunctionDef) and node.name == "main")
    options = itertools.takewhile(lambda statement: not isinstance(statement, ast.Try), main.body[1:])
    defined = {node.value for statement in options for node in ast.walk(statement) if isinstance(node, ast.Constant)} | {*getattr(module, "STAGES", ())}
    return [word for word in arguments if word not in defined and word not in (*FILLED.values(), "role/NAME")]


def refusal(module_name: str, arguments: list[str], environment: dict[str, str]) -> str:
    """Why the command refuses these options or settings before its work, or nothing. A command that has no parser takes no option."""
    module = COMMANDS.get(module_name)
    if module is None:
        return "a command that this case does not know"
    options: Any = None
    if module_name in OPTIONS:
        options = OPTIONS[module_name](module, arguments)
    elif hasattr(module, "build_parser"):
        options = module.build_parser().parse_args(arguments)
    elif arguments and "add_argument" in inspect.getsource(module):
        if unknown := unknown_words(module, arguments):
            return f"its parser does not define {', '.join(unknown)}"
    elif arguments:
        return "it takes no option"
    if module_name.endswith(".host_session") and options.command == "catalog-setup":
        module.catalog_command(options.step, options.identity, options.namespace_approval, options.seconds, options.dry_run)
    if module_name.endswith(".mlflow_reader_setup") and not module.LOOPBACK_REGISTRY.fullmatch(environment.get("MLFLOW_TRACKING_URI", "")):
        return "MLFLOW_TRACKING_URI must be the port forward"
    if module_name.endswith(".mlflow_reader_setup") and not {"AWS_PROFILE", "AWS_REGION"} <= environment.keys():
        return "it takes the profile and the region from the environment alone"
    if module_name in KEY_FROM_THE_ENVIRONMENT and environment.get("DATA_KEY_ARN") != DATA_KEY:
        return "DATA_KEY_ARN is missing"
    return ""


def command_problem(command: str) -> str:
    """Why the command that a person copies is refused before its work, or nothing."""
    for placeholder, value in FILLED.items():
        command = command.replace(placeholder, value)
    if "<" in command:
        return "a placeholder that this case does not know"
    words = shlex.split(command, comments=True)
    at, printed = words.index("-m"), io.StringIO()
    with contextlib.redirect_stderr(printed), contextlib.redirect_stdout(printed):
        try:
            return refusal(words[at + 1], words[at + 2 :], dict(word.split("=", 1) for word in words[: at - 1]))
        except SystemExit:
            return printed.getvalue().strip().splitlines()[-1]


def shell_problem(root: Path, script: str, arguments: str) -> str:
    """Why a documented shell command is refused, or nothing. ``host.sh`` hands its options to a Python command; every other script, or a Python
    command that it starts, must read each of them."""
    if script == "scripts/host.sh":
        return command_problem(f"python -m scripts.infrastructure.host_session{arguments}")
    if not (root / script).is_file():
        return "there is no such script"
    code = "\n".join(line for line in (root / script).read_text(encoding="utf-8").splitlines() if not line.lstrip().startswith("#"))
    code += "".join((root / f"{name.replace('.', '/')}.py").read_text(encoding="utf-8") for name in re.findall(r"-m (scripts(?:\.\w+)+)", code))
    unknown = [option for option in re.findall(r"(?<= )--[a-z][a-z-]*", arguments) if not re.search(rf"(?<![\w-]){option}(?![\w-])", code)]
    return f"the script reads no {', '.join(unknown)}" if unknown else ""


def every_command_can_be_copied(root: Path) -> dict[str, bool]:
    """Each command that the list prints, and each one of the documents of a new setup, has the options and settings that it needs. None is run."""
    listed = {step.command for step in create_project_secrets.CREATED} | {step.command for step in create_project_secrets.LATER}
    with scene(root) as made:
        _, text = made.run("--list")
    documented = {command: path for path in DOCUMENTS for command in PYTHON_COMMAND.findall((root / path).read_text(encoding="utf-8"))}
    checks = {
        "the list prints each command whole": all(re.search(rf"(?:: |\(){re.escape(command)}(?:$|; )", text, re.MULTILINE) for command in listed),
        "each document names commands": set(documented.values()) == set(DOCUMENTS),
    }
    here = {command: "the list" for command in listed if " -m scripts.orchestration.trigger_dag " not in command}
    for command, source in (here | documented).items():
        problem = command_problem(command)
        checks[f"{source}: {command}{' -> ' if problem else ''}{problem}"] = not problem
    for path in DOCUMENTS:
        for script, arguments in dict.fromkeys(SHELL_COMMAND.findall((root / path).read_text(encoding="utf-8"))):
            problem = shell_problem(root, script, arguments)
            checks[f"{path}: {script}{arguments}{' -> ' if problem else ''}{problem}"] = not problem
    return checks


CASES: dict[str, Case] = {"every_command_can_be_copied": every_command_can_be_copied}
