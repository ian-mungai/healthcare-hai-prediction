"""Render the per-service IAM policy templates in ``infra/iam/policies/`` with the values of ``.env``.

A template holds ``${AWS_REGION}``, ``${AWS_ACCOUNT_ID}``, ``${PROJECT_NAME}``, ``${ENVIRONMENT}`` and ``${DATA_BUCKET_NAME}``; IAM policy variables such as
``${aws:username}`` stay. An unresolved or unknown placeholder, a document that is not a policy and a policy over the managed policy size limit stop the render.
The S3 policy repeats the bucket name. Its statements share one resource list where their actions, conditions and resources allow it, so that the one
policy stays under the 6,144 character limit for every bucket name the validators accept (3 to 63 characters). A policy over the limit stops the render
with a size error.

The secret, parameter and lakehouse role names are not in any template. A list element that holds ``${SHARED_SECRET_NAME}``, ``${API_KEY_SECRET_NAME}``,
``${READ_PARAMETER_NAME}`` or ``${MANAGED_PARAMETER_NAME}`` is repeated once per name. A single name is a placeholder that is its variable's name in upper
case, for example ``${LAKEHOUSE_READER_ROLE_NAME}`` or ``${POSTGRES_PASSWORD_NAME}``. All of them are the defaults of the root variables in
``infra/iam/variables.tf``, the same variables the Terraform stack and ``scripts/infrastructure/secret_store.py`` use. Add a secret there and its policy
follows.
The two catalog password names, the registry reader password name and the two features pair names are the defaults of the IAM variable files beside it
(``secret_store.openmetadata_names`` and ``secret_store.features_pair_names``). The five shared secret names (the four API keys and the Docker read token) are
variable defaults too, and the secret name settings of ``.env`` (``render_project_config.SECRET_NAME_SETTINGS``) replace them when they are set.

A permissions boundary takes each name that an input of the IAM stack can move from that input: a ``${BOUNDARY_...}`` placeholder is repeated once per name
of ``boundary_names``, and an Allow statement left without a resource is dropped. Terraform decides the names: ``boundary_names`` asks ``terraform console``
for ``local.project_boundary_names`` of ``infra/iam/project_boundaries.tf`` with the inputs that ``config/aws/iam_preparation.json`` and ``.env`` build, so the
parameter paths, the prefixes and every other name decode the way the plan of the stack decodes them. The command line evaluates an initialized scratch copy
of ``infra/iam`` without its backend (``terraform_eval.initialized_iam_stack``), so it needs no initialized stack folder, no state and no credentials, before
and after the state moves to the bucket. This script never reads Terraform source.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from orchestration.interface import GLUE_NAME_INPUT
from scripts.command_flags import Once
from scripts.infrastructure.render_project_config import (
    PREPARATION_PATH,
    PUBLISHER_SECRET_VARIABLES,
    REPO_ROOT,
    SECRET_NAME_SETTINGS,
    STAND_IN_GITHUB_SUBJECT,
    ConfigurationError,
    derive_environment_inputs,
    load_configuration,
    load_preparation,
    project_data_key,
    stand_in_data_key,
)
from scripts.infrastructure.secret_store import (
    DOCKER_READ_NAME_VARIABLE,
    SecretStoreError,
    features_pair_names,
    launch_hold_names,
    openmetadata_names,
    policy_names,
    protected_names,
    variable_names,
)
from scripts.infrastructure.stack_settings import project_parameter_values
from scripts.infrastructure.terraform_eval import TerraformError, console_json, initialized_iam_stack
from scripts.project_names import DEFAULT_PROJECT, for_project

POLICIES_DIRECTORY = Path(__file__).resolve().parents[1] / "policies"
VARIABLES_FILE = Path(__file__).resolve().parents[1] / "variables.tf"
IAM_DIRECTORY = Path(__file__).resolve().parents[1]
BOUNDARY_PLACEHOLDERS = (
    "BOUNDARY_ALERTS_TOPIC",
    "BOUNDARY_ATHENA_RESULTS_PREFIX",
    "BOUNDARY_ATHENA_WORKGROUP",
    "BOUNDARY_BOT_TOKEN_NAME",
    "BOUNDARY_DEPLOYMENT_PREFIX",
    "BOUNDARY_GLUE_DATABASE",
    "BOUNDARY_LAUNCH_RECORD_PREFIX",
    "BOUNDARY_PARAMETER_PATH",
    "BOUNDARY_PSEUDONYM_KEY_NAME",
    "BOUNDARY_PUBLISHER_SECRET_ARN",
    "BOUNDARY_REGISTRY_KEY",
)
PLACEHOLDER = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")
TEMPLATE_PREFIX = f"{DEFAULT_PROJECT}_"
PLACEHOLDER_NAMES = ("AWS_REGION", "AWS_ACCOUNT_ID", "PROJECT_NAME", "ENVIRONMENT", "DATA_BUCKET_NAME")
NAME_PLACEHOLDERS = ("SHARED_SECRET_NAME", "API_KEY_SECRET_NAME", "READ_PARAMETER_NAME", "MANAGED_PARAMETER_NAME", *BOUNDARY_PLACEHOLDERS)
SHARED_PLACEHOLDERS = ("SHARED_SECRET_NAME", "API_KEY_SECRET_NAME", DOCKER_READ_NAME_VARIABLE.upper())
MAX_POLICY_CHARACTERS = 6144


class PolicyRenderError(ValueError):
    """A policy template holds an unresolved or unknown placeholder, is not a policy document or is over the size limit."""


def placeholder_values(storage: Mapping[str, str]) -> dict[str, str]:
    """The placeholder values of a validated ``.env`` configuration (``render_project_config.load_configuration``)."""
    return {
        "AWS_REGION": storage["aws_region"],
        "AWS_ACCOUNT_ID": storage["expected_account_id"],
        "PROJECT_NAME": storage["project_name"],
        "ENVIRONMENT": storage["environment"],
        "DATA_BUCKET_NAME": storage["data_bucket_name"],
    }


def non_whitespace_length(document: Mapping[str, Any]) -> int:
    """The size IAM counts against the 6,144 character limit of a managed policy: the compact JSON without white space."""
    return len(re.sub(r"\s", "", json.dumps(document, separators=(",", ":"))))


def terraform_names(variables: Path = VARIABLES_FILE, overrides: Mapping[str, str] | None = None, project: str = DEFAULT_PROJECT) -> dict[str, Sequence[str]]:
    """The names of the Terraform variable defaults, by placeholder: the three name lists, and each single name as a string.

    ``overrides`` are the secret name settings of ``.env`` by variable name (``render_project_config``); each replaces its variable's default.
    A default that names the committed project moves to ``project``. The placeholders of the shared secrets (``SHARED_PLACEHOLDERS``) stay as they are
    written: those secrets belong to no project.
    """
    try:
        names: dict[str, Sequence[str]] = {
            **policy_names(variables, overrides),
            **variable_names(variables, overrides),
            **openmetadata_names(variables),
            **features_pair_names(variables),
            **launch_hold_names(variables),
            **protected_names(variables),
        }
    except (OSError, SecretStoreError) as error:
        raise PolicyRenderError(f"the names cannot be read from {variables.name}: {error}") from None

    def moved(placeholder: str, found: Sequence[str]) -> Sequence[str]:
        if placeholder in SHARED_PLACEHOLDERS:
            return found
        return for_project(found, project) if isinstance(found, str) else [for_project(name, project) for name in found]

    return {placeholder: moved(placeholder, found) for placeholder, found in names.items()}


def stack_inputs(values: Mapping[str, str], preparation: Path = PREPARATION_PATH, overrides: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The inputs of the IAM stack that the committed preparation and ``.env`` build, with the identity inputs and the ``overrides`` on top.

    The data key input is a stand-in key of the project account and region, and the GitHub repository input is a stand-in too: the names that the stack
    evaluates for the boundaries depend on neither.
    """
    identity = {
        "aws_region": values["AWS_REGION"],
        "expected_account_id": values["AWS_ACCOUNT_ID"],
        "project_name": values["PROJECT_NAME"],
        "environment": values["ENVIRONMENT"],
    }
    # The publisher secret ARNs are built from the secret names of .env, so the names are applied before they are derived and again as stack inputs.
    names = {name: value for name, value in (overrides or {}).items() if name in PUBLISHER_SECRET_VARIABLES.values()}
    return {
        **derive_environment_inputs(load_preparation(values["DATA_BUCKET_NAME"], preparation), {**identity, **names}, data_key=stand_in_data_key),
        **identity,
        "data_bucket_name": values["DATA_BUCKET_NAME"],
        "aws_profile": f"{identity['project_name']}_{identity['environment']}",
        "admin_profile": "boundary_render_administrator",
        "github_oidc_subject_prefix": STAND_IN_GITHUB_SUBJECT,
        **project_parameter_values(IAM_DIRECTORY, identity["project_name"]),
        **(overrides or {}),
    }


def boundary_names(
    values: Mapping[str, str], directory: Path = IAM_DIRECTORY, preparation: Path = PREPARATION_PATH, overrides: Mapping[str, Any] | None = None
) -> dict[str, Sequence[str]]:
    """The names of each boundary placeholder, evaluated by Terraform in the initialized IAM stack folder ``directory``.

    The inputs are ``stack_inputs``. The names are ``local.project_boundary_names``: the same locals that the boundaries of the plan use. ``overrides``
    replace stack inputs.
    """
    try:
        names = console_json(directory, "local.project_boundary_names", stack_inputs(values, preparation, overrides))
    except (OSError, ValueError, KeyError, ConfigurationError, TerraformError) as error:
        raise PolicyRenderError(f"the boundary names cannot be evaluated by Terraform in {directory.name}: {type(error).__name__}: {error}") from None
    listed = isinstance(names, dict) and all(isinstance(found, list) and all(isinstance(name, str) for name in found) for found in names.values())
    if not listed or set(names) != set(BOUNDARY_PLACEHOLDERS):
        raise PolicyRenderError(f"local.project_boundary_names of {directory.name} must hold a list of names for each of {', '.join(BOUNDARY_PLACEHOLDERS)}")
    return names


def check_boundary_placement(document: Any) -> None:
    """A boundary name may only be a resource of an Allow: dropping an emptied one then narrows the policy and never widens it."""
    for statement in document.get("Statement", []) if isinstance(document, dict) else []:
        for key, child in statement.items():
            if set(PLACEHOLDER.findall(json.dumps(child))) & set(BOUNDARY_PLACEHOLDERS) and (key != "Resource" or statement.get("Effect") != "Allow"):
                raise PolicyRenderError("a boundary name must be a resource of an Allow statement")


def expand_names(node: Any, names: Mapping[str, Sequence[str]]) -> Any:
    """Repeat every list element that holds a name placeholder once per name; a name placeholder anywhere else is refused."""
    if isinstance(node, dict):
        return {key: expand_names(child, names) for key, child in node.items()}
    if not isinstance(node, list):
        if isinstance(node, str) and set(PLACEHOLDER.findall(node)) & set(NAME_PLACEHOLDERS):
            raise PolicyRenderError("a name placeholder must be an element of a list")
        return node
    expanded: list[Any] = []
    for item in node:
        used = sorted(set(PLACEHOLDER.findall(item)) & set(NAME_PLACEHOLDERS)) if isinstance(item, str) else []
        if len(used) > 1:
            raise PolicyRenderError(f"one list element holds more than one name placeholder: {', '.join(used)}")
        if not used:
            expanded.append(expand_names(item, names))
            continue
        if used[0] not in names or (not names[used[0]] and used[0] not in BOUNDARY_PLACEHOLDERS):
            raise PolicyRenderError(f"no names for: {used[0]}")
        expanded += [item.replace("${" + used[0] + "}", name) for name in names[used[0]]]
    return expanded


def render_template(
    text: str,
    values: Mapping[str, str],
    names: Mapping[str, Sequence[str]] | None = None,
    *,
    check_size: bool = True,
    stack: Path = IAM_DIRECTORY,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Replace every upper-case ``${NAME}`` placeholder, repeat the list elements of the name placeholders and parse the policy.

    ``names`` replaces the Terraform variable defaults and the Terraform evaluation of ``stack`` as the source of the names; only a test passes it.
    ``check_size=False`` returns a policy over the size limit instead of stopping, for a check that reports the size. ``overrides`` are the secret name settings
    of ``.env`` by variable name; they replace the variable defaults, and they reach the stack inputs of the boundary names too.
    """
    found = set(PLACEHOLDER.findall(text))
    scalars = found - set(PLACEHOLDER_NAMES) - set(NAME_PLACEHOLDERS)
    if names is None and (scalars or found & set(NAME_PLACEHOLDERS)):
        if not values.get("PROJECT_NAME"):
            raise PolicyRenderError("missing values for: PROJECT_NAME")
        names = (
            boundary_names(values, stack, overrides=overrides)
            if found & set(BOUNDARY_PLACEHOLDERS)
            else terraform_names(overrides=overrides, project=values["PROJECT_NAME"])
        )
    unknown = sorted(scalars - set(values) - {key for key in (names or {}) if key not in NAME_PLACEHOLDERS})
    if unknown:
        raise PolicyRenderError(f"unknown placeholders: {', '.join(unknown)}")
    missing = sorted(name for name in found & set(PLACEHOLDER_NAMES) if not values.get(name))
    if missing:
        raise PolicyRenderError(f"missing values for: {', '.join(missing)}")
    single: dict[str, str] = {}
    for name in scalars - set(values):
        value = names[name] if names is not None else ""
        if not isinstance(value, str):
            raise PolicyRenderError("a single name placeholder needs one name, not a list")
        single[name] = value
    document = json.loads(PLACEHOLDER.sub(lambda match: values.get(match.group(1)) or single.get(match.group(1)) or match.group(0), text))
    if found & set(BOUNDARY_PLACEHOLDERS):
        check_boundary_placement(document)
    if found & set(NAME_PLACEHOLDERS) and names is not None:
        document = expand_names(document, names)
    if not isinstance(document, dict) or not isinstance(document.get("Statement"), list):
        raise PolicyRenderError("a policy document must be a JSON object with a Statement list")
    if found & set(BOUNDARY_PLACEHOLDERS):
        document["Statement"] = [statement for statement in document["Statement"] if statement.get("Resource") != []]
    if check_size and non_whitespace_length(document) > MAX_POLICY_CHARACTERS:
        raise PolicyRenderError(f"the rendered policy has {non_whitespace_length(document)} characters; IAM allows {MAX_POLICY_CHARACTERS}")
    return document


def render_policy_document(
    source: Path,
    values: Mapping[str, str],
    names: Mapping[str, Sequence[str]] | None = None,
    stack: Path = IAM_DIRECTORY,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Render one template file."""
    try:
        return render_template(source.read_text(encoding="utf-8"), values, names, stack=stack, overrides=overrides)
    except PolicyRenderError as error:
        raise PolicyRenderError(f"{source.name}: {error}") from None


def template_service(stem: str) -> str:
    """The service of a template file stem, ``TEMPLATE_PREFIX`` and ``<service>_policy``."""
    return stem.removeprefix(TEMPLATE_PREFIX).removesuffix("_policy")


def load_documents(
    values: Mapping[str, str],
    services: set[str] | None = None,
    directory: Path = POLICIES_DIRECTORY,
    names: Mapping[str, Sequence[str]] | None = None,
    stack: Path = IAM_DIRECTORY,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Render every ``*_policy.json`` (or the selected services) in the directory, keyed by service."""
    paths = {template_service(path.stem): path for path in sorted(directory.glob(f"{TEMPLATE_PREFIX}*_policy.json"))}
    if not paths:
        raise PolicyRenderError(f"no policy templates in {directory.name}")
    if services:
        unknown = services - paths.keys()
        if unknown:
            raise PolicyRenderError(f"unknown policy templates: {', '.join(sorted(unknown))}")
    return {service: render_policy_document(path, values, names, stack, overrides) for service, path in paths.items() if not services or service in services}


def build_parser() -> argparse.ArgumentParser:
    """The options of this command."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    parser.add_argument(
        "--output-directory", type=Path, required=True, help="Directory for the rendered policies; it holds account values, so keep it out of Git."
    )
    parser.add_argument("--policy", action="append", dest="policies", help="Limit the render to one service, for example sns. Repeat as needed.")
    parser.add_argument(
        "--boundary",
        action="store_true",
        help="Render the permissions boundaries of infra/iam/boundary/ instead; --policy then names a boundary, for example role_boundary.",
    )
    parser.add_argument(
        "--stack",
        action=Once,
        type=Path,
        help="An initialized IAM stack folder without a backend that Terraform evaluates for the boundary names (default: a scratch copy of infra/iam).",
    )
    parser.add_argument(
        "--data-key-arn",
        help="The data bucket key (the storage stack output data_key_arn, a key of the project account and region) for the boundaries that name it: "
        "the delivery boundaries and the five family boundaries. A boundary that names it is refused without it.",
    )
    return parser


def main() -> None:
    """Write the rendered policies to an owner-only directory outside Git, for review."""
    parser = build_parser()
    arguments = parser.parse_args()
    try:
        storage, iam = load_configuration(arguments.env_file)
        values = placeholder_values(storage)
        if arguments.data_key_arn is not None:
            values["DATA_KEY_ARN"] = project_data_key(json.dumps(arguments.data_key_arn), storage)
        stack = arguments.stack or (initialized_iam_stack() if arguments.boundary else IAM_DIRECTORY)
        documents = load_documents(
            values,
            set(arguments.policies) if arguments.policies else None,
            stack / "boundary" if arguments.boundary else POLICIES_DIRECTORY,
            stack=stack,
            overrides={name: iam[name] for name in (*SECRET_NAME_SETTINGS.values(), GLUE_NAME_INPUT) if name in iam},
        )
    except (ConfigurationError, PolicyRenderError, TerraformError, OSError) as error:
        parser.error(str(error))
    output = arguments.output_directory.expanduser().absolute()
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    for service, document in documents.items():
        target = output / f"{values['PROJECT_NAME']}_{service}_policy.json"
        target.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        target.chmod(0o600)
        sys.stdout.write(f"Rendered {target.stem}: {non_whitespace_length(document)} of {MAX_POLICY_CHARACTERS} characters\n")


if __name__ == "__main__":
    main()
