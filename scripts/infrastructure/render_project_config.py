"""Render private Terraform inputs and verify project identity and saved-plan inputs."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from dotenv import dotenv_values

from orchestration.interface import GLUE_NAME_INPUT, glue_name_format
from scripts import project_names
from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
SECRET_RESOURCE_TYPE = re.compile(r"^aws_(secretsmanager_|ssm_parameter)")
PUBLIC_PARAMETER_PREFIX = "/aws/service/"
PREPARATION_PATH = REPO_ROOT / "config" / "aws" / "iam_preparation.json"
BRONZE_TABLES_PATH = REPO_ROOT / "config" / "lakehouse" / "bronze_tables.json"
PREPARATION_NAMES = frozenset({"bronze_live_locations", "bronze_qualification_collection", "bronze_writer_prepared", "job_writer_e2e_prepared"})
PREPARATION_FLAGS = ("bronze_live_locations", "bronze_writer_prepared", "job_writer_e2e_prepared")
# Flags that may be left out of the file, which then keeps the stack default (false). The owner adds one only for the run that needs it.
OPTIONAL_PREPARATION_FLAGS = (
    "airflow_launch_prepared",
    "job_endpoints_enabled",
    "training_prepared",
    "source_raw_root_enabled",
    "publisher_job_enabled",
    "publisher_keys_enabled",
    "athena_mirror_prepared",
    "monitoring_enabled",
    "drift_prepared",
    "job_writer_layers_prepared",
    "job_layer_runs_prepared",
    "job_features_image_prepared",
    "model_api_prepared",
    "model_api_prediction_writes",
    "openmetadata_prepared",
    "openmetadata_persistent_prepared",
    "airflow_lineage_prepared",
    "job_lineage_prepared",
    "serve_prepared",
    "host_code_fetch_prepared",
    "alerts_topic_enabled",
    "athena_owner_is_project_user",
    "evidently_ui_prepared",
    "host_catalog_setup_prepared",
    "prometheus_history_prepared",
    "publisher_secret_arns_enabled",
    "restore_after_teardown_prepared",
    "data_key_enabled",
)
# Flags that are no stack inputs: each one builds an input that holds a .env value (the account, the region, the project name), so the committed file
# holds the flag and never the value. derive_environment_inputs replaces them with the inputs they build.
DERIVED_PREPARATION_FLAGS = ("alerts_topic_enabled", "athena_owner_is_project_user", "publisher_secret_arns_enabled", "data_key_enabled")
# The data bucket key that data_key_enabled renders as data_bucket_kms_key_arn: a key (not an alias) in the account and region of .env.
DATA_KEY_ARN = "arn:aws:kms:{region}:{account}:key/[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}"
# Text inputs that may be left out. The IAM user name the Athena reader role trusts and the alerts topic ARN hold .env values, so the tracked file sets their
# derived flags instead and no tracked file holds a value; the literals stay valid for a local file.
OPTIONAL_PREPARATION_TEXT = ("athena_owner_user", "model_api_registry_key", "model_api_manifest_prefix", "airflow_launch_record_prefix", "alerts_topic_arn")
# Optional lists of Airflow job families and IAM services that use the data key.
OPTIONAL_PREPARATION_LISTS = ("airflow_launch_families", "data_key_services")
HOST_JOB_FAMILIES = ("train", "bronze", "silver", "gold", "features", "drift", "promote", "serve", "metadata")
# The families the Airflow launch role may start: the host job families, the stage and inventory jobs and the Run 3 publisher (infra/iam/airflow_launch.tf).
LAUNCH_FAMILIES = (*HOST_JOB_FAMILIES, "bronze_stage", "source_objects", "publisher")
# The ARNs of the three API key secrets the publisher task role may read. An ARN names a secret, not its value. Secrets Manager appends six random characters
# to a secret name as part of its ARN, so the ARN ends in the six-character wildcard "-??????" (AWS IAM policy examples, "Example: Wildcards"; never "-*").
# A secret that is deleted and created again under the same name keeps the access, because the wildcard still matches. The same rule as job_publisher.tf.
PUBLISHER_SECRET_NAMES = frozenset({"census_api_key", "bls_api_key", "hud_api_key"})
# The IAM stack variable that names the secret of each logical key (infra/iam/variables.tf); the committed default of each is the logical key itself.
PUBLISHER_SECRET_VARIABLES = {"bls_api_key": "bls_secret_name", "census_api_key": "census_secret_name", "hud_api_key": "hud_secret_name"}
OPTIONAL_PREPARATION_NAMES = frozenset({*OPTIONAL_PREPARATION_FLAGS, *OPTIONAL_PREPARATION_TEXT, *OPTIONAL_PREPARATION_LISTS, "publisher_secret_arns"})
# The same rule as the alerts_topic_arn validation in infra/iam/training_variables.tf: one SNS topic ARN, with no wildcard.
ALERTS_TOPIC = re.compile(r"arn:aws:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]{1,256}")
OWNER_USER = re.compile(r"[A-Za-z0-9_+=,.@-]{1,64}")
REGISTRY_KEY = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_./-]{0,500}")
MANIFEST_PREFIX = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_./-]{0,200}[A-Za-z0-9_]")
# The same rule as the airflow_launch_record_prefix validation in infra/iam/airflow_launch.tf.
LAUNCH_RECORD_PREFIX = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*/")
COLLECTION_PATTERN = re.compile(r"[a-z0-9_]+/[a-z0-9_]+")
# One plain address, with no display name, list, scheme or space. The same rule as the alert_email validation in infra/alerts/variables.tf.
ALERT_EMAIL = re.compile(r"[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+")
ALERT_EMAIL_LIMIT = 254
# The non-secret settings of the external shared secrets (project decisions of Dec 15 2026): the Docker ID that signs in to dhi.io and the Secrets Manager name
# of each of the five shared secrets, which the owner creates by hand. A name becomes the Terraform input of its variable in the IAM stack; an unset name keeps
# the variable's committed default. The Docker ID is no Terraform input: the image build reads it from .env. No value of a secret is ever a setting.
SECRET_NAME_SETTINGS = {
    "DHI_TOKEN_SECRET_NAME": "dhi_token_secret_name",
    "BLS_SECRET_NAME": "bls_secret_name",
    "CENSUS_SECRET_NAME": "census_secret_name",
    "HUD_SECRET_NAME": "hud_secret_name",
    "JEV_SECRET_NAME": "jev_secret_name",
}
# The committed default name of each of the five shared secrets: the default of the IAM variable that the setting feeds (infra/iam/variables.tf). A setting
# that is unset names its default, so two settings collide when one is set to the default of another. tests/test_project_config.py checks the table.
SECRET_NAME_DEFAULTS = {
    "DHI_TOKEN_SECRET_NAME": "dhi_token",
    "BLS_SECRET_NAME": "bls_api_key",
    "CENSUS_SECRET_NAME": "census_api_key",
    "HUD_SECRET_NAME": "hud_api_key",
    "JEV_SECRET_NAME": "jev_api_key",
}
DOCKER_ID_KEY = "DHI_USERNAME"
# The same rule as the five shared secret name variables of infra/iam/variables.tf: at most local.shared_secret_name_max characters, the length at which every
# policy and boundary that repeats the names fits in 6,144 characters. tests/test_project_config.py checks the two limits are one.
SECRET_NAME_MAX = 60
SECRET_NAME = re.compile(rf"[A-Za-z0-9/_+=.@-]{{1,{SECRET_NAME_MAX}}}")
# A Docker ID is 4 to 30 lower-case letters and digits.
DOCKER_ID = re.compile(r"[a-z0-9]{4,30}")
# true for a set whose bucket starts empty: bronze then reads every collection from the fresh download under raw/, and its roles may read it there.
NEW_BUCKET_KEY = "BRONZE_RAW_WITHOUT_HISTORY"
# true for a set that was made with the short Glue and Athena names. Any other set has its project and environment in them (orchestration/interface.py).
SHORT_GLUE_NAMES_KEY = "GLUE_SHORT_NAMES"
# The one GitHub repository that the delivery roles trust, as <owner>/<name>. GitHub gives the subject prefix that it sends for the repository, with the IDs of
# the owner and the repository: the same rule as the validation of the variable github_oidc_subject_prefix in infra/iam/github_oidc_variables.tf.
GITHUB_REPOSITORY_KEY = "GITHUB_REPOSITORY"
GITHUB_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
GITHUB_SUBJECT = re.compile(r"repo:([A-Za-z0-9_.-]+)@[0-9]+/([A-Za-z0-9_.-]+)@[0-9]+")
GITHUB_SSH_ORIGIN = re.compile(r"(?:ssh://git@github\.com/|git@github\.com:)([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:\.git)?/?", re.IGNORECASE)
GITHUB_SUBJECT_INPUT = "github_oidc_subject_prefix"
# The GitHub sign-in provider that the account has, for a set that did not make it. AWS allows one for each account, so a second set uses that of the first.
GITHUB_PROVIDER_KEY = "GITHUB_OIDC_PROVIDER_ARN"
GITHUB_PROVIDER_INPUT = "github_oidc_provider_arn"
# The IAM stack input that held the repository while it was a committed default. Only a plan that was saved then declares it.
COMMITTED_REPOSITORY_INPUT = "github_repository"
# .env keys that may be left out; the alerts root reads ALERT_EMAIL, the IAM stack the secret names and the GitHub provider, a render of the GitHub roles the
# repository, the image build the Docker ID and the IAM and jobs stacks the new bucket setting.
OPTIONAL_ENV_KEYS = frozenset(
    {"ALERT_EMAIL", DOCKER_ID_KEY, GITHUB_PROVIDER_KEY, GITHUB_REPOSITORY_KEY, NEW_BUCKET_KEY, SHORT_GLUE_NAMES_KEY, *SECRET_NAME_SETTINGS}
)
# The one rule of every owner principal (--state-admin, --access-logging, their records, and the terraform_state_admin_principals and
# access_logging_reader_principals validations in infra/variables.tf): role/NAME or user/NAME, where NAME is one or more path parts with none empty, so
# role/, role//, user//x and role/x/ name no one; no wildcard, no full ARN, no account ID.
OWNER_PRINCIPAL = re.compile(r"(user|role)/([A-Za-z0-9_+=,.@-]+/)*[A-Za-z0-9_+=,.@-]+")
OWNER_PRINCIPAL_RULE = "role/NAME or user/NAME with no empty name, no wildcard, no full ARN and no 12-digit account ID"
# The credentials of the caller, which no call of the project profile may use.
CREDENTIAL_VARIABLES = ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN")
DVC_LOCAL_CONFIG = REPO_ROOT / ".dvc" / "config.local"
DVC_REMOTE_NAME = "data"


class Settings(dict[str, str]):
    """The storage settings of a validated ``.env``, as the dictionary that every caller holds, and the secrets that the three publisher keys read.

    ``source_names`` maps each logical key (``bls_api_key``, ``census_api_key``, ``hud_api_key``) to the Secrets Manager name that ``.env`` sets for it,
    or to the key itself when ``.env`` sets none (the committed default of the IAM variable). The collectors name a key by its logical key, which stays in
    the hash-pinned plans; the read goes to the secret that this map names. The names are no storage input: no item of the dictionary holds one, and no
    render writes one.
    """

    def __init__(self, items: Mapping[str, str], source_names: Mapping[str, str]) -> None:
        super().__init__(items)
        self.source_names = dict(source_names)


class ConfigurationError(ValueError):
    """Report an invalid configuration without echoing private input values."""


def build_configuration(environment: dict[str, str | None], admin_profile: str | None = None) -> tuple[dict[str, str], dict[str, str]]:
    """Validate the documented environment keys and return storage and IAM inputs."""
    rules = {
        "AWS_ACCOUNT_ID": r"[0-9]{12}",
        "AWS_REGION": r"[a-z]{2}-[a-z]+-[1-9]",
        "ENVIRONMENT": r"dev|prod",
        "S3_BUCKET": r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]",
    }
    if environment.keys() - (rules.keys() | {"AWS_PROFILE", "PROJECT_NAME"} | OPTIONAL_ENV_KEYS):
        raise ConfigurationError("Unsupported .env settings; keep only the keys documented in .env.example.")
    alert_email_input(environment)
    docker_id_input(environment)
    raw_without_history(environment)
    secret_names = secret_name_inputs(environment)
    github_provider = github_provider_input(environment)
    short_names = short_glue_names(environment)
    for name, pattern in rules.items():
        value = environment.get(name)
        if not isinstance(value, str) or not re.fullmatch(pattern, value) or value.startswith("your-"):
            raise ConfigurationError(f"Set a valid {name} in .env.")
    if not project_names.usable(environment.get("PROJECT_NAME")):
        raise ConfigurationError(f"Set a valid PROJECT_NAME in .env: {project_names.RULE}.")
    longest = project_names.longest_bucket(str(environment["PROJECT_NAME"]), str(environment["AWS_REGION"]), str(environment["ENVIRONMENT"]))
    if len(str(environment["S3_BUCKET"])) > longest:
        raise ConfigurationError(
            f"PROJECT_NAME and S3_BUCKET in .env are too long together for the IAM policies: use an S3_BUCKET of at most {longest} characters or a shorter "
            "PROJECT_NAME."
        )
    profile = environment.get("AWS_PROFILE")
    # The project profile and its same-named IAM user are <project>_<environment>, for example example_project_dev.
    if not isinstance(profile, str) or profile != f"{environment['PROJECT_NAME']}_{environment['ENVIRONMENT']}" or len(profile) > 64:
        raise ConfigurationError("Set a valid AWS_PROFILE matching PROJECT_NAME, an underscore and ENVIRONMENT; administrator selection is separate.")
    common = {
        "aws_region": str(environment["AWS_REGION"]),
        "expected_account_id": str(environment["AWS_ACCOUNT_ID"]),
        "data_bucket_name": str(environment["S3_BUCKET"]),
        "project_name": str(environment["PROJECT_NAME"]),
        "environment": str(environment["ENVIRONMENT"]),
    }
    storage = {**common, "aws_profile": profile}
    # A set with the short names has no such input, so its inputs and its plans stay what they were.
    glue_names = {} if short_names else {GLUE_NAME_INPUT: glue_name_format(common["project_name"], common["environment"])}
    iam = {**storage, **secret_names, **github_provider, **glue_names}
    settings = Settings(storage, {key: secret_names.get(variable, key) for key, variable in PUBLISHER_SECRET_VARIABLES.items()})
    if admin_profile is not None:
        if not admin_profile.strip() or admin_profile == profile:
            raise ConfigurationError("IAM permission updates require an explicitly selected administrator profile.")
        iam["admin_profile"] = admin_profile
    return settings, iam


def owner_principal(name: object) -> bool:
    """True when ``name`` follows OWNER_PRINCIPAL_RULE."""
    return isinstance(name, str) and OWNER_PRINCIPAL.fullmatch(name) is not None and re.search(r"[0-9]{12}", name) is None


def principal_inputs(state_admin: str | None, logging_reader: str | None) -> dict[str, object]:
    """The storage inputs of the approved state administrator and the approved access logging reader; a principal that is not given leaves its switch off."""
    inputs: dict[str, object] = {}
    if state_admin:
        inputs |= {"terraform_state_enabled": True, "terraform_state_admin_principals": [state_admin]}
    if logging_reader:
        inputs |= {"access_logging_enabled": True, "access_logging_reader_principals": [logging_reader]}
    return inputs


def alert_email_input(environment: Mapping[str, str | None]) -> dict[str, str]:
    """The alerts root input for the optional ALERT_EMAIL key: empty when the key is unset or empty, else the one validated address, never echoed."""
    value = environment.get("ALERT_EMAIL")
    if value is None or value == "":
        return {}
    if not isinstance(value, str) or len(value) > ALERT_EMAIL_LIMIT or not ALERT_EMAIL.fullmatch(value):
        raise ConfigurationError(
            "Set ALERT_EMAIL in .env to empty or one plain address (a name, an at sign and a domain with a dot), without a display name, list, space or scheme."
        )
    return {"alert_email": value}


def require_distinct_names(effective: Mapping[str, str]) -> None:
    """Refuse two settings that name one secret once every unset setting has taken its default; the message names the two settings and no name.

    The five shared secrets are five different secrets: with one name twice, the grants of the project user and the image push role would drop one of them.
    """
    seen: dict[str, str] = {}
    for key, name in effective.items():
        if name in seen:
            raise ConfigurationError(
                f"{seen[name]} and {key} name the same secret (a setting that is unset names its default); the five shared secrets are different secrets."
            )
        seen[name] = key


def secret_name_inputs(environment: Mapping[str, str | None]) -> dict[str, str]:
    """The IAM stack inputs of the secret name settings that are set, by variable name; an unset or empty setting keeps the variable's default.

    A rejected value is never echoed, and two settings that name one secret are refused.
    """
    inputs: dict[str, str] = {}
    for key, variable in SECRET_NAME_SETTINGS.items():
        value = environment.get(key)
        if value is None or value == "":
            continue
        if not isinstance(value, str) or not SECRET_NAME.fullmatch(value):
            raise ConfigurationError(
                f"Set {key} in .env to empty or one Secrets Manager secret name of 1 to 60 letters, digits and /_+=.@- (no wildcard, no space)."
            )
        inputs[variable] = value
    require_distinct_names({key: environment.get(key) or SECRET_NAME_DEFAULTS[key] for key in SECRET_NAME_SETTINGS})
    return inputs


def docker_id_input(environment: Mapping[str, str | None]) -> str | None:
    """The Docker ID setting, or ``None`` when it is unset or empty; a value that is no Docker ID is refused and never echoed."""
    value = environment.get(DOCKER_ID_KEY)
    if value is None or value == "":
        return None
    if not isinstance(value, str) or not DOCKER_ID.fullmatch(value):
        raise ConfigurationError(f"Set {DOCKER_ID_KEY} in .env to empty or your Docker ID: 4 to 30 lower-case letters and digits.")
    return value


def load_docker_id(path: Path) -> str:
    """The Docker ID that signs in to dhi.io, read from the dotenv file; no setting names the bootstrap step that asks for it."""
    environment = dict(dotenv_values(path, interpolate=False)) if path.is_file() else {}
    value = docker_id_input(environment)
    if value is None:
        raise ConfigurationError(f"{DOCKER_ID_KEY} is not set in .env; run the bootstrap step: .venv/bin/python -m scripts.infrastructure.external_secrets")
    return value


def load_alert_email(path: Path) -> dict[str, str]:
    """Read the optional alert address from the dotenv file; it is validated again by load_configuration."""
    return alert_email_input(dict(dotenv_values(path, interpolate=False)))


def github_provider_arn(account: object) -> str:
    return f"arn:aws:iam::{account}:oidc-provider/token.actions.githubusercontent.com"


def github_provider_input(environment: Mapping[str, str | None]) -> dict[str, str]:
    """The provider setting as an input of the IAM stack; an unset or empty key gives none. A provider of another account or issuer is refused, not echoed."""
    value = environment.get(GITHUB_PROVIDER_KEY)
    if not value:
        return {}
    if value != github_provider_arn(environment.get("AWS_ACCOUNT_ID")):
        raise ConfigurationError(
            f"Set {GITHUB_PROVIDER_KEY} in .env to {github_provider_arn('<AWS_ACCOUNT_ID>')} with your own AWS_ACCOUNT_ID, or leave it out when this set "
            "makes the provider."
        )
    return {GITHUB_PROVIDER_INPUT: value}


def switched_on(environment: Mapping[str, str | None], key: str, meaning: str) -> bool:
    """Whether a true/false setting is true. An unset or empty key means false, and any other value is refused with what true stands for."""
    value = environment.get(key) or "false"
    if value not in ("true", "false"):
        raise ConfigurationError(f"Set {key} in .env to true for {meaning}, otherwise to false or leave it out.")
    return value == "true"


def raw_without_history(environment: Mapping[str, str | None]) -> bool:
    """Whether BRONZE_RAW_WITHOUT_HISTORY says that the bucket started empty."""
    return switched_on(environment, NEW_BUCKET_KEY, "a set whose bucket started empty")


def short_glue_names(environment: Mapping[str, str | None]) -> bool:
    """Whether GLUE_SHORT_NAMES says that the set keeps the Glue and Athena names without a project name."""
    return switched_on(environment, SHORT_GLUE_NAMES_KEY, "a set whose Glue databases have the short names, such as gold")


def glue_name_input(iam: Mapping[str, str]) -> dict[str, str]:
    """The input of the services and jobs stacks that names the Glue databases, from the rendered IAM inputs. A set with the short names has none."""
    return {GLUE_NAME_INPUT: iam[GLUE_NAME_INPUT]} if GLUE_NAME_INPUT in iam else {}


def load_raw_without_history(path: Path) -> bool:
    """Read the new bucket setting from the dotenv file."""
    return raw_without_history(dict(dotenv_values(path, interpolate=False)))


def github_subject_input(path: Path, root: Path) -> dict[str, str]:
    """The input of the one GitHub repository that the delivery roles trust, for the IAM stack and for the storage plans that name those roles. The dotenv file
    names the repository, the ``origin`` remote of the checkout ``root`` must be the same one, and only then GitHub is asked for the subject prefix."""
    repository = dotenv_values(path, interpolate=False).get(GITHUB_REPOSITORY_KEY)
    if repository is None or not GITHUB_REPOSITORY.fullmatch(repository):
        raise ConfigurationError(
            f"Set {GITHUB_REPOSITORY_KEY}=<owner>/<name> in .env to your own GitHub repository, the one that the origin remote of this checkout names. "
            "No Terraform action was run."
        )
    origin = github_origin(origin_url(root) or "")
    if origin is None or origin.lower() != repository.lower():
        raise ConfigurationError(
            f"The origin remote of this checkout is not the github.com repository that {GITHUB_REPOSITORY_KEY} in .env names. The GitHub sign-in roles would "
            "trust another repository than yours. Correct the setting, or point origin at your own repository with git remote set-url origin. "
            "No Terraform action was run."
        )
    return {GITHUB_SUBJECT_INPUT: github_subject(repository)}


def github_origin(address: str) -> str | None:
    """The path of ``address`` below github.com without its ``.git`` ending, or ``None`` for another host. The caller compares it whole with <owner>/<name>."""
    if not (address.isascii() and address.isprintable()) or set(" ?#\\") & set(address):
        return None
    if ssh := GITHUB_SSH_ORIGIN.fullmatch(address):
        return ssh.group(1)
    try:
        parts = urlsplit(address)
    except ValueError:
        return None
    # The first at sign ends the credentials, so a second one leaves another host than github.com.
    host = parts.netloc.partition("@")[2] if "@" in parts.netloc else parts.netloc
    repository = parts.path.removeprefix("/").removesuffix(".git")
    return repository if parts.scheme == "https" and host.lower() == "github.com" else None


def github_subject(repository: str) -> str:
    """The subject prefix that GitHub sends for the workflows of ``repository``, from one read with the owner's signed-in ``gh``. Every answer that the trust of
    the roles would not match is refused."""
    from scripts.infrastructure.github_code_staging_bootstrap import external

    end = "No Terraform action was run."
    path = f"repos/{repository}/actions/oidc/customization/sub"
    try:
        code, text = external("gh", ["api", "--hostname", "github.com", path])
    except TimeoutExpired:
        raise ConfigurationError(f"GitHub did not answer in time. Check the network connection and run the same command again. {end}") from None
    if code == 127:
        raise ConfigurationError(f"The GitHub command line program gh is not installed. Install it, sign in with gh auth login and run again. {end}")
    if code:
        raise ConfigurationError(
            f"gh could not read the repository that {GITHUB_REPOSITORY_KEY} in .env names. Sign in with gh auth login, as an account that may read the "
            f"settings of the repository, and check the name. {end}"
        )
    try:
        answer = json.loads(text, object_pairs_hook=unique_pairs)
    except ValueError:
        answer = None
    unknown = (
        "The answer of GitHub holds no subject prefix in the form repo:<owner>@<owner id>/<name>@<repository id>. Update gh and run again. When it stays "
        f"so, compare the answer of gh api repos/<owner>/<name>/actions/oidc/customization/sub with the GitHub documentation of that call. {end}"
    )
    if not isinstance(answer, dict):
        raise ConfigurationError(unknown)
    form = "gh api -X PUT repos/<owner>/<name>/actions/oidc/customization/sub -F use_default=true -F use_immutable_subject=true"
    if answer.get("use_immutable_subject") is not True:
        raise ConfigurationError(
            "The repository does not send its IDs when a workflow signs in (use_immutable_subject is not true), so every sign-in would fail. Turn the "
            f"immutable subject on in the Actions OIDC settings of the repository, or run {form}  Then run again. {end}"
        )
    if answer.get("use_default") is not True:
        raise ConfigurationError(
            "The repository sends a changed subject when a workflow signs in (use_default is not true), so every sign-in would fail. Go back to the default "
            f"subject in the Actions OIDC settings of the repository, or run {form}  Then run again. {end}"
        )
    prefix = answer.get("sub_claim_prefix")
    if not isinstance(prefix, str) or (named := GITHUB_SUBJECT.fullmatch(prefix)) is None:
        raise ConfigurationError(unknown)
    if "/".join(named.groups()).lower() != repository.lower():
        raise ConfigurationError(
            f"GitHub answered for another repository than {GITHUB_REPOSITORY_KEY} in .env names, as it does after a rename or a transfer. Set the present "
            f"owner and name in .env and in the origin remote. {end}"
        )
    return prefix


def origin_url(root: Path) -> str | None:
    """The address of the ``origin`` remote of the checkout ``root``, or ``None`` when it has none."""
    try:
        result = run_command("git", ["-C", str(root), "remote", "get-url", "origin"], timeout=30)
    except (OSError, TimeoutExpired):
        raise ConfigurationError("The origin remote of this checkout could not be read with git. No Terraform action was run.") from None
    return None if result.returncode else result.stdout.strip()


def load_configuration(path: Path, admin_profile: str | None = None) -> tuple[dict[str, str], dict[str, str]]:
    """Read literal dotenv values without shell expansion and validate them."""
    if not path.is_file():
        raise ConfigurationError("The selected .env file does not exist.")
    return build_configuration(dict(dotenv_values(path, interpolate=False)), admin_profile)


def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Build a JSON object and reject a repeated key, which would otherwise let the last value win silently."""
    if len({key for key, _ in pairs}) != len(pairs):
        raise ValueError("duplicate key")
    return dict(pairs)


def mapped_collections(path: Path) -> set[object]:
    """The collections the committed bronze table map names."""
    try:
        rows = json.loads(path.read_text(encoding="utf-8"))["tables"]
        return {row["collection"] for row in rows}
    except (OSError, ValueError, KeyError, TypeError):
        raise ConfigurationError("The bronze table map could not be read: config/lakehouse/bronze_tables.json.") from None


def load_preparation(bucket: str, path: Path = PREPARATION_PATH, tables: Path = BRONZE_TABLES_PATH) -> dict[str, object]:
    """Read the committed IAM preparation inputs and refuse anything but the documented values; no rejected value is echoed.

    ``bronze_live_locations`` is a true/false flag in the file. When true, the two namespace locations of the data bucket are built here, as the stack
    input ``bronze_live_locations`` (a map) expects them; when false the map is empty.
    """
    if not path.is_file():
        raise ConfigurationError("The IAM preparation file is missing: config/aws/iam_preparation.json.")
    try:
        document = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_pairs)
    except ValueError:
        document = None
    if not isinstance(document, dict):
        raise ConfigurationError("The IAM preparation file must be one JSON object with unique keys.")
    if not document.keys() >= PREPARATION_NAMES or document.keys() - PREPARATION_NAMES - OPTIONAL_PREPARATION_NAMES:
        raise ConfigurationError(
            f"The IAM preparation file must hold the four inputs {', '.join(sorted(PREPARATION_NAMES))} "
            f"and may hold {', '.join(sorted(OPTIONAL_PREPARATION_NAMES))}."
        )
    for name in (*PREPARATION_FLAGS, *(flag for flag in OPTIONAL_PREPARATION_FLAGS if flag in document)):
        if not isinstance(document[name], bool):
            raise ConfigurationError(f"Set {name} to true or false in the IAM preparation file.")
    owner = document.get("athena_owner_user", "")
    if not isinstance(owner, str) or (owner and not OWNER_USER.fullmatch(owner)):
        raise ConfigurationError("Set athena_owner_user to empty or one IAM user name in the IAM preparation file.")
    topic = document.get("alerts_topic_arn")
    if "alerts_topic_arn" in document and (not isinstance(topic, str) or not ALERTS_TOPIC.fullmatch(topic)):
        raise ConfigurationError(
            "Set alerts_topic_arn to the ARN of the platform alerts topic (the platform output alerts_topic_arn), or leave it out, in the IAM preparation file."
        )
    for name, pattern in (("model_api_registry_key", REGISTRY_KEY), ("model_api_manifest_prefix", MANIFEST_PREFIX)):
        value = document.get(name, "")
        if not isinstance(value, str) or (value and (not pattern.fullmatch(value) or value.startswith("lakehouse/serving"))):
            raise ConfigurationError(f"Set {name} to empty or one object key without a leading or trailing slash in the IAM preparation file.")
    launch_families = document.get("airflow_launch_families", ["train"])
    if (
        not isinstance(launch_families, list)
        or len(set(map(str, launch_families))) != len(launch_families)
        or not all(item in LAUNCH_FAMILIES for item in launch_families)
        or (document.get("airflow_launch_prepared") is True and not launch_families)
    ):
        raise ConfigurationError(
            "Set airflow_launch_families to distinct job families, at least one while airflow_launch_prepared is true, in the IAM preparation file."
        )
    launch_prefix = document.get("airflow_launch_record_prefix", "lakehouse/launch_records/")
    if not isinstance(launch_prefix, str) or len(launch_prefix) > 256 or not LAUNCH_RECORD_PREFIX.fullmatch(launch_prefix) or ".." in launch_prefix:
        raise ConfigurationError(
            "Set airflow_launch_record_prefix to a key prefix that ends with a slash, with parts of letters, digits, underscores, dots and dashes."
        )
    secrets = document.get("publisher_secret_arns", {})
    if not isinstance(secrets, dict) or (
        secrets
        and (
            set(secrets) != PUBLISHER_SECRET_NAMES
            or not all(
                isinstance(arn, str) and re.fullmatch(rf"arn:aws:secretsmanager:[a-z0-9-]+:[0-9]{{12}}:secret:{name}-[?]{{6}}", arn)
                for name, arn in secrets.items()
            )
        )
    ):
        raise ConfigurationError(
            "Set publisher_secret_arns to empty or the ARNs of census_api_key, bls_api_key and hud_api_key, each ending in -?????? (six question marks), "
            "in the IAM preparation file."
        )
    for flag, literal in (
        ("alerts_topic_enabled", "alerts_topic_arn"),
        ("athena_owner_is_project_user", "athena_owner_user"),
        ("publisher_secret_arns_enabled", "publisher_secret_arns"),
    ):
        if document.get(flag) and document.get(literal):
            raise ConfigurationError(f"Set either {flag} or {literal} in the IAM preparation file, not both.")
    collection = document["bronze_qualification_collection"]
    if not isinstance(collection, str) or (collection and not COLLECTION_PATTERN.fullmatch(collection)):
        raise ConfigurationError("Set bronze_qualification_collection to empty or a publisher/collection name in the IAM preparation file.")
    if collection and collection not in mapped_collections(tables):
        raise ConfigurationError(
            "Set bronze_qualification_collection to a mapped collection; that value is not a mapped collection in config/lakehouse/bronze_tables.json."
        )
    locations = {"bronze": f"s3://{bucket}/lakehouse/bronze/", "bronze_dictionary": f"s3://{bucket}/lakehouse/bronze_dictionary/"}
    return {**document, "bronze_live_locations": locations if document["bronze_live_locations"] else {}}


# A well-formed subject prefix that names no real deployment, for an evaluation of the IAM stack whose result never depends on the repository.
STAND_IN_GITHUB_SUBJECT = "repo:example-owner@111/example-repository@222"


def stand_in_data_key(settings: Mapping[str, str]) -> str:
    """A well-formed key ARN of the account and region of ``settings``, for a render that needs the stack to plan with a data key but whose result never
    depends on the key: the boundary names (``render_policy.boundary_names``) and the plans of the role boundary matrix. Its key ID is all zeros."""
    return f"arn:aws:kms:{settings['aws_region']}:{settings['expected_account_id']}:key/00000000-0000-0000-0000-000000000000"


DATA_KEY_REFUSAL = (
    "The inputs need the data bucket key from the storage stack output data_key_arn (a key of the project account and region). "
    "Apply the storage stack's key first, then render again. No Terraform action was run."
)


def project_data_key(output: str | None, settings: Mapping[str, str]) -> str:
    """The key that the JSON of the storage output data_key_arn names, when it is a key of the account and region of ``settings``; else a refusal that
    echoes nothing the output holds. ``None`` is an output that could not be read."""
    try:
        key = json.loads(output) if output is not None else None
    except ValueError:
        key = None
    pattern = DATA_KEY_ARN.format(region=re.escape(settings["aws_region"]), account=re.escape(settings["expected_account_id"]))
    if not isinstance(key, str) or not re.fullmatch(pattern, key):
        raise ConfigurationError(DATA_KEY_REFUSAL)
    return key


def storage_data_key_arn(iam: Mapping[str, str], directory: Path) -> str:
    """The data bucket key from the output data_key_arn of the storage stack in ``directory``, or a refusal that echoes nothing the output or Terraform
    printed."""
    try:
        result = run_command("terraform", [f"-chdir={directory}", "output", "-json", "data_key_arn"], timeout=120)
    except (OSError, TimeoutExpired):
        raise ConfigurationError(DATA_KEY_REFUSAL) from None
    return project_data_key(result.stdout if result.returncode == 0 else None, iam)


BEFORE_DATA_KEY_REFUSAL = (
    "The render before the data key needs the state of the applied storage stack (its bucket_name output for the bucket of .env). No Terraform action was run."
)
DATA_KEY_EXISTS_REFUSAL = "The data key already exists in the storage stack: render the inputs without --before-data-key. No Terraform action was run."
# The key resources of infra/kms.tf. A create that failed after KMS made the key leaves it in the state as tainted, before its output exists.
DATA_KEY_RESOURCES = ("aws_kms_key.data", "aws_kms_alias.data")
DATA_KEY_OUTPUTS = ("data_key_arn", "data_key_alias")


def project_data_key_absent(state: str | None, settings: Mapping[str, str]) -> None:
    """``None`` (no key yet) when the JSON of the storage stack's state is an applied storage stack of the bucket of ``settings`` with no data key resource,
    tainted or not, and no data key output; else a refusal that echoes nothing the state holds. ``None`` as ``state`` is a state that could not be read."""
    try:
        document = json.loads(state) if state is not None else None
    except ValueError:
        document = None
    outputs = document.get("outputs") if isinstance(document, dict) else None
    resources = document.get("resources") if isinstance(document, dict) else None
    if not isinstance(outputs, dict) or not isinstance(resources, list) or not all(isinstance(item, dict) for item in resources):
        raise ConfigurationError(BEFORE_DATA_KEY_REFUSAL)
    bucket = outputs.get("bucket_name")
    if not isinstance(bucket, dict) or bucket.get("value") != settings["data_bucket_name"]:
        raise ConfigurationError(BEFORE_DATA_KEY_REFUSAL)
    addresses = {f"{item.get('type')}.{item.get('name')}" for item in resources if "module" not in item and item.get("mode") == "managed"}
    if any(name in outputs for name in DATA_KEY_OUTPUTS) or addresses & set(DATA_KEY_RESOURCES):
        raise ConfigurationError(DATA_KEY_EXISTS_REFUSAL)


def storage_before_data_key(iam: Mapping[str, str], directory: Path) -> None:
    """``None`` while the applied storage stack in ``directory`` holds no data key, read from one fresh read of its state (``terraform state pull``); else
    a refusal that echoes nothing the state or Terraform printed."""
    try:
        result = run_command("terraform", [f"-chdir={directory}", "state", "pull"], timeout=120)
    except (OSError, TimeoutExpired):
        raise ConfigurationError(BEFORE_DATA_KEY_REFUSAL) from None
    project_data_key_absent(result.stdout if result.returncode == 0 else None, iam)


# The resources of infra/main.tf, which the first storage apply of a new account creates, by address. tests/test_project_config.py checks the list.
FIRST_STORAGE_RESOURCES = frozenset(
    {
        "aws_s3_bucket.data",
        "aws_s3_bucket_lifecycle_configuration.data",
        "aws_s3_bucket_ownership_controls.data",
        "aws_s3_bucket_policy.tls",
        "aws_s3_bucket_public_access_block.data",
        "aws_s3_bucket_server_side_encryption_configuration.data",
        "aws_s3_bucket_versioning.data",
    }
)

# The records of the state protection and of the data key in plans/state_migration/, beside the record of the move of each stack.
DEPLOYMENT_RECORDS = ("state_protection", "data_key_cutover", "data_key_plan", "data_key_policy_plan")


# The way on from each thing that --new-account refuses. The guide gives the commands.
WAY_BACK = "do the steps of the way back after a first apply that stopped"
DEPLOYED_WAY = "The storage stack is applied already: go on with the order of a new account or the owner order where the deployment stands"
BACKEND_WAY = "Move infra/backend.tf aside and run this command again"
STATE_WAY = f"When the first apply finished, go on with a plan with --before-data-key. When it stopped, {WAY_BACK}"
WORKSPACE_WAY = "Use the default workspace and run this command again"
BUCKET_WAY = (
    f"When the bucket holds data, take the owner order in the checkout that holds its state. When a first apply that stopped left it, {WAY_BACK}. After a "
    "denied read, apply the policies of the project user or, for a name of another account, take the steps for another bucket name. After any other answer, "
    "run this command again later"
)
PLAN_WAY = "The plan comes from this checkout: use a clean checkout of a released commit and run this command again"


def new_account_refusal(found: str, way_on: str) -> ConfigurationError:
    """The refusal of ``--new-account``: what was found and the way on from there."""
    return ConfigurationError(
        f"--new-account makes the first storage of a new AWS account and works only from nothing: {found}. Nothing was applied. {way_on}. The steps are in "
        "docs/terraform_state_migration.md (first storage of a new account)."
    )


def refuse_unless_nothing(root: Path, storage: Mapping[str, str]) -> None:
    """Refuse unless the first storage apply starts from nothing: the checkout holds no record of a deployment, no backend and no state of the storage stack
    and selects the default workspace, and no account holds the bucket of ``.env``. The option does not go on with a first apply that stopped, so it reads
    neither a state nor a live bucket: a state file is refused whatever it holds, and so is every answer of S3 but the one that the bucket does not exist."""
    from scripts.infrastructure import access_logging, state_migration, state_protection

    names = (*DEPLOYMENT_RECORDS, *state_protection.STATE_STACKS)
    records = [*(root / state_protection.RECORD.with_name(f"{name}.json") for name in names), root / access_logging.RECORD]
    if held := [path.relative_to(root).as_posix() for path in records if os.path.lexists(path)]:
        raise new_account_refusal(f"this checkout holds a record of a deployment ({', '.join(held)})", DEPLOYED_WAY)
    directory = root / "infra"
    for name, kind, way_on in (
        ("backend.tf", "backend for its state", BACKEND_WAY),
        (".terraform/terraform.tfstate", "backend for its state", DEPLOYED_WAY),
        ("terraform.tfstate", "state", STATE_WAY),
    ):
        if os.path.lexists(directory / name):
            raise new_account_refusal(f"the storage stack has a {kind} (infra/{name})", way_on)
    try:
        state_migration.terraform_environment()
        state_migration.refuse_named_workspaces(directory)
    except state_migration.Stopped as stopped:
        raise new_account_refusal(str(stopped), WORKSPACE_WAY) from None
    target = state_protection.Deployment(storage["aws_profile"], storage["aws_region"], storage["data_bucket_name"], storage["expected_account_id"])
    if found := state_protection.bucket_found(target):
        raise new_account_refusal(found, BUCKET_WAY)


def first_storage_plan(plan: dict[str, Any]) -> None:
    """Refuse a plan that is not exactly one create of each resource of ``infra/main.tf``. An output may be created or stay without a value. The wrapper made
    ``plan`` in this run from a checkout without a state, so whatever else it holds comes from the configuration or from a state that appeared since."""
    found = [f"{item.get('address')} {' '.join(item['change']['actions'])}" for item in plan.get("resource_changes", [])]
    found += [
        f"output {name} {' '.join(item['actions'])}" for name, item in plan.get("output_changes", {}).items() if item["actions"] not in (["create"], ["no-op"])
    ]
    wanted = [f"{name} create" for name in FIRST_STORAGE_RESOURCES]
    if sorted(found) != sorted(wanted):
        other = {f"{entry} twice" if found.count(entry) > 1 else entry for entry in found if entry not in wanted or found.count(entry) > 1}
        other |= {f"no {entry}" for entry in wanted if entry not in found}
        raise new_account_refusal(f"the plan is not exactly the seven creates of infra/main.tf ({', '.join(sorted(other))})", PLAN_WAY)


def selected_services(services: object, allowed: tuple[str, ...] = ("host_root", "budget_alerts")) -> list[str]:
    """The service selection in the order of a Terraform set, or a refusal of any other form."""
    if not isinstance(services, list) or any(name not in allowed for name in services) or len(set(services)) != len(services):
        raise ConfigurationError(f"Choose each data_key_services value once among {', '.join(allowed)}.")
    return sorted(services)


def require_service_key(root: Path, services: object, key: object, allowed: tuple[str, ...] = ("host_root", "budget_alerts")) -> None:
    """Check service selections against the durable cutover record before writing inputs or checking a plan."""
    from scripts.infrastructure import data_key_cutover as cutover

    if not selected_services(services, allowed):
        return
    try:
        held = cutover.load(root, cutover.load_deployment(root))
    except cutover.Refused as error:
        raise ConfigurationError(str(error)) from None
    if held is None or held.stage not in cutover.SERVING or held.data_key_arn != key:
        raise ConfigurationError("The selected data_key_services need the recorded stage services-named or a later one, and its key.")


def derive_environment_inputs(
    preparation: Mapping[str, object], iam: Mapping[str, str], data_key: Callable[[Mapping[str, str]], str | None] | None = None
) -> dict[str, object]:
    """Build the inputs that hold .env values from the committed flags, and return the stack inputs without those flags.

    ``data_key_enabled`` renders the storage stack's data key as ``data_bucket_kms_key_arn``, which ``data_key`` reads; the flag without a reader is refused.
    The IAM render reads the key that the administrator created (``storage_data_key_arn``): no IAM render runs before the key.

    The topic, the Athena owner user and the secret ARNs follow the same naming rules as their stack validations: the topic is the platform alerts topic of the
    project, environment, account and region, and the owner is the project policy user (the profile name). A built value that fails its rule is refused.
    """
    region, account, project, environment = (iam[name] for name in ("aws_region", "expected_account_id", "project_name", "environment"))
    inputs = {name: value for name, value in preparation.items() if name not in DERIVED_PREPARATION_FLAGS}
    if preparation.get("alerts_topic_enabled"):
        topic = f"arn:aws:sns:{region}:{account}:{project}_alerts_{environment}"
        if not ALERTS_TOPIC.fullmatch(topic):
            raise ConfigurationError(
                "The alerts topic built from .env is not a valid topic ARN; check AWS_REGION, AWS_ACCOUNT_ID, PROJECT_NAME and ENVIRONMENT."
            )
        inputs["alerts_topic_arn"] = topic
    if preparation.get("athena_owner_is_project_user"):
        owner = f"{project}_{environment}"
        if not OWNER_USER.fullmatch(owner):
            raise ConfigurationError("The project policy user built from .env is not a valid IAM user name; check PROJECT_NAME and ENVIRONMENT.")
        inputs["athena_owner_user"] = owner
    if preparation.get("publisher_secret_arns_enabled"):
        # The key keeps its logical name; the secret is the one that .env names (an unset name keeps the variable's default, which is the logical name).
        inputs["publisher_secret_arns"] = {
            name: f"arn:aws:secretsmanager:{region}:{account}:secret:{iam.get(PUBLISHER_SECRET_VARIABLES[name], name)}-??????"
            for name in sorted(PUBLISHER_SECRET_NAMES)
        }
    if preparation.get("data_key_enabled"):
        if data_key is None:
            raise ConfigurationError(DATA_KEY_REFUSAL)
        inputs["data_bucket_kms_key_arn"] = data_key(iam)
    if "data_key_services" in inputs:
        # The stand-in key serves renders that never reach a plan of the deployment, so no cutover record can name it.
        if data_key is not stand_in_data_key:
            require_service_key(REPO_ROOT, inputs["data_key_services"], inputs.get("data_bucket_kms_key_arn"))
        inputs["data_key_services"] = selected_services(inputs["data_key_services"])
    return inputs


def verify_project_identity(storage: dict[str, str]) -> None:
    """Reject identities outside the configured account and same-named project user."""
    environment = os.environ.copy()
    for name in CREDENTIAL_VARIABLES:
        environment.pop(name, None)
    command = [
        "aws",
        "sts",
        "get-caller-identity",
        "--profile",
        storage["aws_profile"],
        "--region",
        storage["aws_region"],
        "--output",
        "json",
        "--no-cli-pager",
    ]
    try:
        result = run_command(command[0], command[1:], env=environment, timeout=30)
    except (OSError, TimeoutExpired):
        raise ConfigurationError("Could not verify the project AWS identity; check AWS CLI access and local profile credentials.") from None
    if result.returncode:
        raise ConfigurationError("Could not verify the project AWS identity; check local profile credentials. No plan or apply was run.")
    try:
        identity = json.loads(result.stdout)
    except ValueError:
        raise ConfigurationError("AWS identity verification returned an invalid response.") from None
    if not isinstance(identity, dict):
        raise ConfigurationError("AWS identity verification returned an invalid response.")
    account = storage["expected_account_id"]
    arn = identity.get("Arn")
    matches_user = isinstance(arn, str) and arn.startswith(f"arn:aws:iam::{account}:user/") and arn.rsplit("/", 1)[-1] == storage["aws_profile"]
    if identity.get("Account") != account or not matches_user:
        raise ConfigurationError("The project profile must authenticate as its same-named IAM user in the configured account. No plan or apply was run.")


def dvc_local_config(storage: Mapping[str, str], data_key_arn: str | None) -> str:
    """The ignored DVC configuration that names the remote: the ``dvc/`` prefix of the data bucket, with the data key its uploads name. ``None`` is a storage
    stack that has no key yet."""
    naming = "" if data_key_arn is None else f"    sse = aws:kms\n    sse_kms_key_id = {data_key_arn}\n"
    return (
        f"[core]\n    remote = {DVC_REMOTE_NAME}\n"
        f"['remote \"{DVC_REMOTE_NAME}\"']\n    url = s3://{storage['data_bucket_name']}/dvc/\n    region = {storage['aws_region']}\n{naming}"
    )


def write_or_check(path: Path, values: Mapping[str, object], check: bool = False) -> None:
    """Atomically write owner-only JSON inputs or reject stale generated bytes."""
    write_text_or_check(path, json.dumps(values, indent=2, sort_keys=True) + "\n", check)


def write_text_or_check(path: Path, content: str, check: bool = False) -> None:
    """Atomically write an owner-only file or reject stale generated bytes."""
    if check:
        if not path.is_file() or path.read_text(encoding="utf-8") != content:
            raise ConfigurationError(f"Generated configuration is stale: {path.name}; render it from .env.")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    # Atomic private writes keep account-specific inputs out of partially written files.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=".config_", delete=False, encoding="utf-8") as handle:
        temporary = Path(handle.name)
        try:
            os.chmod(temporary, 0o600)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def with_project_names(iam: Mapping[str, Any]) -> dict[str, Any]:
    """The inputs of the IAM stack with every parameter and role name that its variables default to, moved to the project of the settings."""
    from scripts.infrastructure.stack_settings import INFRA, project_parameter_values

    return {**iam, **project_parameter_values(INFRA / "iam", iam["project_name"])}


def verify_plan_variables(
    plan: dict[str, Any], expected: Mapping[str, object], preparation: Mapping[str, object] | None = None, targeted: bool = False
) -> None:
    """Only targeted plans may be incomplete. Reject errors. Check supplied inputs and compare the rest with the defaults declared in the plan."""
    if plan.get("errored") or not (plan.get("complete") or targeted):
        raise ConfigurationError("Only a complete, successful saved plan may be applied.")
    actual = {name: item.get("value") for name, item in plan.get("variables", {}).items()}
    if {name: value for name, value in actual.items() if name in expected} != expected:
        raise ConfigurationError("Saved plan inputs differ from .env or the selected profile; create and review a fresh plan.")
    declared = plan.get("configuration", {}).get("root_module", {}).get("variables", {})
    if COMMITTED_REPOSITORY_INPUT in actual.keys() | declared.keys() or declared.get(GITHUB_SUBJECT_INPUT, {}).get("default") is not None:
        raise ConfigurationError(
            f"Saved plan takes the trusted GitHub repository from a committed default and not from {GITHUB_REPOSITORY_KEY}; create and review a fresh plan."
        )
    wanted = preparation or {}
    if actual.get("data_key_services", []) != wanted.get("data_key_services", []):
        raise ConfigurationError("Saved plan data_key_services differ from the reviewed IAM preparation. Create and review a fresh plan.")
    if {name: value for name, value in actual.items() if name in wanted} != wanted:
        raise ConfigurationError("Saved plan IAM preparation inputs differ from config/aws/iam_preparation.json; create and review a fresh plan.")
    for name in sorted(actual.keys() - expected.keys() - wanted.keys()):
        if "default" not in declared.get(name, {}) or actual[name] != declared[name]["default"]:
            raise ConfigurationError(f"Saved plan input {name} is not its committed default; create and review a fresh plan.")


def parameter_name(node: dict[str, Any]) -> str | None:
    """Return the first string name in values, the constant expression or the planned change."""
    candidates = (
        (node.get("values") or {}).get("name"),
        ((node.get("expressions") or {}).get("name") or {}).get("constant_value"),
        ((node.get("change") or {}).get("after") or {}).get("name"),
    )
    return next((name for name in candidates if isinstance(name, str)), None)


def public_parameter(node: dict[str, Any]) -> bool:
    """True for a data source that reads a public AWS-published parameter (a name under ``/aws/service/``, such as the ECS image id): it holds no secret."""
    kind, name = node.get("type"), parameter_name(node)
    return node.get("mode") == "data" and kind == "aws_ssm_parameter" and isinstance(name, str) and name.startswith(PUBLIC_PARAMETER_PREFIX)


def secret_resources(node: object) -> list[str]:
    """The address of every Secrets Manager or Parameter Store resource, data source or ephemeral resource anywhere in a saved plan's JSON.

    A data source of a public AWS parameter (``/aws/service/...``) is not listed.
    """
    found: list[str] = []
    if isinstance(node, dict):
        kind = node.get("type")
        if isinstance(kind, str) and SECRET_RESOURCE_TYPE.match(kind) and ("mode" in node or "address" in node) and not public_parameter(node):
            found.append(str(node.get("address") or kind))
        for child in node.values():
            found += secret_resources(child)
    elif isinstance(node, list):
        for child in node:
            found += secret_resources(child)
    return found


def verify_plan_resources(plan: dict[str, Any]) -> None:
    """Reject a saved plan that creates, reads or declares a Secrets Manager secret or a Parameter Store parameter: no secret value enters Terraform."""
    found = sorted(set(secret_resources(plan)))
    if found:
        raise ConfigurationError(
            f"Saved plan declares a secret or parameter resource or data source ({', '.join(found)}); no secret may be managed by Terraform."
        )


# The resource types of the IAM stack that the project profile refreshes and only the owner changes, with the name a refusal gives them. The GitHub OpenID
# Connect provider is an account-wide trust of GitHub. A Session Manager forward document fixes the port of a session, so it restricts the project user's own
# access to the host.
GITHUB_PROVIDER_TYPE = "aws_iam_openid_connect_provider"
OWNER_ONLY_RESOURCES = {GITHUB_PROVIDER_TYPE: "the GitHub OIDC provider", "aws_ssm_document": "a Session Manager forward document"}


def refuse_second_github_provider(plan: dict[str, Any], storage: Mapping[str, str], admin_profile: str) -> None:
    """Stop before the apply of a plan that makes the GitHub sign-in provider in an account that has one: AWS allows one, so the apply would fail half way."""
    made = [
        item for item in plan.get("resource_changes", []) if item.get("type") == GITHUB_PROVIDER_TYPE and item.get("change", {}).get("actions") == ["create"]
    ]
    if not made:
        return
    from scripts.infrastructure.aws_answers import cli_error_code

    provider = github_provider_arn(storage["expected_account_id"])
    environment = {name: value for name, value in os.environ.items() if name not in CREDENTIAL_VARIABLES}
    arguments = ["iam", "get-open-id-connect-provider", "--open-id-connect-provider-arn", provider, "--profile", admin_profile, "--output", "json"]
    try:
        result = run_command("aws", [*arguments, "--no-cli-pager"], env=environment, timeout=30)
    except (OSError, TimeoutExpired):
        result = None
    if result is not None and result.returncode == 0:
        raise ConfigurationError(
            f"This account already has a GitHub sign-in provider, and AWS allows only one. Add {GITHUB_PROVIDER_KEY}={github_provider_arn('<AWS_ACCOUNT_ID>')} "
            "to .env with your own AWS_ACCOUNT_ID, then plan again. This set then uses the provider and never changes or removes it. No apply was run."
        )
    if result is None or cli_error_code(result.stderr, "GetOpenIDConnectProvider") != "NoSuchEntity":
        raise ConfigurationError(
            "The plan makes the GitHub sign-in provider, but the account's present provider could not be read with the administrator profile. Check its "
            "sign-in and its permission iam:GetOpenIDConnectProvider, then run the same command again. No apply was run."
        )


def verify_owner_only_resources(plan: dict[str, Any]) -> None:
    """Reject a saved plan of the project profile that creates, changes, replaces or removes a resource that only the owner changes.

    The policies of the project profile grant reads on these resources and nothing else. The owner's route is a plan and an apply with ``--admin-profile``: a
    saved plan names the profile it was made with, so the owner makes a new plan. A service that is enabled creates its forward document and one that is
    disabled deletes it, so such a change takes the same route.
    """
    changed = sorted(
        f"{OWNER_ONLY_RESOURCES[item['type']]} ({item.get('address') or item['type']})"
        for item in plan.get("resource_changes", [])
        if item.get("type") in OWNER_ONLY_RESOURCES and not set(item.get("change", {}).get("actions", [])) <= {"no-op", "read"}
    )
    if changed:
        raise ConfigurationError(
            f"Saved plan changes {', '.join(changed)}: the owner applies that change. Plan again with terraform.sh --iam --admin-profile <profile> plan, "
            "review the plan and apply it with the same --admin-profile. The project profile only refreshes these resources. No apply was run."
        )


def main() -> None:
    """Render or check configuration without disclosing private values."""
    parser = argparse.ArgumentParser(description="Render ignored Terraform inputs from .env without printing values.")
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    parser.add_argument("--stack", choices=("storage", "iam", "both", "dvc"), default="both", help="dvc renders only the ignored .dvc/config.local.")
    parser.add_argument("--dvc-config", type=Path, default=DVC_LOCAL_CONFIG, help="Where --stack dvc writes the DVC remote.")
    parser.add_argument("--admin-profile")
    parser.add_argument(
        "--mlflow-retention", action="store_true", help="Render mlflow_retention_enabled for the storage stack; without it the stack keeps its default (off)."
    )
    parser.add_argument(
        "--athena-retention", action="store_true", help="Render athena_retention_enabled for the storage stack; without it the stack keeps its default (off)."
    )
    parser.add_argument(
        "--prometheus-history-retention",
        action="store_true",
        help="Render prometheus_history_retention_enabled for the storage stack; without it the stack keeps its default (off).",
    )
    parser.add_argument(
        "--data-key-cutover",
        action="store_true",
        help="Render data_key_writes_required = false for the first storage apply of the data key cutover: the key exists, no write is denied yet.",
    )
    parser.add_argument(
        "--before-data-key",
        action="store_true",
        help="Render the storage inputs or the DVC remote with no data key, for the time before the key exists; refused once it does (no IAM render).",
    )
    parser.add_argument(
        "--new-account",
        action="store_true",
        help="Render the storage inputs with no data key for the first storage apply of a new, empty account, which works only from nothing: a checkout "
        "without a state and an account without the bucket. With --check-plan, the plan is the one that the wrapper made in the same run: it must be "
        "exactly the seven creates of infra/main.tf.",
    )
    parser.add_argument(
        "--state-admin",
        metavar="role/NAME",
        help="Render terraform_state_enabled and terraform_state_admin_principals for the storage stack (the state prefix of the project bucket, with the "
        "administrator that can recover the state; the project profile reads and writes every stack state, the iam stack included); without it the stack "
        "keeps its defaults (off).",
    )
    parser.add_argument(
        "--access-logging",
        metavar="role/NAME",
        help="Render access_logging_enabled and access_logging_reader_principals for the storage stack (server access logs of the project bucket in a logging "
        "bucket, readable only by the administrator you name); without it the stack keeps its defaults (off).",
    )
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--check-plan", type=Path)
    parser.add_argument("--verify-identity", action="store_true", help="Verify that the project profile authenticates as the derived policy user.")
    arguments = parser.parse_args()
    try:
        storage, iam = load_configuration(arguments.env_file, arguments.admin_profile)
        storage_inputs: dict[str, Any] = dict(storage)
        if arguments.mlflow_retention:
            if arguments.stack != "storage":
                raise ConfigurationError("--mlflow-retention belongs to the storage stack: select --stack storage.")
            storage_inputs["mlflow_retention_enabled"] = True
        if arguments.athena_retention:
            if arguments.stack != "storage":
                raise ConfigurationError("--athena-retention belongs to the storage stack: select --stack storage.")
            storage_inputs["athena_retention_enabled"] = True
        if arguments.prometheus_history_retention:
            if arguments.stack != "storage":
                raise ConfigurationError("--prometheus-history-retention belongs to the storage stack: select --stack storage.")
            storage_inputs["prometheus_history_retention_enabled"] = True
        if arguments.data_key_cutover:
            if arguments.stack != "storage":
                raise ConfigurationError("--data-key-cutover belongs to the storage stack: select --stack storage.")
            storage_inputs["data_key_writes_required"] = False
        if arguments.admin_profile is not None and arguments.stack == "storage":
            # The administrator's first key apply: no project role exists yet, so the key policy names none, and the administrator profile signs it.
            if not arguments.data_key_cutover:
                raise ConfigurationError("An administrator profile plans the storage stack only for the first key apply: add --data-key-cutover.")
            storage_inputs |= {"data_key_roles_named": False, "key_admin_profile": arguments.admin_profile}
        if arguments.state_admin is not None:
            if arguments.stack != "storage":
                raise ConfigurationError("--state-admin belongs to the storage stack: select --stack storage.")
            if not owner_principal(arguments.state_admin):
                raise ConfigurationError(f"--state-admin takes {OWNER_PRINCIPAL_RULE}.")
        if arguments.access_logging is not None:
            if arguments.stack != "storage":
                raise ConfigurationError("--access-logging belongs to the storage stack: select --stack storage.")
            if not owner_principal(arguments.access_logging):
                raise ConfigurationError(f"--access-logging takes {OWNER_PRINCIPAL_RULE}.")
        storage_inputs |= principal_inputs(arguments.state_admin, arguments.access_logging)
        if arguments.before_data_key:
            if arguments.stack in ("both", "iam") or arguments.data_key_cutover:
                raise ConfigurationError(
                    "--before-data-key needs --stack storage or dvc and cannot be combined with --data-key-cutover. The IAM stack is rendered once, with the "
                    "key that the administrator created."
                )
            storage_inputs |= {"data_key_enabled": False, "data_key_writes_required": False}
        if arguments.new_account:
            if arguments.stack != "storage" or arguments.before_data_key or storage_inputs != storage:
                raise ConfigurationError("--new-account needs --stack storage and takes no other option of the storage stack.")
            # The project profile signs the first storage apply: a null in the inputs overrides whatever default the variable has.
            storage_inputs |= {"data_key_enabled": False, "data_key_writes_required": False, "key_admin_profile": None}
            refuse_unless_nothing(REPO_ROOT, storage)
        # The key policy of the storage stack names the GitHub roles that the IAM stack creates, from the step after the key. Its plans hold the same input. The
        # earlier storage plans hold a null, so a plan from before the input is told apart.
        storage_inputs[GITHUB_SUBJECT_INPUT] = None
        names_roles = storage_inputs.get("data_key_enabled", True) and storage_inputs.get("data_key_roles_named", True)
        if arguments.stack in ("iam", "both") or (arguments.stack == "storage" and names_roles):
            repository = github_subject_input(arguments.env_file, REPO_ROOT)
            iam |= repository
            storage_inputs |= repository
        selected = {"storage": (REPO_ROOT / "infra", storage_inputs), "iam": (REPO_ROOT / "infra" / "iam", iam)}
        selected["iam"] = (selected["iam"][0], with_project_names(iam))
        if arguments.before_data_key and arguments.stack == "storage":
            storage_before_data_key(storage, selected["storage"][0])
        preparation = load_preparation(storage["data_bucket_name"]) if arguments.stack in ("iam", "both") else None
        if preparation is not None:
            preparation = derive_environment_inputs(preparation, iam, lambda settings: storage_data_key_arn(settings, selected["storage"][0]))
            if load_raw_without_history(arguments.env_file):
                preparation = {**preparation, "raw_without_history_enabled": True}
        if arguments.check_plan:
            if arguments.stack in ("both", "dvc"):
                raise ConfigurationError("Select one Terraform stack when checking a saved plan.")
            directory, values = selected[arguments.stack]
            # Resolve the existing Terraform CLI through the project operator's PATH; never invoke a shell.
            command = ["terraform", f"-chdir={directory}", "show", "-json", str(arguments.check_plan.resolve())]
            try:
                result = run_command(command[0], command[1:], timeout=120)
            except TimeoutExpired:
                raise ConfigurationError("The saved plan could not be inspected in time; no apply was run.") from None
            if result.returncode:
                raise ConfigurationError("The saved plan could not be inspected; no apply was run.")
            plan = json.loads(result.stdout)
            verify_plan_resources(plan)
            if arguments.stack == "iam" and arguments.admin_profile is None:
                verify_owner_only_resources(plan)
            verify_plan_variables(plan, values, preparation)
            if arguments.stack == "iam" and arguments.admin_profile is not None:
                refuse_second_github_provider(plan, storage, arguments.admin_profile)
            if arguments.new_account:
                first_storage_plan(plan)
        if arguments.verify_identity and arguments.admin_profile is not None and arguments.stack == "storage":
            from scripts.infrastructure.data_key_cutover import verify_administrator_identity
            from scripts.infrastructure.state_protection import Refused

            try:
                verify_administrator_identity(storage, arguments.admin_profile, arguments.state_admin or "")
            except Refused as refusal:
                raise ConfigurationError(f"{refusal}. No plan or apply was run.") from None
        elif arguments.verify_identity:
            verify_project_identity(storage)
        if arguments.stack == "dvc":
            dvc_key: str | None = None
            if arguments.before_data_key:
                storage_before_data_key(iam, selected["storage"][0])
            else:
                dvc_key = storage_data_key_arn(iam, selected["storage"][0])
            write_text_or_check(arguments.dvc_config, dvc_local_config(storage, dvc_key), arguments.check)
        for name, (directory, values) in selected.items():
            if arguments.stack in (name, "both"):
                stored_values = {key: value for key, value in values.items() if key != "admin_profile"}
                write_or_check(directory / "deployment.auto.tfvars.json", stored_values, arguments.check)
                if name == "iam" and preparation is not None:
                    write_or_check(directory / "preparation.auto.tfvars.json", preparation, arguments.check)
    except (ConfigurationError, OSError, ValueError) as error:
        parser.error(str(error))
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("event=project_configuration %(message)s"))
    logger.addHandler(handler)
    try:
        if arguments.verify_identity:
            logger.info("Verified that the project profile authenticates as the derived policy user in the configured account.")
        subject = "DVC remote configuration" if arguments.stack == "dvc" else "Terraform inputs"
        logger.info(f"Verified .env-derived {subject}." if arguments.check else f"Rendered private {subject} from .env.")
    finally:
        logger.removeHandler(handler)


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__`` and other modules import it by its package name, with exception classes of its own. Run the package copy,
    # so that every module shares one set of classes.
    from scripts.infrastructure.render_project_config import main as packaged_main

    packaged_main()
