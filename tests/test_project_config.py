"""Retained configuration safeguards using generic synthetic inputs only."""

import json
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import data_key_cutover, render_jobs_config
from scripts.infrastructure import render_project_config as renderer
from scripts.infrastructure.github_stand_in import ORIGIN, REPOSITORY, write_gh
from scripts.infrastructure.render_project_config import (
    SECRET_NAME_SETTINGS,
    ConfigurationError,
    alert_email_input,
    build_configuration,
    load_docker_id,
    verify_plan_variables,
)
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from tests.support import check

# The committed defaults in the shape the renderer reads; config/aws/iam_preparation.json is the reviewed file: flags and non-environment values only.
DEFAULT_PREPARATION = Path(__file__).parent / "fixtures" / "iam_preparation_default.json"
# The live IAM apply inputs, keys and shapes only: the account, region, bucket and project are placeholders. They hold the bronze and bronze_stage launch
# families and the six prepared flags of the live roles, and the publisher secret ARNs in their wildcard form.
LIVE_INPUTS = Path(__file__).parent / "fixtures" / "iam_live_inputs_sanitized.json"

# The IAM input that a render adds: the subject prefix that GitHub gives for the repository of .env.
GITHUB_SUBJECT = {"github_oidc_subject_prefix": renderer.STAND_IN_GITHUB_SUBJECT}

TEST_PROJECT_NAME = "example_project"
TEST_ENVIRONMENT = "dev"
# The project profile and its IAM user are named <project>_<environment>.
TEST_PROJECT_PROFILE = f"{TEST_PROJECT_NAME}_{TEST_ENVIRONMENT}"


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The settings of .env, at the last recorded stage of the key move with the key of the storage stack: the committed services on the key render in any
    checkout."""
    settings = {
        "AWS_ACCOUNT_ID": "111111111111",
        "AWS_PROFILE": TEST_PROJECT_PROFILE,
        "AWS_REGION": "eu-west-1",
        "ENVIRONMENT": TEST_ENVIRONMENT,
        "PROJECT_NAME": TEST_PROJECT_NAME,
        "S3_BUCKET": "example-project-ci-bucket",
        "GITHUB_REPOSITORY": REPOSITORY,
    }
    monkeypatch.setattr(renderer, "origin_url", lambda _root: ORIGIN)
    monkeypatch.setattr(renderer, "github_subject", lambda _repository: GITHUB_SUBJECT["github_oidc_subject_prefix"])
    monkeypatch.setattr(data_key_cutover, "load_deployment", lambda _root: None)
    monkeypatch.setattr(data_key_cutover, "load", lambda _root, _target: data_key_cutover.Record(data_key_cutover.SERVICES_NAMED, storage_key(settings)))
    return settings


@pytest.fixture
def caller_identity(environment: dict[str, Any]) -> dict[str, Any]:
    return {"Account": environment["AWS_ACCOUNT_ID"], "Arn": f"arn:aws:iam::{environment['AWS_ACCOUNT_ID']}:user/{environment['AWS_PROFILE']}"}


def test_configuration_has_one_source_and_no_credentials(environment: dict[str, Any]) -> None:
    storage, iam = build_configuration(environment)
    check(
        storage["expected_account_id"] == iam["expected_account_id"] == environment["AWS_ACCOUNT_ID"],
        'storage["expected_account_id"] == iam["expected_account_id"] == environment["AWS_ACCOUNT_ID"]',
    )
    check(
        storage["data_bucket_name"] == iam["data_bucket_name"] == environment["S3_BUCKET"],
        'storage["data_bucket_name"] == iam["data_bucket_name"] == environment["S3_BUCKET"]',
    )
    check(
        storage["project_name"] == iam["project_name"] == environment["PROJECT_NAME"],
        'storage["project_name"] == iam["project_name"] == environment["PROJECT_NAME"]',
    )
    names = {"glue_name_format": f"{TEST_PROJECT_NAME}_%s_{TEST_ENVIRONMENT}"}
    check(iam == storage | names, "the IAM inputs add the form of the Glue names; the render of the IAM stack adds the trusted GitHub repository")
    kept, short = build_configuration({**environment, "GLUE_SHORT_NAMES": "true"})
    check(kept == short == storage, "with the short names the IAM inputs are the storage inputs")
    check(storage["aws_profile"] == environment["AWS_PROFILE"], 'storage["aws_profile"] == environment["AWS_PROFILE"]')
    check(storage["environment"] == iam["environment"] == TEST_ENVIRONMENT, 'storage["environment"] == iam["environment"] == TEST_ENVIRONMENT')
    check(
        set(storage) == {"expected_account_id", "data_bucket_name", "project_name", "aws_profile", "aws_region", "environment"},
        'set(storage) == {"expected_account_id", "data_bucket_name", "project_name", "aws_profile", "aws_region", "environment"}',
    )


@pytest.mark.parametrize("name", ["abc", "a1_b2", "p" * 35, "healthcare_hai_prediction"])
def test_a_project_name_that_works_everywhere_is_accepted(environment: dict[str, Any], name: str) -> None:
    for stage in ("dev", "prod"):
        storage, _ = build_configuration(
            {**environment, "PROJECT_NAME": name, "ENVIRONMENT": stage, "AWS_PROFILE": f"{name}_{stage}", "S3_BUCKET": "example-data"}
        )
        check(storage["project_name"] == name, "the name is read as it is written")


@pytest.mark.parametrize("name", ["ab", "p" * 36, "1abc", "Abc", "a-b", "a__b", "abc_", "_abc", "aws_data", "ssm_data", "amazon_data", "amzn_data", "awsdata"])
def test_a_project_name_that_a_service_refuses_stops_the_first_render_and_names_the_rule(environment: dict[str, Any], name: str) -> None:
    with pytest.raises(ConfigurationError) as error:
        build_configuration({**environment, "PROJECT_NAME": name, "AWS_PROFILE": f"{name}_dev"})
    check("PROJECT_NAME" in str(error.value) and "3 to 35" in str(error.value), "the error names the setting and the limit")
    check(name not in str(error.value).split(), "the error does not repeat the value")


# The longest bucket name that the IAM policies hold beside a project name, in the region with the longest code and in a short one.
@pytest.mark.parametrize(
    ("project", "region", "stage", "longest"),
    [
        ("p" * 35, "ap-southeast-2", "prod", 11),
        ("p" * 35, "us-west-2", "dev", 26),
        ("p" * 16, "ap-southeast-2", "prod", 63),
        ("p" * 25, "us-west-2", "dev", 54),
    ],
)
def test_names_that_are_too_long_together_stop_the_first_render_with_the_longest_bucket_name(
    environment: dict[str, Any], project: str, region: str, stage: str, longest: int
) -> None:
    names = {**environment, "PROJECT_NAME": project, "AWS_REGION": region, "ENVIRONMENT": stage, "AWS_PROFILE": f"{project}_{stage}"}
    storage, _ = build_configuration({**names, "S3_BUCKET": "b" * longest})
    check(storage["data_bucket_name"] == "b" * longest, "the longest bucket name is accepted")
    if longest < 63:
        with pytest.raises(ConfigurationError, match=f"S3_BUCKET of at most {longest} characters"):
            build_configuration({**names, "S3_BUCKET": "b" * (longest + 1)})


def test_admin_selection_does_not_change_project_profile(environment: dict[str, Any]) -> None:
    storage, iam = build_configuration(environment, "example_admin")
    check(storage["aws_profile"] == TEST_PROJECT_PROFILE, 'storage["aws_profile"] == TEST_PROJECT_PROFILE')
    check(iam["admin_profile"] == "example_admin", 'iam["admin_profile"] == "example_admin"')
    check(iam["aws_profile"] == TEST_PROJECT_PROFILE, 'iam["aws_profile"] == TEST_PROJECT_PROFILE')
    check(environment["AWS_PROFILE"] == TEST_PROJECT_PROFILE, 'environment["AWS_PROFILE"] == TEST_PROJECT_PROFILE')


@pytest.mark.parametrize("name", ["AWS_ACCOUNT_ID", "AWS_REGION", "PROJECT_NAME", "S3_BUCKET", "AWS_PROFILE", "ENVIRONMENT"])
def test_missing_values_are_rejected(environment: dict[str, Any], name: str) -> None:
    del environment[name]
    with pytest.raises(ConfigurationError):
        build_configuration(environment)


@pytest.mark.parametrize(
    "name,value",
    [
        ("AWS_ACCOUNT_ID", "bad"),
        ("PROJECT_NAME", "wrong-name"),
        ("S3_BUCKET", "*"),
        ("AWS_PROFILE", "example_admin"),
        ("AWS_PROFILE", "example_project_user"),
        ("ENVIRONMENT", "development"),
    ],
)
def test_invalid_values_are_rejected_without_echoing_values(environment: dict[str, Any], name: str, value: str) -> None:
    environment[name] = value
    with pytest.raises(ConfigurationError) as error:
        build_configuration(environment)
    check(value not in str(error.value), "value not in str(error.value)")


@pytest.mark.parametrize("value", [TEST_PROJECT_PROFILE, "example_different_user", ""])
def test_unsupported_configuration_is_rejected(environment: dict[str, Any], value: str) -> None:
    environment["EXAMPLE_UNUSED_SETTING"] = value
    with pytest.raises(ConfigurationError, match="Unsupported .env settings"):
        build_configuration(environment)


@pytest.mark.parametrize("value", ["owner@example.org", "first.last+alerts@mail.example.org", ""])
def test_alert_email_is_an_optional_key_that_stays_out_of_the_storage_and_iam_inputs(environment: dict[str, Any], value: str) -> None:
    plain_storage, plain_iam = build_configuration(environment)
    environment["ALERT_EMAIL"] = value
    storage, iam = build_configuration(environment)
    check(storage == plain_storage and iam == plain_iam, "the alert address reaches neither the storage nor the IAM inputs")
    check(alert_email_input(environment) == ({"alert_email": value} if value else {}), "only a set address becomes the alerts root input")


@pytest.mark.parametrize("value", [None, ""])
def test_unset_or_empty_alert_email_renders_no_input(environment: dict[str, Any], value: str | None) -> None:
    environment["ALERT_EMAIL"] = value
    build_configuration(environment)
    check(alert_email_input(environment) == {}, "an unset or empty alert address renders no input")
    check(alert_email_input({}) == {}, "a missing key renders no input")


@pytest.mark.parametrize(
    "value",
    [
        "owner@example.org,other@example.org",
        "owner@example.org other@example.org",
        "owner@example.org;other@example.org",
        "Owner <owner@example.org>",
        "mailto:owner@example.org",
        " owner@example.org",
        "owner@example.org ",
        "owner@example",
        "owner@",
        "@example.org",
        "owner",
        "owner@@example.org",
        "owner@example..org",
        "own er@example.org",
        "owner@example.org\n",
        "a" * 250 + "@example.org",
        "your-alert-email",
    ],
)
def test_alert_email_must_be_one_plain_address_and_is_never_echoed(environment: dict[str, Any], value: str) -> None:
    environment["ALERT_EMAIL"] = value
    with pytest.raises(ConfigurationError) as error:
        build_configuration(environment)
    check(value.strip() not in str(error.value), "the rejected value is not echoed")
    check("ALERT_EMAIL" in str(error.value), "the error names the key")
    with pytest.raises(ConfigurationError):
        alert_email_input(environment)


def test_unset_secret_names_and_docker_id_render_no_input(environment: dict[str, Any]) -> None:
    plain_storage, plain_iam = build_configuration(environment)
    for key in SECRET_NAME_SETTINGS:
        environment[key] = ""
    environment["DHI_USERNAME"] = ""
    storage, iam = build_configuration(environment)
    check(storage == plain_storage and iam == plain_iam, "an empty setting renders no input")


def test_secret_names_render_as_iam_inputs_only_and_the_docker_id_renders_nowhere(environment: dict[str, Any]) -> None:
    environment.update({"BLS_SECRET_NAME": "team/bls_key", "CENSUS_SECRET_NAME": "census_key", "HUD_SECRET_NAME": "hud_key", "JEV_SECRET_NAME": "jev_key"})
    environment.update({"DHI_TOKEN_SECRET_NAME": "docker_read_token", "DHI_USERNAME": "exampleowner"})
    plain_storage, plain_iam = build_configuration({key: value for key, value in environment.items() if key not in (*SECRET_NAME_SETTINGS, "DHI_USERNAME")})
    storage, iam = build_configuration(environment)
    check(storage == plain_storage, "no secret name and no Docker ID reaches the storage inputs")
    check(
        {key: value for key, value in iam.items() if key not in plain_iam}
        == {
            "bls_secret_name": "team/bls_key",
            "census_secret_name": "census_key",
            "hud_secret_name": "hud_key",
            "jev_secret_name": "jev_key",
            "dhi_token_secret_name": "docker_read_token",
        },
        "each set secret name becomes the Terraform input of its variable",
    )
    check("exampleowner" not in json.dumps([storage, iam]), "the Docker ID is no Terraform input")


@pytest.mark.parametrize("key", sorted(SECRET_NAME_SETTINGS))
@pytest.mark.parametrize("value", ["has space", "wild*", "wild?", "arn:aws:x", "a" * 61, "a" * 513, "name\n", "your name"])
def test_a_secret_name_must_be_one_plain_secret_name_and_is_never_echoed(environment: dict[str, Any], key: str, value: str) -> None:
    environment[key] = value
    with pytest.raises(ConfigurationError) as error:
        build_configuration(environment)
    check(key in str(error.value) and value not in str(error.value), "the error names the key and does not echo the value")


@pytest.mark.parametrize("key", sorted(SECRET_NAME_SETTINGS))
def test_a_secret_name_of_60_characters_is_accepted_and_the_limit_is_the_one_of_terraform(environment: dict[str, Any], key: str) -> None:
    from scripts.infrastructure import secret_store

    limit = secret_store.shared_secret_name_max(Path(__file__).parents[1] / "infra" / "iam" / "variables.tf")
    check(renderer.SECRET_NAME_MAX == limit == 60, "the renderer's limit is the shared_secret_name_max of infra/iam/variables.tf")
    environment[key] = "a" * 60
    _, iam = build_configuration(environment)
    check(iam[SECRET_NAME_SETTINGS[key]] == "a" * 60, "a name of 60 characters is carried")
    environment[key] = "a" * 61
    with pytest.raises(ConfigurationError, match=f"{key}.*1 to 60"):
        build_configuration(environment)


DEFAULT_SECRET_NAMES = {
    "DHI_TOKEN_SECRET_NAME": "dhi_token",
    "BLS_SECRET_NAME": "bls_api_key",
    "CENSUS_SECRET_NAME": "census_api_key",
    "HUD_SECRET_NAME": "hud_api_key",
    "JEV_SECRET_NAME": "jev_api_key",
}


def test_the_default_names_of_the_renderer_are_the_defaults_of_terraform() -> None:
    from scripts.infrastructure import secret_store

    declared = secret_store.terraform_variables(Path(__file__).parents[1] / "infra" / "iam" / "variables.tf")
    check(
        {key: declared[variable] for key, variable in SECRET_NAME_SETTINGS.items()} == DEFAULT_SECRET_NAMES == renderer.SECRET_NAME_DEFAULTS,
        "one table of default names in the renderer, equal to the variable defaults",
    )


@pytest.mark.parametrize(
    ("settings", "named"),
    [
        ({"DHI_TOKEN_SECRET_NAME": "bls_api_key"}, ("DHI_TOKEN_SECRET_NAME", "BLS_SECRET_NAME")),
        ({"BLS_SECRET_NAME": "dhi_token"}, ("BLS_SECRET_NAME", "DHI_TOKEN_SECRET_NAME")),
        ({"JEV_SECRET_NAME": "census_api_key"}, ("JEV_SECRET_NAME", "CENSUS_SECRET_NAME")),
        ({"HUD_SECRET_NAME": "team/x", "CENSUS_SECRET_NAME": "team/x"}, ("HUD_SECRET_NAME", "CENSUS_SECRET_NAME")),
    ],
)
def test_the_effective_names_after_defaults_must_be_five_different_secrets(
    environment: dict[str, Any], settings: dict[str, str], named: tuple[str, str]
) -> None:
    environment.update(settings)
    with pytest.raises(ConfigurationError) as error:
        build_configuration(environment)
    check(all(key in str(error.value) for key in named), f"the message names both settings: {error.value}")
    check(not any(value in str(error.value) for value in settings.values()), "the message echoes no name")


def test_names_that_differ_from_every_default_and_each_other_are_accepted(environment: dict[str, Any]) -> None:
    environment.update({"DHI_TOKEN_SECRET_NAME": "bls_api_key", "BLS_SECRET_NAME": "team/bls_key"})
    _, iam = build_configuration(environment)
    check(
        iam.get("dhi_token_secret_name") == "bls_api_key" and iam.get("bls_secret_name") == "team/bls_key",
        "a default of another setting is free once that one moves",
    )


def test_two_settings_cannot_name_one_secret(environment: dict[str, Any]) -> None:
    environment.update({"BLS_SECRET_NAME": "shared_key", "JEV_SECRET_NAME": "shared_key"})
    with pytest.raises(ConfigurationError, match="different secrets"):
        build_configuration(environment)


@pytest.mark.parametrize("value", ["Upper", "abc", "has space", "a" * 31, "owner@example.org", "dash-id", "tab\there"])
def test_the_docker_id_must_be_a_docker_id_and_is_never_echoed(environment: dict[str, Any], value: str) -> None:
    environment["DHI_USERNAME"] = value
    with pytest.raises(ConfigurationError) as error:
        build_configuration(environment)
    check("DHI_USERNAME" in str(error.value) and value not in str(error.value), "the error names the key and does not echo the value")


def test_the_docker_id_reader_returns_the_setting_or_names_the_bootstrap_step(tmp_path: Path) -> None:
    present, absent, blank = tmp_path / "present.env", tmp_path / "absent.env", tmp_path / "blank.env"
    present.write_text("PROJECT_NAME=example_project\nDHI_USERNAME=exampleowner\n", encoding="utf-8")
    absent.write_text("PROJECT_NAME=example_project\n", encoding="utf-8")
    blank.write_text("DHI_USERNAME=\n", encoding="utf-8")
    check(load_docker_id(present) == "exampleowner", "the setting is returned")
    for path in (absent, blank, tmp_path / "missing.env"):
        with pytest.raises(ConfigurationError, match="external_secrets"):
            load_docker_id(path)


def test_profile_follows_project_and_environment(environment: dict[str, Any]) -> None:
    environment["ENVIRONMENT"] = "prod"
    with pytest.raises(ConfigurationError):
        build_configuration(environment)
    environment["AWS_PROFILE"] = f"{TEST_PROJECT_NAME}_prod"
    storage, _ = build_configuration(environment)
    check(
        storage["aws_profile"] == f"{TEST_PROJECT_NAME}_prod" and storage["environment"] == "prod",
        'storage["aws_profile"] == f"{TEST_PROJECT_NAME}_prod" and storage["environment"] == "prod"',
    )


@pytest.mark.parametrize("profile", ["", " ", TEST_PROJECT_PROFILE])
def test_project_profile_cannot_administer_itself(environment: dict[str, Any], profile: str) -> None:
    with pytest.raises(ConfigurationError):
        build_configuration(environment, profile)


@pytest.mark.parametrize("user_path", ["", "example_team/"])
def test_identity_check_uses_explicit_profile_and_ignores_ambient_credentials(
    environment: dict[str, Any], caller_identity: dict[str, Any], monkeypatch: pytest.MonkeyPatch, user_path: str
) -> None:
    storage, _ = build_configuration(environment)
    caller_identity["Arn"] = f"arn:aws:iam::{environment['AWS_ACCOUNT_ID']}:user/{user_path}{environment['AWS_PROFILE']}"
    monkeypatch.setenv("AWS_PROFILE", "example_admin")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "example-not-a-real-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "example-not-a-real-secret")
    calls = []

    def run(program: str, args: list[str], **kwargs: Any) -> CompletedProcess[str]:
        calls.append(([program, *args], kwargs))
        return CompletedProcess([program, *args], 0, json.dumps(caller_identity), "")

    monkeypatch.setattr(renderer, "run_command", run)
    renderer.verify_project_identity(storage)
    command, options = calls[0]
    check(len(calls) == 1 and command[:3] == ["aws", "sts", "get-caller-identity"], 'len(calls) == 1 and command[:3] == ["aws", "sts", "get-caller-identity"]')
    check(command[command.index("--profile") + 1] == environment["AWS_PROFILE"], 'command[command.index("--profile") + 1] == environment["AWS_PROFILE"]')
    check(command[command.index("--region") + 1] == environment["AWS_REGION"], 'command[command.index("--region") + 1] == environment["AWS_REGION"]')
    check(options["timeout"] == 30, 'options["timeout"] == 30')
    check(
        not {"AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}.intersection(options["env"]),
        'not {"AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}.intersection(options["env"])',
    )


@pytest.mark.parametrize("change", ["account", "arn_account", "user", "role", "assumed_role", "root", "missing_arn"])
def test_wrong_aws_identity_is_rejected(environment: dict[str, Any], caller_identity: dict[str, Any], monkeypatch: pytest.MonkeyPatch, change: str) -> None:
    storage, _ = build_configuration(environment)
    account = environment["AWS_ACCOUNT_ID"]
    profile = environment["AWS_PROFILE"]
    other_account = "2" * 12
    replacements: dict[str, dict[str, str | None]] = {
        "account": {"Account": other_account},
        "arn_account": {"Arn": f"arn:aws:iam::{other_account}:user/{profile}"},
        "user": {"Arn": f"arn:aws:iam::{account}:user/example_different_user"},
        "role": {"Arn": f"arn:aws:iam::{account}:role/{profile}"},
        "assumed_role": {"Arn": f"arn:aws:sts::{account}:assumed-role/{profile}/example_session"},
        "root": {"Arn": f"arn:aws:iam::{account}:root"},
        "missing_arn": {"Arn": None},
    }
    caller_identity.update(replacements[change])
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, json.dumps(caller_identity), ""))
    with pytest.raises(ConfigurationError, match="same-named IAM user") as error:
        renderer.verify_project_identity(storage)
    check(account not in str(error.value) and profile not in str(error.value), "account not in str(error.value) and profile not in str(error.value)")


@pytest.mark.parametrize("response", ["not-json", "[]", "null"])
def test_malformed_identity_responses_are_rejected(environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch, response: str) -> None:
    storage, _ = build_configuration(environment)
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, response, ""))
    with pytest.raises(ConfigurationError, match="invalid response"):
        renderer.verify_project_identity(storage)


def test_failed_identity_request_does_not_echo_diagnostics(environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    storage, _ = build_configuration(environment)
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 1, "", "example private diagnostic"))
    with pytest.raises(ConfigurationError, match="No plan or apply") as error:
        renderer.verify_project_identity(storage)
    check("example private diagnostic" not in str(error.value), '"example private diagnostic" not in str(error.value)')


@pytest.mark.parametrize("failure", [FileNotFoundError("example private path"), TimeoutExpired("example private command", 30)])
def test_identity_check_handles_missing_cli_and_timeouts(environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch, failure: Exception) -> None:
    storage, _ = build_configuration(environment)

    def run(*args: Any, **kwargs: Any) -> None:
        raise failure

    monkeypatch.setattr(renderer, "run_command", run)
    with pytest.raises(ConfigurationError, match="Could not verify") as error:
        renderer.verify_project_identity(storage)
    check("example private" not in str(error.value), '"example private" not in str(error.value)')


def test_saved_plan_must_match_current_dotenv(environment: dict[str, Any]) -> None:
    storage, _ = build_configuration(environment)
    plan = {"complete": True, "errored": False, "variables": {key: {"value": value} for key, value in storage.items()}}
    verify_plan_variables(plan, storage)
    with pytest.raises(ConfigurationError):
        verify_plan_variables(plan, {**storage, "data_bucket_name": "different-bucket"})


def test_saved_plan_accepts_other_inputs_only_at_their_committed_default(environment: dict[str, Any]) -> None:
    """The IAM stack declares inputs with defaults (the owner addresses, the budget): a saved plan must keep each default."""
    storage, _ = build_configuration(environment)
    variables = {key: {"value": value} for key, value in storage.items()}
    declared = {"owner_ip_cidrs": {"default": []}, "budget_limit_usd": {"default": 150}, "no_default": {}}
    base = {"complete": True, "errored": False, "configuration": {"root_module": {"variables": declared}}}
    verify_plan_variables({**base, "variables": {**variables, "owner_ip_cidrs": {"value": []}, "budget_limit_usd": {"value": 150}}}, storage)
    for name, value in (("owner_ip_cidrs", ["192.0.2.10/32"]), ("budget_limit_usd", 1000), ("no_default", "x"), ("undeclared", 1)):
        with pytest.raises(ConfigurationError) as error:
            verify_plan_variables({**base, "variables": {**variables, name: {"value": value}}}, storage)
        check(name in str(error.value), f"the refusal must name {name}")


@pytest.mark.parametrize("complete,errored", [(False, False), (True, True)])
def test_incomplete_or_errored_plan_is_rejected(environment: dict[str, Any], complete: bool, errored: bool) -> None:
    storage, _ = build_configuration(environment)
    with pytest.raises(ConfigurationError):
        verify_plan_variables({"complete": complete, "errored": errored}, storage)


@pytest.fixture
def wrapper_environment(tmp_path: Path) -> dict[str, str]:
    return {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "AWS_EC2_METADATA_DISABLED": "true"}


@pytest.mark.parametrize("arguments", [["plan"], ["apply", "example.tfplan"], ["validate"]])
@pytest.mark.parametrize("name", ["TF_CLI_ARGS", "TF_CLI_ARGS_plan", "TF_CLI_ARGS_apply", "TF_CLI_ARGS_show", "TF_CLI_ARGS_validate", "TF_CLI_ARGS_future"])
def test_wrapper_rejects_inherited_arguments_before_configuration_checks(
    arguments: list[str], name: str, tmp_path: Path, wrapper_environment: dict[str, str]
) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    value = "-var-file=example_private.tfvars" if name == "TF_CLI_ARGS" else "-var=project_name=unexpected_project"
    wrapper_environment.update({"PYTHON_BIN": str(tmp_path / "must_not_run"), name: value})
    result = run_command("/bin/bash", [str(script), *arguments], env=wrapper_environment, timeout=60)
    check(result.returncode == 2, "result.returncode == 2")
    check(f"Unset {name};" in result.stderr, 'f"Unset {name};" in result.stderr')
    check(value not in result.stderr and "must_not_run" not in result.stderr, 'value not in result.stderr and "must_not_run" not in result.stderr')
    check(not result.stdout, "not result.stdout")


# The options of the steps around the data key where they do not belong, with the words of each refusal.
REFUSED_KEY_OPTIONS = {
    "--platform --before-data-key plan": "use --before-data-key with --jobs or no stack option",
    "--services --before-data-key plan": "use --before-data-key with --jobs or no stack option",
    "--iam --admin-profile example_admin --before-data-key plan -out=example.tfplan": "The IAM stack waits for the key",
    "--iam --admin-profile example_admin --before-data-key apply example.tfplan": "The IAM stack waits for the key",
    "review-key example.tfplan": "needs --admin-profile",
    "--data-key-cutover apply-key example.tfplan": "needs --admin-profile",
    "--admin-profile example_admin --data-key-cutover plan -out=example.tfplan": "-target=aws_kms_key.data -target=aws_kms_alias.data",
    "--admin-profile example_admin plan -out=example.tfplan": "Administrator profiles are allowed only with --iam",
    "--jobs --before-data-key apply example.tfplan": "no jobs apply takes it",
    "--before-data-key validate": "for a plan or an apply",
    "--before-data-key --data-key-cutover plan": "give only one of the two options",
    "--new-account --new-account apply": "Select --new-account once",
    **{
        f"{options} --new-account apply": "takes no other option"
        for options in ("--iam", "--jobs", "--before-data-key", "--data-key-cutover", "--mlflow-retention", "--disable-state-protection")
    },
    # The option makes its own plan: it takes no plan of the caller, and so no plan of another checkout or of another time.
    **{
        f"--new-account {action}": "makes the plan itself"
        for action in ("validate", "plan", "plan -out=example.tfplan", "apply example.tfplan", "apply -auto-approve", "apply -refresh=false")
    },
    "--admin-profile example_admin --before-data-key review-key example.tfplan": "takes no option but --data-key-cutover",
    "--admin-profile example_admin --mlflow-retention apply-key example.tfplan": "takes no option but --data-key-cutover",
}


@pytest.mark.parametrize("empty_exports", [False, True])
@pytest.mark.parametrize(
    "arguments",
    [
        ["plan", "-out=example.tfplan", "-no-color"],
        ["validate", "-no-color"],
        ["apply", "example.tfplan"],
        ["--iam", "--admin-profile", "example_admin", "plan", "-out=example.tfplan"],
        ["--iam", "--admin-profile", "example_admin", "apply", "example.tfplan"],
        ["--iam", "plan", "-out=example.tfplan"],
        ["--iam", "apply", "example.tfplan"],
        ["--iam", "validate"],
        ["--before-data-key", "plan", "-out=example.tfplan"],
        ["--before-data-key", "apply", "example.tfplan"],
        ["--jobs", "--before-data-key", "plan", "-out=example.tfplan"],
        *(line.split() for line in REFUSED_KEY_OPTIONS),
    ],
)
def test_wrapper_preserves_explicit_options_without_inherited_arguments(
    arguments: list[str], empty_exports: bool, tmp_path: Path, wrapper_environment: dict[str, str]
) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    for name in ("example_python", "terraform"):
        stub = tmp_path / name
        stub.write_text(f'#!/usr/bin/env bash\nprintf "{name}\\n"\nprintf "%s\\n" "$@"\n', encoding="utf-8")
        stub.chmod(0o700)
    wrapper_environment.update({"PYTHON_BIN": str(tmp_path / "example_python"), "PATH": f"{tmp_path}{os.pathsep}{wrapper_environment['PATH']}"})
    if empty_exports:
        wrapper_environment.update({"TF_CLI_ARGS": "", "TF_CLI_ARGS_plan": "", "TF_CLI_ARGS_show": ""})
    result = run_command("/bin/bash", [str(script), *arguments], env=wrapper_environment, timeout=60)
    refusal = REFUSED_KEY_OPTIONS.get(" ".join(arguments))
    if refusal is not None:
        check(result.returncode == 2 and refusal in result.stderr, f"refused by name: exit {result.returncode}: {result.stderr}")
        check(not result.stdout, "the refusal comes before any render and any Terraform call")
        return
    iam = arguments[0] == "--iam"
    before_key = "--before-data-key" in arguments
    check(result.returncode == 0, result.stderr)
    output = result.stdout.splitlines()
    terraform_arguments = output[output.index("terraform") + 1 :]
    iam = arguments[0] == "--iam"
    administrator = "--admin-profile" in arguments
    check(("--before-data-key" in output[: output.index("terraform")]) == before_key, "the render carries --before-data-key exactly when it is given")
    check("--before-data-key" not in terraform_arguments, "Terraform itself never sees --before-data-key")
    skipped = 3 if administrator else 1 if iam else 0
    action, *options = [argument for argument in arguments if argument not in ("--before-data-key", "--jobs")][skipped:]
    expected = [action, *([] if action == "validate" else ["-input=false"])]
    if administrator and action == "plan":
        expected.append("-var=admin_profile=example_admin")
    # The renderer takes the administrator only when the command names one: without it the iam stack runs as the project profile.
    check(("--admin-profile" in output[: output.index("terraform")]) == administrator, "the renderer is given an administrator only when the command names one")
    expected.extend(options)
    check(terraform_arguments[1:] == expected, "terraform_arguments[1:] == expected")
    check(terraform_arguments[0].startswith("-chdir="), 'terraform_arguments[0].startswith("-chdir=")')
    if action == "apply":
        check("--check-plan" in output[: output.index("terraform")], '"--check-plan" in output[: output.index("terraform")]')


@pytest.mark.parametrize(
    "answer", ["apply\n", "apply\nmore", "apply", " apply\n", "apply \n", "\tapply\n", "apply\t\n", "yes\n", "Apply\n", "apply now\n", "\n", ""]
)
def test_the_first_storage_apply_makes_its_own_plan_and_applies_it_after_the_typed_word(
    answer: str, tmp_path: Path, wrapper_environment: dict[str, str]
) -> None:
    """The calls of ``--new-account apply`` in their order: the render, the plan into a file of the wrapper, the checks of that file and, only after the typed
    word, the apply of that same file. The word counts only as a whole line without a blank beside it: an input that ends before the end of that line applies
    nothing."""
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    calls = tmp_path / "calls.txt"
    for name in ("example_python", "terraform"):
        stub = tmp_path / name
        stub.write_text(f'#!/usr/bin/env bash\nprintf "%s\\n" "{name} $*" >> "{calls}"\n', encoding="utf-8")
        stub.chmod(0o700)
    wrapper_environment.update({"PYTHON_BIN": str(tmp_path / "example_python"), "PATH": f"{tmp_path}{os.pathsep}{wrapper_environment['PATH']}"})
    result = run_command("/bin/bash", [str(script), "--new-account", "apply"], env=wrapper_environment, timeout=60, input_text=answer)
    made = calls.read_text(encoding="utf-8").splitlines()
    saved = made[1].rsplit("-out=", 1)[-1]
    infra = f"-chdir={script.parents[2] / 'infra'}"
    render = "example_python -m scripts.infrastructure.render_project_config --stack storage --new-account --verify-identity"
    expected = [
        render,
        f"terraform {infra} plan -input=false -out={saved}",
        f"{render} --check-plan {saved}",
        f"example_python -m scripts.infrastructure.data_key_cutover check-apply {saved}",
    ]
    applied = answer.startswith("apply\n")
    check(made == [*expected, *([f"terraform {infra} apply -input=false {saved}"] if applied else [])], f"the calls after {answer!r}: {made}")
    check(result.returncode == (0 if applied else 1), f"exit {result.returncode} after {answer!r}: {result.stderr}")
    check(applied or "Not applied" in result.stderr, f"the refusal says that nothing was applied: {result.stderr}")
    check(saved.startswith("/") and saved.endswith(".tfplan") and not Path(saved).parent.exists(), f"the plan file of the wrapper is gone afterwards: {saved}")


@pytest.mark.parametrize("failing", ["example_python", "terraform"])
def test_the_first_storage_apply_stops_at_the_first_refusal(failing: str, tmp_path: Path, wrapper_environment: dict[str, str]) -> None:
    """A refused render and a failed plan each end the run before the next call: nothing is asked and nothing is applied."""
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    calls = tmp_path / "calls.txt"
    for name in ("example_python", "terraform"):
        stub = tmp_path / name
        stub.write_text(f'#!/usr/bin/env bash\nprintf "%s\\n" "{name}" >> "{calls}"\nexit {2 if name == failing else 0}\n', encoding="utf-8")
        stub.chmod(0o700)
    wrapper_environment.update({"PYTHON_BIN": str(tmp_path / "example_python"), "PATH": f"{tmp_path}{os.pathsep}{wrapper_environment['PATH']}"})
    result = run_command("/bin/bash", [str(script), "--new-account", "apply"], env=wrapper_environment, timeout=60, input_text="apply\n")
    made = calls.read_text(encoding="utf-8").splitlines()
    check(made == ["example_python", "terraform"][: 1 if failing == "example_python" else 2], f"the calls when {failing} fails: {made}")
    check(result.returncode == 2 and "Type" not in result.stdout, f"exit {result.returncode}, and no question: {result.stdout}")


def test_a_first_storage_apply_that_stops_names_the_way_back(tmp_path: Path, wrapper_environment: dict[str, str]) -> None:
    """The option does not go on with an apply that stopped. The wrapper ends with the exit code of Terraform and says where the way back is written."""
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    (tmp_path / "example_python").write_text("#!/usr/bin/env bash\n", encoding="utf-8")
    (tmp_path / "terraform").write_text('#!/usr/bin/env bash\nfor word in "$@"; do [[ "$word" != apply ]] || exit 7; done\n', encoding="utf-8")
    for name in ("example_python", "terraform"):
        (tmp_path / name).chmod(0o700)
    wrapper_environment.update({"PYTHON_BIN": str(tmp_path / "example_python"), "PATH": f"{tmp_path}{os.pathsep}{wrapper_environment['PATH']}"})
    result = run_command("/bin/bash", [str(script), "--new-account", "apply"], env=wrapper_environment, timeout=60, input_text="apply\n")
    check(result.returncode == 7, f"the exit code of the apply: {result.returncode}: {result.stderr}")
    named = "does not go on with an apply that stopped" in result.stderr and "docs/terraform_state_migration.md" in result.stderr
    check(named and "way back after a first apply that stopped" in result.stderr, f"the way back is named: {result.stderr}")


@pytest.mark.parametrize(
    "arguments",
    [
        ["plan"],
        ["apply", "example.tfplan"],
        ["--iam", "--admin-profile", "example_admin", "plan"],
        ["--iam", "plan"],
        ["--iam", "apply", "example.tfplan"],
        ["validate"],
    ],
)
def test_wrapper_requests_identity_verification_for_plans_and_applies(arguments: list[str], tmp_path: Path, wrapper_environment: dict[str, str]) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    stub = tmp_path / "example_python"
    # A storage plan, apply or validate first asks the state protection and access logging modules for the approved state administrator and logging reader
    # and refuses with exit 2 when either call fails, so the stub answers those calls with none and fails only the renderer, the call that gets
    # --verify-identity.
    stub.write_text(
        '#!/usr/bin/env bash\nif [[ "$2" == scripts.infrastructure.state_protection || "$2" == scripts.infrastructure.access_logging ]]; then\n  exit 0\nfi\n'
        'printf "%s\\n" "$@"\nexit 1\n',
        encoding="utf-8",
    )
    stub.chmod(0o700)
    wrapper_environment["PYTHON_BIN"] = str(stub)
    result = run_command("/bin/bash", [str(script), *arguments], env=wrapper_environment, timeout=60)
    check(result.returncode == 1, "result.returncode == 1")
    check(
        ("--verify-identity" in result.stdout.splitlines()) == (arguments != ["validate"]),
        '("--verify-identity" in result.stdout.splitlines()) == (arguments != ["validate"])',
    )


@pytest.mark.parametrize("stack", ["", "--platform", "--services", "--jobs", "--alerts"])
@pytest.mark.parametrize("profile", ["example_admin", TEST_PROJECT_PROFILE])
def test_wrapper_refuses_an_administrator_profile_for_every_stack_but_iam(
    stack: str, profile: str, tmp_path: Path, wrapper_environment: dict[str, str]
) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "infrastructure" / "terraform.sh"
    wrapper_environment["PYTHON_BIN"] = str(tmp_path / "must_not_run")
    arguments = [*([stack] if stack else []), "--admin-profile", profile, "plan"]
    result = run_command("/bin/bash", [str(script), *arguments], env=wrapper_environment, timeout=60)
    check(result.returncode == 2, "result.returncode == 2")
    check(
        "Administrator profiles are allowed only with --iam, and with --data-key-cutover for " in result.stderr, "the refusal names the iam stack and the key"
    )
    check(not result.stdout, "not result.stdout")


def test_iam_stack_refuses_the_project_profile_named_as_its_administrator(environment: dict[str, Any]) -> None:
    """Without --admin-profile the iam stack runs as the project profile; naming the project profile as the administrator stays refused."""
    _, iam = build_configuration(environment)
    check("admin_profile" not in iam, "the project-profile iam inputs carry no administrator")
    with pytest.raises(ConfigurationError):
        build_configuration(environment, TEST_PROJECT_PROFILE)


@pytest.mark.parametrize("matches", [True, False])
def test_cli_checks_identity_before_writing_inputs(
    environment: dict[str, Any], caller_identity: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, matches: bool
) -> None:
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    committed = renderer.load_preparation
    monkeypatch.setattr(renderer, "load_preparation", lambda bucket: committed(bucket, DEFAULT_PREPARATION))
    monkeypatch.setattr(sys, "argv", ["renderer", "--verify-identity"])
    if not matches:
        caller_identity["Account"] = "2" * 12
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, json.dumps(caller_identity), ""))
    if matches:
        renderer.main()
        check((tmp_path / "infra" / "deployment.auto.tfvars.json").is_file(), '(tmp_path / "infra" / "deployment.auto.tfvars.json").is_file()')
    else:
        with pytest.raises(SystemExit):
            renderer.main()
        check(not (tmp_path / "infra").exists(), 'not (tmp_path / "infra").exists()')


@pytest.mark.parametrize("stack", ["storage", "iam"])
@pytest.mark.parametrize("change", [None, "aws_profile", "admin_profile", "example_retired_input"])
def test_cli_checks_selected_saved_plan(environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stack: str, change: str | None) -> None:
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    storage, iam = build_configuration(environment, "example_admin")
    values = {**(storage if stack == "storage" else renderer.with_project_names(iam)), **GITHUB_SUBJECT}
    # The IAM stack also carries the four committed preparation inputs.
    committed = renderer.load_preparation
    preparation = committed(storage["data_bucket_name"], DEFAULT_PREPARATION) if stack == "iam" else {}
    monkeypatch.setattr(renderer, "load_preparation", lambda bucket: committed(bucket, DEFAULT_PREPARATION))
    plan: dict[str, Any] = {"complete": True, "variables": {key: {"value": value} for key, value in {**values, **preparation}.items()}}
    if change:
        plan["variables"][change] = {"value": "example_unapproved"}
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    # The storage stack takes the administrator profile only for the plan of the key (--data-key-cutover), and refuses it otherwise.
    administrator = ["--admin-profile", "example_admin"] if stack == "iam" else []
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", stack, *administrator, "--check-plan", str(tmp_path / "reviewed.tfplan")])
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, json.dumps(plan), ""))
    if stack == "storage" and change is None:
        monkeypatch.setattr(sys, "argv", ["renderer", "--stack", stack, "--admin-profile", "example_admin", "--check-plan", str(tmp_path / "reviewed.tfplan")])
        with pytest.raises(SystemExit):
            renderer.main()
        monkeypatch.setattr(sys, "argv", ["renderer", "--stack", stack, "--check-plan", str(tmp_path / "reviewed.tfplan")])
    if change:
        with pytest.raises(SystemExit):
            renderer.main()
        check(not (tmp_path / "infra").exists(), 'not (tmp_path / "infra").exists()')
    else:
        renderer.main()


@pytest.mark.parametrize("arguments", [["--check-plan", "example.tfplan"], ["--env-file", "missing.env"]])
def test_cli_rejects_invalid_requests(environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, arguments: list[str]) -> None:
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["renderer", *arguments])
    with pytest.raises(SystemExit) as error:
        renderer.main()
    check(error.value.code == 2, "error.value.code == 2")


@pytest.mark.parametrize("option", ["--state-admin", "--access-logging"])
@pytest.mark.parametrize("value", ["", "role/", "role//", "user//x", "role/x/"])
def test_cli_refuses_an_owner_principal_with_an_empty_name(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], option: str, value: str
) -> None:
    # Every owner principal is role/NAME or user/NAME, and NAME is one or more path parts with none empty: an empty value, role/, role//, user//x and
    # role/x/ name no one, so the renderer refuses them before any input file is written.
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "storage", option, value])
    with pytest.raises(SystemExit) as error:
        renderer.main()
    check(error.value.code == 2, "error.value.code == 2")
    check("no empty name" in capsys.readouterr().err, '"no empty name" in capsys.readouterr().err')
    check(not (tmp_path / "infra").exists(), 'not (tmp_path / "infra").exists()')


@pytest.mark.parametrize("option", ["--state-admin", "--access-logging"])
@pytest.mark.parametrize("value", ["role/example_admin", "user/example.admin", "role/example_path/example_admin"])
def test_cli_renders_an_owner_principal_with_a_final_name(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, option: str, value: str
) -> None:
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "storage", option, value])
    renderer.main()
    inputs = json.loads((tmp_path / "infra" / "deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    name = "terraform_state_admin_principals" if option == "--state-admin" else "access_logging_reader_principals"
    check(inputs[name] == [value], "inputs[name] == [value]")


def test_cli_rejects_unreadable_plan_without_echoing_output(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / ".env"
    path.write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "storage", "--check-plan", str(tmp_path / "broken.tfplan")])
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 1, "", "example private diagnostic"))
    with pytest.raises(SystemExit):
        renderer.main()
    check("example private diagnostic" not in capsys.readouterr().err, '"example private diagnostic" not in capsys.readouterr().err')


def preparation_file(tmp_path: Path, **extra: Any) -> Path:
    document = json.loads(DEFAULT_PREPARATION.read_text(encoding="utf-8")) | extra
    path = tmp_path / "iam_preparation.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_optional_preparation_flags_are_absent_by_default(tmp_path: Path) -> None:
    document = renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path))
    check(
        not {"job_endpoints_enabled", "training_prepared"} & document.keys(),
        "a flag that is not set stays out of the rendered inputs, so the stack default applies",
    )


def test_optional_preparation_flags_are_read_when_set(tmp_path: Path) -> None:
    document = renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, job_endpoints_enabled=True, training_prepared=True))
    check(document["job_endpoints_enabled"] is True and document["training_prepared"] is True, "both flags are rendered as set")


@pytest.mark.parametrize("name", ["job_endpoints_enabled", "training_prepared"])
def test_optional_preparation_flag_must_be_a_boolean_and_is_not_echoed(tmp_path: Path, name: str) -> None:
    with pytest.raises(ConfigurationError) as refusal:
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, **{name: "synthetic-value"}))
    check(name in str(refusal.value) and "synthetic-value" not in str(refusal.value), "the message names the input and never echoes the value")


ALERTS_TOPIC = "arn:aws:sns:eu-west-1:111111111111:example_project_alerts_dev"


def test_alerts_topic_is_absent_by_default_and_read_when_set(tmp_path: Path) -> None:
    default = renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path))
    check("alerts_topic_arn" not in default, "an unset topic stays out of the rendered inputs, so the stack default (no publish grant) applies")
    document = renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, training_prepared=True, alerts_topic_arn=ALERTS_TOPIC))
    check(document["alerts_topic_arn"] == ALERTS_TOPIC, "the platform alerts topic is rendered as typed")


@pytest.mark.parametrize(
    "value",
    [
        "",
        5,
        None,
        "not an arn",
        "arn:aws:sns:eu-west-1:111111111111:*",
        "arn:aws:sns:eu-west-1:111111111111:example_project_alerts_dev:01234567-89ab-cdef-0123-456789abcdef",
        "arn:aws:sqs:eu-west-1:111111111111:example_project_alerts_dev",
        "arn:aws:sns:eu-west-1:11111111111:example_project_alerts_dev",
    ],
)
def test_alerts_topic_must_be_one_topic_arn_and_is_not_echoed(tmp_path: Path, value: Any) -> None:
    with pytest.raises(ConfigurationError) as refusal:
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, alerts_topic_arn=value))
    message = str(refusal.value)
    echoed = isinstance(value, str) and bool(value) and value in message
    check("Set alerts_topic_arn to" in message and not echoed, "the message names the input and never echoes the value")


def test_unknown_preparation_input_is_still_refused(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, example_extra_input=True))


def render_committed_inputs(environment: dict[str, Any]) -> dict[str, object]:
    """The IAM preparation inputs a fresh render writes from the committed file and the .env values, as the CLI writes them."""
    _, iam = build_configuration(environment)
    return renderer.derive_environment_inputs(renderer.load_preparation(environment["S3_BUCKET"]), iam, data_key=lambda _iam: storage_key(environment))


def sanitize(document: dict[str, object], environment: dict[str, Any]) -> dict[str, object]:
    """Replace the .env values with the placeholders of the live fixture."""
    text = json.dumps(document, sort_keys=True)
    for placeholder, name in (("<bucket>", "S3_BUCKET"), ("<account>", "AWS_ACCOUNT_ID"), ("<region>", "AWS_REGION")):
        text = text.replace(environment[name], placeholder)
    text = text.replace(f"{environment['PROJECT_NAME']}_alerts_{environment['ENVIRONMENT']}", "<project>_alerts_<environment>")
    text = text.replace(f'"{environment["PROJECT_NAME"]}_{environment["ENVIRONMENT"]}"', '"<project>_<environment>"')
    text = re.sub(r":key/[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", ":key/<key>", text)
    return json.loads(text)


def live_inputs() -> dict[str, Any]:
    """The sanitized live inputs with what the committed file changes ahead of them: the services on the key, which the owner changes one at a time, the
    qualification collection and the raw read switch, which the owner's next IAM apply turns on."""
    committed = json.loads(renderer.PREPARATION_PATH.read_text(encoding="utf-8"))
    ahead = {"bronze_qualification_collection": committed["bronze_qualification_collection"], "source_raw_root_enabled": True}
    return {**json.loads(LIVE_INPUTS.read_text(encoding="utf-8")), "data_key_services": sorted(committed["data_key_services"]), **ahead}


def test_committed_iam_inputs_render_every_live_key(environment: dict[str, Any]) -> None:
    live = live_inputs()
    rendered = sanitize(render_committed_inputs(environment), environment)
    check(sorted(rendered) == sorted(live), "a fresh render from the committed file writes exactly the live key set")
    check(rendered == live, "a fresh render from the committed file writes the live values, with the .env values as placeholders")


def test_live_inputs_fixture_holds_no_account_number_or_bucket() -> None:
    text = LIVE_INPUTS.read_text(encoding="utf-8")
    check(not re.search(r"[0-9]{12}", text) and "imungai" not in text, "the live fixture holds no account number and no bucket name")


def derived_inputs(tmp_path: Path, environment: dict[str, Any], **extra: Any) -> dict[str, object]:
    _, iam = build_configuration(environment)
    return renderer.derive_environment_inputs(renderer.load_preparation(environment["S3_BUCKET"], preparation_file(tmp_path, **extra)), iam)


def test_the_publisher_secret_arns_follow_the_configured_secret_names(tmp_path: Path, environment: dict[str, Any]) -> None:
    environment.update({"BLS_SECRET_NAME": "team/bls_key", "HUD_SECRET_NAME": "team.hud+key"})
    inputs = derived_inputs(tmp_path, environment, publisher_secret_arns_enabled=True)
    account, region = environment["AWS_ACCOUNT_ID"], environment["AWS_REGION"]
    check(
        inputs["publisher_secret_arns"]
        == {
            "bls_api_key": f"arn:aws:secretsmanager:{region}:{account}:secret:team/bls_key-??????",
            "census_api_key": f"arn:aws:secretsmanager:{region}:{account}:secret:census_api_key-??????",
            "hud_api_key": f"arn:aws:secretsmanager:{region}:{account}:secret:team.hud+key-??????",
        },
        "each logical key maps to the ARN of the secret that .env names, and an unset name keeps its default",
    )


def test_derived_inputs_are_built_from_env_and_their_flags_are_not_stack_inputs(tmp_path: Path, environment: dict[str, Any]) -> None:
    inputs = derived_inputs(
        tmp_path, environment, alerts_topic_enabled=True, athena_owner_is_project_user=True, publisher_secret_arns_enabled=True, training_prepared=True
    )
    account, region = environment["AWS_ACCOUNT_ID"], environment["AWS_REGION"]
    check(
        inputs["alerts_topic_arn"] == f"arn:aws:sns:{region}:{account}:{TEST_PROJECT_NAME}_alerts_{TEST_ENVIRONMENT}", "the topic is the platform alerts topic"
    )
    check(inputs["athena_owner_user"] == f"{TEST_PROJECT_NAME}_{TEST_ENVIRONMENT}", "the owner is the project policy user")
    check(
        inputs["publisher_secret_arns"]
        == {name: f"arn:aws:secretsmanager:{region}:{account}:secret:{name}-??????" for name in ("bls_api_key", "census_api_key", "hud_api_key")},
        "each secret ARN holds the .env account and region and the six-character wildcard, never a suffix",
    )
    check(inputs["training_prepared"] is True, "an input that holds no .env value passes through")
    check(not {"alerts_topic_enabled", "athena_owner_is_project_user", "publisher_secret_arns_enabled"} & inputs.keys(), "no derived flag reaches the stack")


def test_derived_inputs_stay_out_when_their_flags_are_off(tmp_path: Path, environment: dict[str, Any]) -> None:
    inputs = derived_inputs(tmp_path, environment, alerts_topic_enabled=False, athena_owner_is_project_user=False)
    check(not {"alerts_topic_arn", "athena_owner_user", "publisher_secret_arns"} & inputs.keys(), "off flags build no input")


@pytest.mark.parametrize("name", ["alerts_topic_enabled", "athena_owner_is_project_user", "publisher_secret_arns_enabled"])
def test_derived_flag_must_be_a_boolean_and_is_not_echoed(tmp_path: Path, name: str) -> None:
    with pytest.raises(ConfigurationError) as refusal:
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, **{name: "synthetic-value"}))
    check(f"Set {name} to true or false" in str(refusal.value) and "synthetic-value" not in str(refusal.value), "the message names the input, not the value")


PUBLISHER_NAMES = ("bls_api_key", "census_api_key", "hud_api_key")


def secret_arns(suffix: str = "??????", account: str = "1" * 12, **replace: str) -> dict[str, str]:
    arns = {name: f"arn:aws:secretsmanager:eu-west-1:{account}:secret:{name}-{suffix}" for name in PUBLISHER_NAMES}
    return {**arns, **replace}


def test_a_literal_publisher_secret_arn_may_only_be_the_six_character_wildcard_form(tmp_path: Path) -> None:
    document = renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, publisher_secret_arns=secret_arns()))
    check(document["publisher_secret_arns"] == secret_arns(), "the exact wildcard form of the three names is kept as written")


@pytest.mark.parametrize(
    "arns",
    [
        secret_arns("*"),
        secret_arns("AbCdEf"),
        secret_arns("?????"),
        secret_arns("???????"),
        secret_arns("*??????"),
        secret_arns(account="1" * 11),
        secret_arns(account="*"),
        secret_arns(census_api_key="arn:aws:secretsmanager:eu-west-1:" + "1" * 12 + ":secret:*-??????"),
        secret_arns(census_api_key="arn:aws:secretsmanager:eu-west-1:" + "1" * 12 + ":secret:other_secret-??????"),
        {name: arn for name, arn in secret_arns().items() if name != "hud_api_key"},
    ],
)
def test_a_literal_publisher_secret_arn_outside_the_wildcard_form_is_refused(tmp_path: Path, arns: dict[str, str]) -> None:
    with pytest.raises(ConfigurationError) as refusal:
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, publisher_secret_arns=arns))
    check("Set publisher_secret_arns to empty or" in str(refusal.value) and "1" * 11 not in str(refusal.value), "the message names the input, not a value")


@pytest.mark.parametrize(
    "extra",
    [
        {"alerts_topic_enabled": True, "alerts_topic_arn": ALERTS_TOPIC},
        {"athena_owner_is_project_user": True, "athena_owner_user": "example_owner"},
        {"publisher_secret_arns_enabled": True, "publisher_secret_arns": secret_arns()},
    ],
)
def test_a_derived_input_and_its_literal_are_refused_together(tmp_path: Path, extra: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError, match="not both"):
        renderer.load_preparation("example-project-ci-bucket", preparation_file(tmp_path, **extra))


def iam_pattern_matches(pattern: str, arn: str) -> bool:
    """The IAM Resource match rule: a question mark is one character, an asterisk is any run and every other character is literal."""
    return re.fullmatch("".join(".*" if char == "*" else "." if char == "?" else re.escape(char) for char in pattern), arn) is not None


def test_a_recreated_secret_with_a_new_suffix_still_matches_and_another_name_does_not(tmp_path: Path, environment: dict[str, Any]) -> None:
    value = derived_inputs(tmp_path, environment, publisher_secret_arns_enabled=True)["publisher_secret_arns"]
    rendered: dict[str, str] = value if isinstance(value, dict) else {}
    check(set(rendered) == set(PUBLISHER_NAMES), "the render names the three secrets")
    account, region = environment["AWS_ACCOUNT_ID"], environment["AWS_REGION"]
    for name, pattern in rendered.items():
        for suffix in ("Xy9Q1z", "a1B2c3", "000000"):
            check(
                iam_pattern_matches(pattern, f"arn:aws:secretsmanager:{region}:{account}:secret:{name}-{suffix}"),
                f"{name} matches a recreated secret with suffix {suffix}",
            )
        others = [other for other in PUBLISHER_NAMES if other != name]
        wrong = [
            *(f"arn:aws:secretsmanager:{region}:{account}:secret:{other}-Xy9Q1z" for other in others),
            f"arn:aws:secretsmanager:{region}:{account}:secret:{name}_extra-Xy9Q1z",
            f"arn:aws:secretsmanager:{region}:{account}:secret:{name}-Xy9Q1",
            f"arn:aws:secretsmanager:{region}:{account}:secret:{name}-Xy9Q1zz",
            f"arn:aws:secretsmanager:{region}:{'2' * 12}:secret:{name}-Xy9Q1z",
            f"arn:aws:secretsmanager:us-east-1:{account}:secret:{name}-Xy9Q1z",
        ]
        check(not any(iam_pattern_matches(pattern, arn) for arn in wrong), f"{name} matches no other name, length, account or region")


def render_iam_cli(environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *extra: str) -> Path:
    """Run the render command line for the IAM stack in a synthetic workspace and return the preparation file it writes."""
    (tmp_path / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        renderer, "storage_data_key_arn", lambda _iam, directory: storage_key(environment) if directory == tmp_path / "infra" else "wrong stack"
    )
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "iam", "--admin-profile", "example_admin", *extra])
    renderer.main()
    return tmp_path / "infra" / "iam" / "preparation.auto.tfvars.json"


@pytest.mark.parametrize(("value", "expected"), [("true", True), ("false", None), ("", None), (None, None)])
def test_the_new_bucket_setting_of_env_widens_the_raw_read_grant_of_bronze(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str | None, expected: bool | None
) -> None:
    if value is not None:
        environment["BRONZE_RAW_WITHOUT_HISTORY"] = value
    written = json.loads(render_iam_cli(environment, tmp_path, monkeypatch).read_text(encoding="utf-8"))
    check(written.get("raw_without_history_enabled") is expected, "only true turns the grant on, and every other value leaves the committed default")


@pytest.mark.parametrize("value", ["yes", "True", "1", " true"])
def test_a_new_bucket_setting_other_than_true_or_false_is_refused(environment: dict[str, Any], value: str) -> None:
    environment["BRONZE_RAW_WITHOUT_HISTORY"] = value
    with pytest.raises(ConfigurationError, match="BRONZE_RAW_WITHOUT_HISTORY"):
        build_configuration(environment)


@pytest.mark.parametrize(("value", "names"), [(None, "new"), ("", "new"), ("false", "new"), ("true", None)])
def test_the_iam_stack_takes_the_glue_names_of_the_project_unless_env_keeps_the_short_ones(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str | None, names: str | None
) -> None:
    if value is not None:
        environment["GLUE_SHORT_NAMES"] = value
    written = json.loads(render_iam_cli(environment, tmp_path, monkeypatch).with_name("deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    wanted = None if names is None else f"{TEST_PROJECT_NAME}_%s_{TEST_ENVIRONMENT}"
    check(written.get("glue_name_format") == wanted, "only true keeps the short names, and the inputs then hold what they held before")


@pytest.mark.parametrize("value", ["yes", "True", "1", " true"])
def test_a_glue_names_setting_other_than_true_or_false_is_refused(environment: dict[str, Any], value: str) -> None:
    environment["GLUE_SHORT_NAMES"] = value
    with pytest.raises(ConfigurationError, match="GLUE_SHORT_NAMES"):
        build_configuration(environment)


def test_cli_writes_the_derived_iam_inputs_and_none_of_the_preparation_only_settings(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    written = json.loads(render_iam_cli(environment, tmp_path, monkeypatch).read_text(encoding="utf-8"))
    account, region = environment["AWS_ACCOUNT_ID"], environment["AWS_REGION"]
    check(
        written.get("alerts_topic_arn") == f"arn:aws:sns:{region}:{account}:{TEST_PROJECT_NAME}_alerts_{TEST_ENVIRONMENT}",
        "the written file holds the alerts topic",
    )
    check(written.get("athena_owner_user") == f"{TEST_PROJECT_NAME}_{TEST_ENVIRONMENT}", "the written file holds the project policy user")
    check(
        written.get("publisher_secret_arns") == {name: f"arn:aws:secretsmanager:{region}:{account}:secret:{name}-??????" for name in PUBLISHER_NAMES},
        "the written file holds the three wildcard secret ARNs",
    )
    settings = {"alerts_topic_enabled", "athena_owner_is_project_user", "publisher_secret_arns_enabled"}
    check(not settings & written.keys(), "no preparation-only setting is forwarded to Terraform")
    check(sanitize(written, environment) == live_inputs(), "the written file equals the sanitized live inputs")


def test_cli_writes_the_names_of_another_project_into_the_iam_inputs(environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rendered = json.loads(render_iam_cli(environment, tmp_path, monkeypatch).with_name("deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    check(rendered["pseudonym_key_prefix"] == "/example_project/pseudonym_key_", "a parameter name follows the project")
    check(rendered["openmetadata_bot_token_names"]["lineage"] == "/example_project/openmetadata_bot_lineage", "a name inside a map follows the project")
    check(rendered["lakehouse_reader_role_name"] == "example_project_lakehouse_reader", "the reader role follows the project")
    check(rendered["lakehouse_writer_role_name"] == "example_project_lakehouse_writer", "the writer role follows the project")
    check("healthcare" not in json.dumps(rendered), "no input keeps the committed project")


def test_cli_adds_no_name_to_the_iam_inputs_of_the_committed_project(environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    environment |= {"PROJECT_NAME": "healthcare_hai_prediction", "AWS_PROFILE": "healthcare_hai_prediction_dev"}
    rendered = json.loads(render_iam_cli(environment, tmp_path, monkeypatch).with_name("deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    check(rendered == {**build_configuration(environment)[1], **GITHUB_SUBJECT}, "the present project renders its settings and nothing more")


@pytest.mark.parametrize("change", [None, "alerts_topic_arn"])
def test_cli_saved_plan_check_uses_the_derived_iam_inputs(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str | None
) -> None:
    render_iam_cli(environment, tmp_path, monkeypatch)
    _, iam = build_configuration(environment, "example_admin")
    # The saved plan holds the inputs the reviewed render must write, built here without the command line.
    reviewed = renderer.derive_environment_inputs(renderer.load_preparation(environment["S3_BUCKET"]), iam, data_key=lambda _iam: storage_key(environment))
    variables = {key: {"value": value} for key, value in {**renderer.with_project_names(iam), **GITHUB_SUBJECT, **reviewed}.items()}
    if change:
        variables[change] = {"value": "arn:aws:sns:eu-west-1:" + "2" * 12 + ":example_project_alerts_dev"}
    plan = {"complete": True, "variables": variables}
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "iam", "--admin-profile", "example_admin", "--check-plan", str(tmp_path / "reviewed.tfplan")])
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, json.dumps(plan), ""))
    if change:
        with pytest.raises(SystemExit):
            renderer.main()
    else:
        renderer.main()


@pytest.mark.parametrize("actions", [["no-op"], ["read"], ["create"], ["update"], ["delete"], ["delete", "create"]])
@pytest.mark.parametrize("administrator", [False, True])
def test_the_github_oidc_provider_is_changed_only_by_the_administrator(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, actions: list[str], administrator: bool
) -> None:
    """The project profile may refresh the GitHub OIDC provider, never create, change or remove it: that stays an owner apply with --admin-profile."""
    render_iam_cli(environment, tmp_path, monkeypatch)
    _, iam = build_configuration(environment, "example_admin" if administrator else None)
    reviewed = renderer.derive_environment_inputs(renderer.load_preparation(environment["S3_BUCKET"]), iam, data_key=lambda _iam: storage_key(environment))
    variables = {key: {"value": value} for key, value in {**renderer.with_project_names(iam), **GITHUB_SUBJECT, **reviewed}.items()}
    changes = [
        {"address": "aws_iam_openid_connect_provider.github[0]", "type": "aws_iam_openid_connect_provider", "change": {"actions": actions}},
        {"address": "aws_iam_role.job[0]", "type": "aws_iam_role", "change": {"actions": ["update"]}},
    ]
    plan = {"complete": True, "variables": variables, "resource_changes": changes}
    argv = ["renderer", "--stack", "iam", *(["--admin-profile", "example_admin"] if administrator else []), "--check-plan", str(tmp_path / "reviewed.tfplan")]
    monkeypatch.setattr(sys, "argv", argv)
    # The account has no provider yet, so the administrator may make one.
    answers = {
        "terraform": (0, json.dumps(plan), ""),
        "aws": (254, "", "An error occurred (NoSuchEntity) when calling the GetOpenIDConnectProvider operation: example"),
    }
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], *answers[program]))
    refused = not administrator and actions not in (["no-op"], ["read"])
    if refused:
        with pytest.raises(SystemExit):
            renderer.main()
    else:
        renderer.main()


# Every Session Manager forward document of the IAM stack. A plan shows a create for a service that is enabled and a delete for a service that is disabled.
FORWARD_DOCUMENTS = (
    'aws_ssm_document.web_ui_forward["airflow"]',
    'aws_ssm_document.web_ui_forward["mlflow"]',
    'aws_ssm_document.web_ui_forward["streamlit"]',
    'aws_ssm_document.web_ui_forward["grafana"]',
    'aws_ssm_document.web_ui_forward["prometheus"]',
    'aws_ssm_document.web_ui_forward["evidently_ui"]',
    "aws_ssm_document.catalog_forward[0]",
    "aws_ssm_document.openmetadata_ui_forward[0]",
)
DOCUMENT_ACTIONS = (["no-op"], ["read"], ["create"], ["update"], ["delete"], ["delete", "create"], ["create", "delete"])


@pytest.mark.parametrize("actions", DOCUMENT_ACTIONS, ids="_".join)
@pytest.mark.parametrize("address", FORWARD_DOCUMENTS)
@pytest.mark.parametrize("administrator", [False, True], ids=["project_profile", "administrator"])
def test_a_forward_document_is_changed_only_by_the_administrator(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, address: str, actions: list[str], administrator: bool
) -> None:
    """The project profile starts sessions with the forward documents, so it may refresh them and never create, change, replace or delete one."""
    render_iam_cli(environment, tmp_path, monkeypatch)
    _, iam = build_configuration(environment, "example_admin" if administrator else None)
    reviewed = renderer.derive_environment_inputs(renderer.load_preparation(environment["S3_BUCKET"]), iam, data_key=lambda _iam: storage_key(environment))
    variables = {key: {"value": value} for key, value in {**renderer.with_project_names(iam), **GITHUB_SUBJECT, **reviewed}.items()}
    plan = {"complete": True, "variables": variables, "resource_changes": [{"address": address, "type": "aws_ssm_document", "change": {"actions": actions}}]}
    argv = ["renderer", "--stack", "iam", *(["--admin-profile", "example_admin"] if administrator else []), "--check-plan", str(tmp_path / "reviewed.tfplan")]
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **kwargs: CompletedProcess([program, *args], 0, json.dumps(plan), ""))
    if administrator or actions in (["no-op"], ["read"]):
        renderer.main()
    else:
        with pytest.raises(SystemExit):
            renderer.main()


@pytest.mark.parametrize(
    ("administrator", "actions", "applied"),
    [(False, ["create"], False), (False, ["delete"], False), (False, ["update"], False), (False, ["no-op"], True), (True, ["create"], True)],
    ids=["project_profile_create", "project_profile_delete", "project_profile_update", "project_profile_no_change", "administrator_create"],
)
def test_wrapper_applies_a_forward_document_change_only_as_the_administrator(
    environment: dict[str, Any], tmp_path: Path, administrator: bool, actions: list[str], applied: bool
) -> None:
    """The real wrapper and renderer, in a copy of the scripts, with inert terraform and aws programs: a refused plan never reaches terraform apply."""
    repository = Path(__file__).resolve().parents[1]
    root = tmp_path / "workspace"
    for folder in ("scripts", "orchestration", "config"):
        shutil.copytree(repository / folder, root / folder, ignore=shutil.ignore_patterns("__pycache__"))
    # The renderer moves the parameter names that the IAM variables default to.
    (root / "infra" / "iam").mkdir(parents=True)
    for source in (repository / "infra" / "iam").glob("*.tf"):
        shutil.copy(source, root / "infra" / "iam" / source.name)
    # The copy selects no service on the key: the renderer runs as its own program here and would read the cutover record from the bucket.
    preparation = root / "config" / "aws" / "iam_preparation.json"
    preparation.write_text(json.dumps({**json.loads(preparation.read_text(encoding="utf-8")), "data_key_services": []}), encoding="utf-8")
    (root / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    for arguments in (["init", "--quiet"], ["remote", "add", "origin", ORIGIN]):
        check(run_command("git", ["-C", str(root), *arguments], timeout=60).returncode == 0, f"git {arguments[0]} prepares the checkout")
    _, iam = build_configuration(environment, "example_admin" if administrator else None)
    loaded = renderer.load_preparation(environment["S3_BUCKET"], preparation)
    reviewed = renderer.derive_environment_inputs(loaded, iam, data_key=lambda _iam: storage_key(environment))
    plan = {
        "complete": True,
        "variables": {key: {"value": value} for key, value in {**renderer.with_project_names(iam), **GITHUB_SUBJECT, **reviewed}.items()},
        "resource_changes": [{"address": FORWARD_DOCUMENTS[0], "type": "aws_ssm_document", "change": {"actions": actions}}],
    }
    (tmp_path / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
    called = tmp_path / "applied"
    tools = tmp_path / "tools"
    tools.mkdir()
    identity = json.dumps({"Account": environment["AWS_ACCOUNT_ID"], "Arn": f"arn:aws:iam::{environment['AWS_ACCOUNT_ID']}:user/{TEST_PROJECT_PROFILE}"})
    programs = {
        "terraform": f"""#!/bin/bash
case "$2" in
  show) cat "{tmp_path / "plan.json"}" ;;
  output) printf '%s' '"{storage_key(environment)}"' ;;
  apply) : > "{called}" ;;
  *) exit 9 ;;
esac
""",
        "aws": f"#!/bin/bash\nprintf '%s' '{identity}'\n",
    }
    for name, body in programs.items():
        (tools / name).write_text(body, encoding="utf-8")
        (tools / name).chmod(0o700)
    write_gh(tools)
    profile = ["--admin-profile", "example_admin"] if administrator else []
    result = run_command(
        "/bin/bash",
        [str(root / "scripts" / "infrastructure" / "terraform.sh"), "--iam", *profile, "apply", "reviewed.tfplan"],
        env={"PATH": f"{tools}{os.pathsep}/usr/bin:/bin", "HOME": str(tmp_path), "PYTHON_BIN": sys.executable},
        timeout=120,
    )
    check(called.exists() == applied, f"terraform apply ran: {called.exists()}, expected {applied}: {result.stderr[-600:]}")
    if applied:
        check(result.returncode == 0, result.stderr[-600:])
    else:
        check(result.returncode == 2, "a refused plan ends with exit code 2")
        check("--admin-profile" in result.stderr and "forward document" in result.stderr, f"the refusal names the owner route: {result.stderr[-600:]}")


def storage_key(environment: dict[str, Any], key_id: str = "00000000-0000-0000-0000-000000000000") -> str:
    return f"arn:aws:kms:{environment['AWS_REGION']}:{environment['AWS_ACCOUNT_ID']}:key/{key_id}"


def test_the_data_key_flag_renders_the_storage_stack_key_and_is_no_stack_input(tmp_path: Path, environment: dict[str, Any]) -> None:
    _, iam = build_configuration(environment)
    preparation = renderer.load_preparation(environment["S3_BUCKET"], preparation_file(tmp_path, data_key_enabled=True))
    inputs = renderer.derive_environment_inputs(preparation, iam, data_key=lambda _iam: storage_key(environment))
    check(
        inputs.get("data_bucket_kms_key_arn") == storage_key(environment),
        f"the IAM inputs carry the storage stack's key: {inputs.get('data_bucket_kms_key_arn')}",
    )
    check("data_key_enabled" not in inputs, "the flag is no stack input")
    off = renderer.derive_environment_inputs(
        renderer.load_preparation(environment["S3_BUCKET"], preparation_file(tmp_path, data_key_enabled=False)), iam, data_key=lambda _iam: "unused"
    )
    check("data_bucket_kms_key_arn" not in off, "with the flag off the IAM stack keeps its default (no key grants)")
    with pytest.raises(ConfigurationError, match="data_key_arn"):
        renderer.derive_environment_inputs(preparation, iam)


def test_the_storage_key_is_read_from_the_storage_output(environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    _, iam = build_configuration(environment)
    calls: list[tuple[str, list[str]]] = []

    def run(program: str, args: list[str], **_kwargs: Any) -> CompletedProcess:
        calls.append((program, args))
        return CompletedProcess([program, *args], 0, json.dumps(storage_key(environment)), "")

    monkeypatch.setattr(renderer, "run_command", run)
    check(renderer.storage_data_key_arn(iam, Path("storage_stack")) == storage_key(environment), "the key is the storage stack output")
    check(calls == [("terraform", ["-chdir=storage_stack", "output", "-json", "data_key_arn"])], f"one read of the storage output: {calls}")


@pytest.mark.parametrize(
    ("code", "stdout", "account"),
    [
        (1, "", None),
        (0, "not json", None),
        (0, "null", None),
        (0, json.dumps(["arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"]), None),
        (0, json.dumps("arn:aws:kms:us-east-1:111111111111:key/00000000-0000-0000-0000-000000000000"), None),
        (0, json.dumps("arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000"), "2" * 12),
        (0, json.dumps("arn:aws:kms:eu-west-1:111111111111:alias/example_project_data_dev"), None),
        (0, json.dumps("arn:aws:kms:eu-west-1:111111111111:key/00000000-0000-0000-0000-000000000000 "), None),
    ],
)
def test_an_unusable_storage_key_is_refused_without_echo(
    environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch, code: int, stdout: str, account: str | None
) -> None:
    if account is not None:
        environment["AWS_ACCOUNT_ID"] = account
    _, iam = build_configuration(environment)
    if stdout == json.dumps(storage_key(environment)):
        pytest.fail("a refusal case equals the valid key")
    monkeypatch.setattr(
        renderer, "run_command", lambda program, args, **_kwargs: CompletedProcess([program, *args], code, stdout, "example private diagnostic")
    )
    with pytest.raises(ConfigurationError) as refusal:
        renderer.storage_data_key_arn(iam, Path("storage_stack"))
    check(
        "data_key_arn" in str(refusal.value) and "example private diagnostic" not in str(refusal.value), f"the refusal names the output only: {refusal.value}"
    )


def test_the_cutover_option_requires_no_key_on_writes_for_the_first_storage_apply(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    (tmp_path / "infra").mkdir()
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "storage", "--data-key-cutover"])
    renderer.main()
    written = json.loads((tmp_path / "infra" / "deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    check(written.get("data_key_writes_required") is False, f"the cutover render turns the write requirement off: {written.get('data_key_writes_required')}")
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "storage"])
    renderer.main()
    written = json.loads((tmp_path / "infra" / "deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    check("data_key_writes_required" not in written, "every other render keeps the stack default (every write names the key)")
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "iam", "--admin-profile", "example_admin", "--data-key-cutover"])
    with pytest.raises(SystemExit):
        renderer.main()


def storage_state(environment: dict[str, Any], resources: tuple[tuple[str, str | None], ...] = (), **extra: object) -> str:
    """The JSON of ``terraform state pull`` for an applied storage stack: its bucket output, any ``extra`` outputs and the bucket resource, plus each
    ``(address, status)`` in ``resources`` (``status`` ``"tainted"`` for a create that failed after the object existed, as Terraform writes it)."""
    outputs = {"bucket_name": environment["S3_BUCKET"], **extra}
    listed = (("aws_s3_bucket.data", None), *resources)
    return json.dumps(
        {
            "version": 4,
            "serial": 7,
            "lineage": "00000000-0000-0000-0000-000000000000",
            "outputs": {name: {"type": "string", "value": value} for name, value in outputs.items()},
            "resources": [
                {
                    "mode": "managed",
                    "type": address.split(".")[0],
                    "name": address.split(".")[1],
                    "provider": 'provider["registry.terraform.io/hashicorp/aws"]',
                    "instances": [{"schema_version": 0, "attributes": {}} | ({"status": status} if status else {})],
                }
                for address, status in listed
            ],
        }
    )


def test_the_before_key_render_names_no_key_while_the_applied_storage_stack_has_none(tmp_path: Path, environment: dict[str, Any]) -> None:
    _, iam = build_configuration(environment)
    preparation = renderer.load_preparation(environment["S3_BUCKET"], preparation_file(tmp_path, data_key_enabled=True))
    inputs = renderer.derive_environment_inputs(
        preparation, iam, data_key=lambda settings: renderer.project_data_key_absent(storage_state(environment), settings)
    )
    check("data_bucket_kms_key_arn" in inputs and inputs["data_bucket_kms_key_arn"] is None, f"the before-key render names no key: {inputs}")
    check("data_key_enabled" not in inputs, "the flag is no stack input")


@pytest.mark.parametrize(
    ("output", "reason"),
    [
        (None, "unreadable"),
        ("not json", "unreadable"),
        ("{}", "no applied storage state"),
        ("[]", "unreadable"),
        (json.dumps({"outputs": {"bucket_name": {"value": "another-example-bucket"}}, "resources": []}), "another bucket"),
        (json.dumps({"outputs": {"bucket_name": {"value": "example-data-bucket"}}}), "no resource list"),
        ("key", "the key exists"),
        ("alias", "the key exists"),
        ("tainted key", "the key exists"),
        ("key resource", "the key exists"),
        ("alias resource", "the key exists"),
    ],
)
def test_the_before_key_render_refuses_unless_the_applied_storage_stack_shows_no_key(
    tmp_path: Path, environment: dict[str, Any], output: str | None, reason: str
) -> None:
    _, iam = build_configuration(environment)
    states = {
        "key": lambda: storage_state(environment, data_key_arn=storage_key(environment)),
        "alias": lambda: storage_state(environment, data_key_alias="alias/example_project_data_dev"),
        "tainted key": lambda: storage_state(environment, (("aws_kms_key.data", "tainted"),)),
        "key resource": lambda: storage_state(environment, (("aws_kms_key.data", None),)),
        "alias resource": lambda: storage_state(environment, (("aws_kms_alias.data", None),)),
    }
    if output in states:
        output = states[output]()
    with pytest.raises(ConfigurationError) as refusal:
        renderer.project_data_key_absent(output, iam)
    text = str(refusal.value)
    check(
        environment["S3_BUCKET"] not in text and "another-example-bucket" not in text and "00000000" not in text, f"the refusal echoes no output value: {text}"
    )
    if reason == "the key exists":
        check("--before-data-key" in text and "exists" in text, f"{reason}: the refusal says to render with the key: {text}")
    else:
        check("bucket_name" in text, f"{reason}: the refusal names the storage output it needs: {text}")


def test_the_before_key_render_reads_the_storage_state_once(environment: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    _, iam = build_configuration(environment)
    calls: list[tuple[str, list[str]]] = []

    def run(program: str, args: list[str], **_kwargs: Any) -> CompletedProcess:
        calls.append((program, args))
        return CompletedProcess([program, *args], 0, storage_state(environment), "")

    monkeypatch.setattr(renderer, "run_command", run)
    renderer.storage_before_data_key(iam, Path("storage_stack"))
    check(calls == [("terraform", ["-chdir=storage_stack", "state", "pull"])], f"one read of the storage state: {calls}")
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **_kwargs: CompletedProcess([program, *args], 1, "", "example private diagnostic"))
    with pytest.raises(ConfigurationError) as refusal:
        renderer.storage_before_data_key(iam, Path("storage_stack"))
    check("example private diagnostic" not in str(refusal.value), f"the refusal echoes nothing Terraform printed: {refusal.value}")


def test_the_before_key_guard_names_every_key_resource_of_the_storage_stack() -> None:
    text = (Path(__file__).resolve().parents[1] / "infra" / "kms.tf").read_text(encoding="utf-8")
    declared = {f"{kind}.{name}" for kind, name in re.findall(r'^resource "(aws_kms_\w+)" "(\w+)"', text, re.MULTILINE)}
    check(
        declared and declared == set(renderer.DATA_KEY_RESOURCES),
        f"the guard reads the key resources infra/kms.tf declares: {declared} {renderer.DATA_KEY_RESOURCES}",
    )


def test_the_first_storage_apply_names_every_resource_of_the_main_file() -> None:
    text = (Path(__file__).resolve().parents[1] / "infra" / "main.tf").read_text(encoding="utf-8")
    declared = {f"{kind}.{name}" for kind, name in re.findall(r'^resource "(\w+)" "(\w+)"', text, re.MULTILINE)}
    check(
        len(declared) == 7 and declared == renderer.FIRST_STORAGE_RESOURCES,
        f"the first apply of a new account creates what infra/main.tf declares: {declared ^ renderer.FIRST_STORAGE_RESOURCES}",
    )


@pytest.mark.parametrize("stack", ["iam", "both", "dvc"])
def test_cli_the_first_storage_apply_belongs_to_the_storage_stack(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], stack: str
) -> None:
    """The wrapper refuses the option for another stack. A direct call of the renderer is refused too, before any read and any write."""
    (tmp_path / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(renderer, "run_command", lambda program, *_args, **_kwargs: pytest.fail(f"a refused render starts {program}"))
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", stack, "--new-account"])
    with pytest.raises(SystemExit):
        renderer.main()
    check("--new-account needs --stack storage" in capsys.readouterr().err, "the refusal names the option")
    check([path.name for path in tmp_path.iterdir()] == [".env"], "a refused render writes nothing")


def test_cli_iam_render_always_reads_the_key_and_refuses_the_before_key_option(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The IAM stack is rendered once, with the key that the administrator created: no render of it runs before the key."""
    (tmp_path / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    (tmp_path / "infra" / "iam").mkdir(parents=True)
    monkeypatch.setattr(renderer, "storage_before_data_key", lambda _iam, _directory: pytest.fail("no IAM render reads the storage state before the key"))
    for argv in (["--stack", "iam", "--admin-profile", "example_admin"], ["--stack", "both", "--admin-profile", "example_admin"]):
        monkeypatch.setattr(sys, "argv", ["renderer", *argv, "--before-data-key"])
        with pytest.raises(SystemExit):
            renderer.main()
        check(not (tmp_path / "infra" / "iam" / "preparation.auto.tfvars.json").exists(), f"a refused render writes nothing: {argv}")
    reads: list[Path] = []

    def no_key(_iam: Any, directory: Path) -> str:
        reads.append(directory)
        raise ConfigurationError(renderer.DATA_KEY_REFUSAL)

    monkeypatch.setattr(renderer, "storage_data_key_arn", no_key)
    monkeypatch.setattr(sys, "argv", ["renderer", "--stack", "iam", "--admin-profile", "example_admin"])
    with pytest.raises(SystemExit):
        renderer.main()
    check(reads == [tmp_path / "infra"], f"the render reads the key output of the storage stack: {reads}")
    check(not (tmp_path / "infra" / "iam" / "preparation.auto.tfvars.json").exists(), "with no key, no IAM input is written")
    key = storage_key(environment)
    monkeypatch.setattr(renderer, "storage_data_key_arn", lambda _iam, _directory: key)
    renderer.main()
    written = json.loads((tmp_path / "infra" / "iam" / "preparation.auto.tfvars.json").read_text(encoding="utf-8"))
    check(written.get("data_bucket_kms_key_arn") == key, f"the written key input is the key of the storage stack: {written.get('data_bucket_kms_key_arn')}")


def test_cli_before_key_storage_render_keeps_the_key_off_until_the_state_holds_one(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / ".env").write_text("\n".join(f"{key}={value}" for key, value in environment.items()), encoding="utf-8")
    monkeypatch.setattr(renderer, "REPO_ROOT", tmp_path)
    (tmp_path / "infra").mkdir()
    written = tmp_path / "infra" / "deployment.auto.tfvars.json"
    state = {"text": storage_state(environment)}
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **_kwargs: CompletedProcess([program, *args], 0, state["text"], ""))
    monkeypatch.setattr(sys, "argv", ["renderer", "--env-file", str(tmp_path / ".env"), "--stack", "storage", "--before-data-key"])
    renderer.main()
    values = json.loads(written.read_text(encoding="utf-8"))
    check(
        values.get("data_key_enabled") is False and values.get("data_key_writes_required") is False,
        f"the stack plans no key and no deny that would name one: {sorted(values)}",
    )
    written.unlink()
    state["text"] = storage_state(environment, data_key_arn=storage_key(environment))
    with pytest.raises(SystemExit):
        renderer.main()
    check(not written.exists() and "already exists" in capsys.readouterr().err, "once the state holds the key, no render plans the stack without it")


def test_jobs_plans_before_the_key_name_a_stand_in_and_no_apply_takes_it(
    environment: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    storage, _ = build_configuration(environment)
    state = {"text": storage_state(environment)}
    monkeypatch.setattr(renderer, "run_command", lambda program, args, **_kwargs: CompletedProcess([program, *args], 0, state["text"], ""))
    stand_in = render_jobs_config.data_key_before_it_exists(storage, tmp_path)
    key_id = "-".join("0" * size for size in (8, 4, 4, 4, 12))
    check(stand_in == f"arn:aws:kms:{storage['aws_region']}:{storage['expected_account_id']}:key/{key_id}", f"a key that cannot exist: {stand_in}")
    state["text"] = storage_state(environment, (("aws_kms_key.data", "tainted"),))
    with pytest.raises(ConfigurationError):
        render_jobs_config.data_key_before_it_exists(storage, tmp_path)
    monkeypatch.setattr(sys, "argv", ["renderer", "--before-data-key", "--check-plan", str(tmp_path / "jobs.tfplan")])
    with pytest.raises(SystemExit):
        render_jobs_config.main()
    check("--before-data-key is for a plan only" in capsys.readouterr().err, "the check of an apply never compares with the stand-in")
