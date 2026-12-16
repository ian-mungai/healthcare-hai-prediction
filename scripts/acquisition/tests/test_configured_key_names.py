"""The collectors name each key by its logical key (``bls_api_key``); the secret it reads is the one that .env names. One settings object carries the names."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import api_keys
from scripts.infrastructure import render_project_config as config
from tests.support import check

LOGICAL = ("bls_api_key", "census_api_key", "hud_api_key")
SETTING_OF_KEY = {"bls_api_key": "BLS_SECRET_NAME", "census_api_key": "CENSUS_SECRET_NAME", "hud_api_key": "HUD_SECRET_NAME"}
ACCOUNT = "111111111111"
PROFILE = "example_project_dev"
ENVIRONMENT = {
    "AWS_ACCOUNT_ID": ACCOUNT,
    "AWS_PROFILE": PROFILE,
    "AWS_REGION": "us-west-2",
    "ENVIRONMENT": "dev",
    "PROJECT_NAME": "example_project",
    "S3_BUCKET": "example-project-ci-bucket",
}
CANARY = "canary-0123456789abcdef0123456789"


class Client:
    """The project client of a collector: it names its settings and answers the identity check with the project user."""

    def __init__(self, configuration: dict[str, str]) -> None:
        self.configuration = configuration

    def call(self, service: str, operation: str, arguments: list[str] | None = None) -> dict:
        check((service, operation) == ("sts", "get-caller-identity"), "only the identity check runs here")
        return {"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:user/{PROFILE}"}


class Reads:
    """A stand-in for ``api_keys.read`` that records what the project client asked for."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None]] = []

    def __call__(self, name: str, profile: str, region: str, account: str, arn: str, *rest: Any, source_name: str | None = None, **options: Any) -> str:
        self.calls.append((name, source_name))
        return CANARY


def settings_of(**names: str) -> config.Settings:
    storage, _ = config.build_configuration({**ENVIRONMENT, **names})
    if not isinstance(storage, config.Settings):
        raise AssertionError("the storage settings are the one settings object")
    return storage


def test_unset_names_are_the_logical_keys_and_set_names_are_the_secrets_of_env() -> None:
    check(settings_of().source_names == {key: key for key in LOGICAL}, "an unset name keeps the committed default, the logical key")
    custom = settings_of(**{"BLS_SECRET_NAME": "team/bls_key", "HUD_SECRET_NAME": "team.hud+key"})
    check(custom.source_names == {"bls_api_key": "team/bls_key", "census_api_key": "census_api_key", "hud_api_key": "team.hud+key"}, "each set name is carried")
    check(dict(custom) == dict(settings_of()), "the names are no storage input: the settings equal those of a run without them")


def test_the_container_variables_follow_the_settings_that_name_the_secrets() -> None:
    check(
        {key: config.SECRET_NAME_SETTINGS[SETTING_OF_KEY[key]] for key in LOGICAL}
        == dict(zip(LOGICAL, config.PUBLISHER_SECRET_VARIABLES.values(), strict=True)),
        "one table",
    )


@pytest.mark.parametrize("key", LOGICAL)
def test_the_local_read_asks_for_the_configured_secret(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    reads = Reads()
    monkeypatch.setattr(api_keys, "read", reads)
    names = {SETTING_OF_KEY[key]: "team/configured_key"}
    check(api_keys.checked_read(Client(settings_of(**names)), key, "Test") == CANARY, "the key is returned")
    check(reads.calls == [(key, "team/configured_key")], "the read names the logical key for its checks and the configured secret to read")


@pytest.mark.parametrize("key", LOGICAL)
def test_the_local_read_with_default_names_reads_the_logical_key(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    reads = Reads()
    monkeypatch.setattr(api_keys, "read", reads)
    api_keys.checked_read(Client(settings_of()), key, "Test")
    check(reads.calls == [(key, None)], "an unset name reads the secret of the logical key, as before")


@pytest.mark.parametrize("key", LOGICAL)
def test_a_settings_object_without_the_name_fails_closed_and_names_the_setting(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    reads = Reads()
    monkeypatch.setattr(api_keys, "read", reads)
    incomplete = settings_of()
    incomplete.source_names.pop(key)
    with pytest.raises(api_keys.ApiKeyError, match=SETTING_OF_KEY[key]):
        api_keys.checked_read(Client(incomplete), key, "Test")
    check(reads.calls == [], "no secret is requested")


def test_the_read_refuses_an_unusable_secret_name_before_any_process(monkeypatch: pytest.MonkeyPatch) -> None:
    started: list[object] = []
    monkeypatch.setattr(api_keys, "run_argv", lambda *arguments, **options: started.append(arguments))
    for bad in ("has space", "wild*", "arn:aws:secretsmanager:us-west-2:111111111111:secret:x", "a" * 61, "a" * 513, ""):
        with pytest.raises(api_keys.ApiKeyError, match="secret name"):
            api_keys.read("bls_api_key", PROFILE, "us-west-2", ACCOUNT, "arn:aws:iam::111111111111:user/x", source_name=bad)
    check(started == [], "no reader process starts")


def test_the_child_reads_the_configured_secret_and_the_logical_key_stays_the_check(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, str | None]] = []

    def fetch(name: str, profile: str, region: str, account: str, arn: str, endpoint: str | None, source_name: str | None = None) -> str:
        seen.append((name, source_name))
        return CANARY

    monkeypatch.setattr(api_keys, "fetch", fetch)
    monkeypatch.setattr(api_keys.threading, "Thread", lambda *arguments, **options: type("Idle", (), {"start": lambda self: None})())
    arguments = ["bls_api_key", PROFILE, "us-west-2", ACCOUNT, "arn:aws:iam::111111111111:user/x", "30", ""]
    check(api_keys.child([*arguments, "team/bls_key"]) == 0 and seen == [("bls_api_key", "team/bls_key")], "the configured secret is read")
    seen.clear()
    check(api_keys.child(arguments) == 0 and seen == [("bls_api_key", None)], "no name means the logical key, as before")
    check(api_keys.child(["other_key", *arguments[1:], "team/bls_key"]) == api_keys.FAILURES["usage"][0], "a key outside the three is still refused")
    check(api_keys.child([*arguments, "wild*"]) == api_keys.FAILURES["usage"][0], "an unusable secret name is refused in the child too")


def test_the_configured_name_reaches_the_reader_process_and_no_value_is_logged(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    argv: list[list[str]] = []

    class Result:
        returncode = 0
        stdout = f'{{"value": "{CANARY}"}}'

    def reader(arguments: list[str], **_options: object) -> Result:
        argv.append(list(arguments))
        return Result()

    monkeypatch.setattr(api_keys, "run_argv", reader)
    with caplog.at_level(logging.DEBUG):
        value = api_keys.read("bls_api_key", PROFILE, "us-west-2", ACCOUNT, "arn:aws:iam::111111111111:user/x", source_name="team/bls_key")
    check(value == CANARY and argv and argv[0][-1] == "team/bls_key" and argv[0][argv[0].index("-m") + 2] == "bls_api_key", "the child gets both names")
    check(not any(CANARY in record.getMessage() for record in caplog.records), "no log record holds the value")


def test_the_readers_and_the_renderer_share_the_limit_of_terraform() -> None:
    from scripts.infrastructure import secret_store

    limit = secret_store.shared_secret_name_max(Path(__file__).parents[3] / "infra" / "iam" / "variables.tf")
    check(api_keys.SOURCE_NAME_MAX == config.SECRET_NAME_MAX == limit, "one limit for the names of the three publisher keys everywhere")
    check(api_keys.SOURCE_NAME.fullmatch("a" * limit) is not None and api_keys.SOURCE_NAME.fullmatch("a" * (limit + 1)) is None, "60 passes and 61 does not")
