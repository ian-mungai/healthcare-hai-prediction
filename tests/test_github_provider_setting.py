"""An account holds one GitHub sign-in provider. A set that finds one names it in ``.env`` and never plans, holds or removes it.

The cases run the real renderer and the real wrapper on the inert programs of ``tests/test_github_trust_setting.py``.
"""

import json
from pathlib import Path

import pytest

from scripts.infrastructure.github_stand_in import ORIGIN, REPOSITORY
from tests.support import check
from tests.test_github_trust_setting import ACCOUNT, ADMINISTRATOR, IAM_INPUTS, Checkout

SETTING, INPUT = "GITHUB_OIDC_PROVIDER_ARN", "github_oidc_provider_arn"
PROVIDER = f"arn:aws:iam::{ACCOUNT}:oidc-provider/token.actions.githubusercontent.com"
READ = f"iam get-open-id-connect-provider --open-id-connect-provider-arn {PROVIDER} --profile example_admin"
FOUND = 'printf \'{"Url": "token.actions.githubusercontent.com"}\''
ABSENT = "printf 'An error occurred (NoSuchEntity) when calling the GetOpenIDConnectProvider operation: example private detail' >&2; exit 254"
# Texts that hold the code, but not as the answer of the asked operation.
DENIED_WITH_THE_CODE = ABSENT.replace("(NoSuchEntity)", "(AccessDenied)").replace("example private", "(NoSuchEntity) example private")
ABSENT_ROLE = ABSENT.replace("GetOpenIDConnectProvider", "AssumeRole")
NO_PROFILE = "printf 'The config profile (NoSuchEntity) could not be found: example private detail' >&2; exit 255"
# The answer as the AWS CLI writes it, and texts in which another failure quotes it.
ABSENT_IN_THE_CLI_FORM = ABSENT.replace("'An error", "'\\naws: [ERROR]: An error").replace(
    "detail'", "detail\\n\\nAdditional error details:\\nType: Sender\\n'"
)
QUOTED = ABSENT.replace("'An error", "'\\naws: [ERROR]: Error when retrieving credentials from custom-process: An error")
QUOTED_ON_ITS_OWN_LINE = QUOTED.replace("custom-process: ", "custom-process:\\n")
NO_CREDENTIALS_BEHIND = ABSENT.replace("detail'", "detail\\naws: [ERROR]: Unable to locate credentials.\\n'")
NO_CREDENTIALS_BEHIND_THE_DETAILS = ABSENT_IN_THE_CLI_FORM.replace("Sender\\n'", "Sender\\naws: [ERROR]: Unable to locate credentials.\\n'")
A_BARE_LINE_BEHIND = ABSENT.replace("detail'", "detail\\nUnable to locate credentials.\\n'")
TWO_ERRORS = ABSENT.replace("detail'", "detail\\nAn error occurred (ExpiredToken) when calling the AssumeRole operation: example private detail'")
DENIED = "printf 'An error occurred (AccessDenied) when calling the GetOpenIDConnectProvider operation: example private detail' >&2; exit 254"


@pytest.fixture(scope="module")
def checkout(tmp_path_factory: pytest.TempPathFactory) -> Checkout:
    return Checkout(tmp_path_factory.mktemp("github_provider"))


def prepared(checkout: Checkout, value: str | None) -> Checkout:
    checkout.prepare(REPOSITORY, ORIGIN)
    if value is not None:
        with (checkout.root / ".env").open("a", encoding="utf-8") as settings:
            settings.write(f"{SETTING}={value}\n")
    return checkout


def account_answers(checkout: Checkout, body: str) -> Path:
    """Let the inert ``aws`` record every read of the provider and answer it with ``body``. Every other call gets the identity as before."""
    program, reads = checkout.tools / "aws", checkout.root.parent / "provider_reads"
    identity = program.read_text(encoding="utf-8").splitlines()[-1]
    program.write_text(f'#!/bin/bash\nif [[ "$1" == iam ]]; then printf \'%s\\n\' "$*" >> "{reads}"; {body}; exit 0; fi\n{identity}\n', encoding="utf-8")
    reads.unlink(missing_ok=True)
    return reads


@pytest.mark.parametrize("value", [None, "", PROVIDER], ids=["absent", "empty", "set"])
def test_the_iam_stack_uses_the_provider_of_the_setting(checkout: Checkout, value: str | None) -> None:
    result = prepared(checkout, value).render("--stack", "iam")
    check(result.returncode == 0, result.stderr[-900:])
    check(checkout.iam_inputs().get(INPUT) == (value or None), f"the inputs hold {checkout.iam_inputs().get(INPUT)}")


@pytest.mark.parametrize(
    "value",
    [PROVIDER.replace(ACCOUNT, "222222222222"), PROVIDER.replace("token.actions", "other"), f"{PROVIDER}/other", "example-provider"],
    ids=["another_account", "another_issuer", "a_longer_name", "no_arn"],
)
def test_a_provider_that_is_not_the_one_of_the_account_is_refused(checkout: Checkout, value: str) -> None:
    result = prepared(checkout, value).render("--stack", "iam")
    check(result.returncode == 2 and SETTING in result.stderr, result.stderr[-900:])
    check(value not in result.stderr and not checkout.written(), "the refusal does not repeat the value and nothing is rendered")


@pytest.mark.parametrize(
    ("actions", "body", "applied", "words"),
    [
        (["create"], FOUND, False, (SETTING, "already has")),
        (["create"], ABSENT, True, ()),
        (["create"], ABSENT_IN_THE_CLI_FORM, True, ()),
        (["create"], DENIED, False, ("could not be read",)),
        (["create"], DENIED_WITH_THE_CODE, False, ("could not be read",)),
        (["create"], ABSENT_ROLE, False, ("could not be read",)),
        (["create"], NO_PROFILE, False, ("could not be read",)),
        (["create"], QUOTED, False, ("could not be read",)),
        (["create"], QUOTED_ON_ITS_OWN_LINE, False, ("could not be read",)),
        (["create"], TWO_ERRORS, False, ("could not be read",)),
        (["create"], NO_CREDENTIALS_BEHIND, False, ("could not be read",)),
        (["create"], NO_CREDENTIALS_BEHIND_THE_DETAILS, False, ("could not be read",)),
        (["create"], A_BARE_LINE_BEHIND, False, ("could not be read",)),
        (["no-op"], FOUND, True, ()),
        (["update"], FOUND, True, ()),
        (None, FOUND, True, ()),
    ],
    ids=[
        "it_exists",
        "it_does_not_exist",
        "it_does_not_exist_in_the_cli_form",
        "the_read_fails",
        "a_failure_names_the_code",
        "another_call_fails",
        "the_profile_is_missing",
        "a_credential_helper_quotes_the_answer",
        "a_credential_helper_quotes_the_answer_on_its_own_line",
        "a_second_error_follows",
        "missing_credentials_follow",
        "missing_credentials_follow_the_details",
        "a_bare_line_follows",
        "it_belongs_to_the_set",
        "it_belongs_to_the_set_and_changes",
        "the_plan_has_none",
    ],
)
def test_an_apply_that_would_make_a_second_provider_says_which_setting_to_add(
    checkout: Checkout, actions: list[str] | None, body: str, applied: bool, words: tuple[str, ...]
) -> None:
    prepared(checkout, None)
    check(checkout.render("--stack", "iam", *ADMINISTRATOR).returncode == 0, "the render passes")
    inputs = {**checkout.inputs(*IAM_INPUTS), "admin_profile": ADMINISTRATOR[1]}
    change = {"address": "aws_iam_openid_connect_provider.github[0]", "type": "aws_iam_openid_connect_provider", "change": {"actions": actions}}
    plan = {"complete": True, "variables": {name: {"value": value} for name, value in inputs.items()}, "resource_changes": [change] if actions else []}
    checkout.plan.write_text(json.dumps(plan), encoding="utf-8")
    reads = account_answers(checkout, body)
    checkout.calls.unlink()
    result = checkout.wrapper("--iam", *ADMINISTRATOR, "apply", str(checkout.plan))
    check((result.returncode == 0) == applied and ("apply" in checkout.called()) == applied, f"applied {applied}: {result.stderr[-900:]}")
    check(all(word in result.stderr for word in words) and "example private" not in result.stderr, result.stderr[-900:])
    asked = [line.split(" --output")[0] for line in reads.read_text(encoding="utf-8").splitlines()] if reads.exists() else []
    check(asked == ([READ] if actions == ["create"] else []), f"only a plan that makes a provider asks for the present one: {asked}")
