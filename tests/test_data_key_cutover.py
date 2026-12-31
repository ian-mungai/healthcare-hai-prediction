"""The data key cutover stage is recorded, and the guarded steps refuse an action outside the recorded stage.

The entry points run as the owner runs them: the access logging check and the cutover check of the apply wrapper read a saved plan through ``terraform show``
(a stand-in on PATH that prints the saved document) and the stage record of a synthetic checkout. The record is the durable one in a loopback stand-in of the
project bucket, with its cache in the checkout. Nothing here reaches AWS or a real Terraform state.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from scripts import data_key
from scripts.infrastructure import access_logging
from scripts.infrastructure.github_stand_in import ANSWER, ORIGIN, REPOSITORY, write_gh
from scripts.infrastructure.policy_form import parse_policy
from scripts.infrastructure.state_migration_s3_stand_in import StateBucket, logging_plan_changes
from scripts.infrastructure.state_protection import deployment_digest
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
ACCOUNT = "1" * 12
BUCKET = "example-project-data"
READER = "role/example_admin"
KEY = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
OTHER_KEY = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/1a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
ENVIRONMENT = (
    f"AWS_ACCOUNT_ID={ACCOUNT}\nAWS_PROFILE=example_project_dev\nAWS_REGION=us-west-2\nENVIRONMENT=dev\nPROJECT_NAME=example_project\nS3_BUCKET={BUCKET}\n"
    f"GITHUB_REPOSITORY={REPOSITORY}\n"
)
LOGGING, POLICY, LIFECYCLE = "aws_s3_bucket_logging.data[0]", "aws_s3_bucket_policy.tls", "aws_s3_bucket_lifecycle_configuration.data"
MOVE = {LOGGING: ["update"], POLICY: ["update"], LIFECYCLE: ["update"]}
KEY_ADDRESS, ALIAS_ADDRESS = "aws_kms_key.data[0]", "aws_kms_alias.data[0]"
KEY_CREATES = {KEY_ADDRESS: ["create"], ALIAS_ADDRESS: ["create"]}
RECORD = Path("plans/state_migration/data_key_cutover.json")
# Where the durable record lives in the project bucket, written out here and not read from the code that keeps it.
RECORD_KEY = "audit/terraform_state/data_key_cutover.json"
BUCKETS: dict[Path, StateBucket] = {}


def denies(key: str) -> list[dict[str, Any]]:
    """The two statements of ``infra/main.tf`` that deny a write without the data key."""
    logs = [f"arn:aws:s3:::{BUCKET}/data_bucket_logs/*"]
    common = {"Effect": "Deny", "Principal": "*", "Action": ["s3:PutObject"], "NotResource": logs}
    return [
        {"Sid": "DenyWritesThatNameNoAwsKmsEncryption", **common, "Condition": {"StringNotEquals": {"s3:x-amz-server-side-encryption": "aws:kms"}}},
        {"Sid": "DenyWritesThatNameNoDataKey", **common, "Condition": {"StringNotEquals": {"s3:x-amz-server-side-encryption-aws-kms-key-id": key}}},
    ]


def document(actions: dict[str, list[str]], required: bool = False) -> dict[str, Any]:
    return {
        "complete": True,
        "errored": False,
        "variables": {"data_key_writes_required": {"value": required}},
        "resource_changes": logging_plan_changes(BUCKET, READER, actions, ACCOUNT),
        "output_changes": {},
    }


def change_of(plan: dict[str, Any], address: str) -> dict[str, Any]:
    found: dict[str, Any] = next(entry["change"] for entry in plan["resource_changes"] if entry["address"] == address)
    return found


def edit_policy(plan: dict[str, Any], edit: Callable[[list[dict[str, Any]]], object]) -> dict[str, Any]:
    after = change_of(plan, POLICY)["after"]
    policy = json.loads(after["policy"])
    edit(policy["Statement"])
    after["policy"] = json.dumps(policy)
    return plan


def edit_rules(plan: dict[str, Any], edit: Callable[[list[dict[str, Any]]], object]) -> dict[str, Any]:
    edit(change_of(plan, LIFECYCLE)["after"]["rule"])
    return plan


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A synthetic repository root with its .env, a loopback stand-in of its project bucket and a terraform on PATH that prints the saved plan it is asked to
    show."""
    credentials, config = tmp_path / "aws_credentials", tmp_path / "aws_config"
    credentials.write_text("[example_project_dev]\naws_access_key_id=AKIAPROJECTSTANDIN\naws_secret_access_key=stand-in\n", encoding="utf-8")
    config.write_text("[profile example_project_dev]\nregion=us-west-2\n", encoding="utf-8")
    for name in (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_STS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    with StateBucket({"AKIAPROJECTSTANDIN": "project"}, name=BUCKET) as bucket:
        monkeypatch.setenv("AWS_ENDPOINT_URL_S3", bucket.endpoint)
        monkeypatch.setenv("AWS_ENDPOINT_URL_KMS", bucket.endpoint)
        BUCKETS[tmp_path] = bucket
        bucket.kms_keys = {KEY: FIRST_POLICY}
        try:
            yield prepared(tmp_path, monkeypatch)
        finally:
            del BUCKETS[tmp_path]


def prepared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / ".env").write_text(ENVIRONMENT, encoding="utf-8")
    (tmp_path / "infra").mkdir()
    tools = tmp_path / "tools"
    tools.mkdir()
    stand_in = tools / "terraform"
    stand_in.write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\nsys.stdout.write(Path(sys.argv[-1]).read_text(encoding='utf-8'))\n", encoding="utf-8"
    )
    stand_in.chmod(0o700)
    write_gh(tools)
    origin_remote(tmp_path, ORIGIN)
    administrator(tmp_path)
    approved_state(tmp_path)
    for name in [name for name in os.environ if name.startswith(("TF_CLI_ARGS", "TF_VAR_"))]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("PATH", f"{tools}:/usr/bin:/bin")
    return tmp_path


def origin_remote(root: Path, address: str) -> None:
    """The smallest Git checkout, with ``address`` as its origin remote."""
    for folder in ("objects", "refs"):
        (root / ".git" / folder).mkdir(parents=True, exist_ok=True)
    (root / ".git/HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (root / ".git/config").write_text(f'[core]\n\trepositoryformatversion = 0\n[remote "origin"]\n\turl = {address}\n', encoding="utf-8")


def identity(root: Path, user: str = "example_project_dev", account: str = ACCOUNT) -> None:
    """An aws on PATH that answers the identity call of the project profile with ``user`` in ``account``."""
    stand_in = root / "tools" / "aws"
    answer = json.dumps({"Account": account, "Arn": f"arn:aws:iam::{account}:user/{user}"})
    stand_in.write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.write({answer!r})\n", encoding="utf-8")
    stand_in.chmod(0o700)


def stored(root: Path, text: str | None) -> None:
    """Put ``text`` as the durable record of the checkout's bucket and as its cache, or remove both."""
    bucket = BUCKETS[root]
    path = root / RECORD
    if text is None:
        bucket.objects.pop(RECORD_KEY, None)
        path.unlink(missing_ok=True)
        return
    bucket.objects[RECORD_KEY] = text.encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def recorded(root: Path, stage: str | None, key: str = KEY) -> None:
    document = {"data_key_arn": "" if stage == "pre-key" else key, "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": stage}
    stored(root, None if stage is None else json.dumps(document))
    BUCKETS[root].data_key = key if stage in ("key", "roles-named", "services-named", "parameters-named") else None


def held(root: Path) -> dict[str, Any]:
    """The durable record as the bucket holds it."""
    found: dict[str, Any] = json.loads(BUCKETS[root].objects[RECORD_KEY])
    return found


def saved(root: Path, plan: dict[str, Any]) -> str:
    path = root / "storage.tfplan"
    path.write_text(json.dumps(plan), encoding="utf-8")
    return str(path)


def check_logging_plan(root: Path, plan: dict[str, Any], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    code = access_logging.main(["--root", str(root), "check-plan", "--access-logging", READER, saved(root, plan)])
    captured = capsys.readouterr()
    return code, captured.out + captured.err


# --- finding 1: the logging migration belongs to the stage key and changes exactly what was approved ---


@pytest.mark.parametrize("actions", [MOVE, {**MOVE, LOGGING: ["create"]}], ids=["from-the-old-logging-bucket", "where-the-logs-were-off"])
def test_the_approved_logging_plan_passes(checkout: Path, capsys: pytest.CaptureFixture[str], actions: dict[str, list[str]]) -> None:
    recorded(checkout, "key")
    code, output = check_logging_plan(checkout, document(actions), capsys)
    check(code == 0 and "turns the access logging on in place" in output, f"the approved plan passes: exit {code}: {output}")


def test_the_reviewed_plan_with_the_key_creates_and_enforcement_on_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = document({**MOVE, **KEY_CREATES}, required=True)
    after = change_of(plan, POLICY)
    after["after"].pop("policy")
    after["after_unknown"] = {"policy": True}
    plan["output_changes"] = {"data_key_arn": {"actions": ["create"]}, "data_key_alias": {"actions": ["create"]}}
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "data_key_writes_required" in output, f"a logging plan with enforcement on is refused by name: exit {code}: {output}")


def test_a_logging_plan_that_creates_the_key_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = document({**MOVE, **KEY_CREATES})
    plan["output_changes"] = {"data_key_arn": {"actions": ["create"]}, "data_key_alias": {"actions": ["create"]}}
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "aws_kms_key.data create" in output, f"the logging migration creates no key: exit {code}: {output}")


def test_a_logging_plan_with_enforcement_on_and_no_key_create_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = edit_policy(document(MOVE, required=True), lambda statements: statements.extend(denies(KEY)))
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "data_key_writes_required" in output, f"enforcement comes at the last step: exit {code}: {output}")


POLICY_EDITS: dict[str, Callable[[list[dict[str, Any]]], object]] = {
    "an-extra-statement": lambda statements: statements.append(
        {"Sid": "AllowAnotherReader", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{BUCKET}/*"}
    ),
    "the-write-denies-with-the-variable-off": lambda statements: statements.extend(denies(KEY)),
    "a-removed-transport-deny": lambda statements: statements.pop(0),
    "a-changed-transport-deny": lambda statements: statements[0].update(Effect="Allow"),
    "a-log-statement-for-another-reader": lambda statements: statements[3]["Condition"]["ArnNotLike"].update({"aws:PrincipalArn": ["arn:aws:iam::999:role/x"]}),
    "a-missing-log-statement": lambda statements: statements.pop(3),
    "a-log-statement-twice": lambda statements: statements.append(statements[3]),
}


@pytest.mark.parametrize("edit", POLICY_EDITS.values(), ids=POLICY_EDITS)
def test_a_logging_plan_with_another_policy_change_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], edit: Callable[[list[dict[str, Any]]], object]
) -> None:
    recorded(checkout, "key")
    code, output = check_logging_plan(checkout, edit_policy(document(MOVE), edit), capsys)
    check(code == 2 and "bucket policy" in output, f"only the three log statements may change: exit {code}: {output}")


def test_a_logging_plan_with_an_unknown_policy_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = document(MOVE)
    change_of(plan, POLICY)["after_unknown"] = {"policy": True}
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "bucket policy" in output, f"a policy that is not known cannot be compared: exit {code}: {output}")


def another_content(statement: dict[str, Any]) -> dict[str, Any]:
    return {**statement, "Resource": [f"arn:aws:s3:::{BUCKET}/another_prefix/*"]}


def policy_before(plan: dict[str, Any], statements: list[dict[str, Any]]) -> dict[str, Any]:
    """The plan with more statements in the bucket policy that it finds."""
    before = change_of(plan, POLICY)["before"]
    policy = json.loads(before["policy"])
    before["policy"] = json.dumps({**policy, "Statement": [*policy["Statement"], *statements]})
    return plan


def log_statements() -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = json.loads(change_of(document(MOVE), POLICY)["after"]["policy"])["Statement"][1:]
    return found


@pytest.mark.parametrize("position", [0, 1, 2], ids=["the-write-deny", "the-delivery", "the-read-deny"])
def test_a_logging_plan_that_replaces_a_statement_with_a_log_sid_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], position: int) -> None:
    recorded(checkout, "key")
    plan = policy_before(document(MOVE), [another_content(log_statements()[position])])
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "bucket policy replaces" in output, f"the migration only adds the log statements: exit {code}: {output}")


def test_a_logging_plan_that_finds_a_log_statement_and_a_log_rule_as_written_passes(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = policy_before(document(MOVE), log_statements()[:1])
    change = change_of(plan, LIFECYCLE)
    change["before"]["rule"].append(change["after"]["rule"][1])
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 0, f"what is live as written is kept, not replaced: exit {code}: {output}")


@pytest.mark.parametrize("position", [1, 2], ids=["the-expiry", "the-delete-markers"])
def test_a_logging_plan_that_replaces_a_rule_with_a_log_id_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], position: int) -> None:
    recorded(checkout, "key")
    plan = document(MOVE)
    change = change_of(plan, LIFECYCLE)
    change["before"]["rule"].append({**change["after"]["rule"][position], "status": "Disabled"})
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "lifecycle rules replace" in output, f"the migration only adds the log rules: exit {code}: {output}")


RULE_EDITS: dict[str, Callable[[list[dict[str, Any]]], object]] = {
    "an-extra-rule": lambda rules: rules.append({**rules[0], "id": "expire_raw"}),
    "a-changed-backup-expiry": lambda rules: rules[0]["expiration"][0].update(days=1),
    "a-removed-rule": lambda rules: rules.pop(0),
    "a-log-rule-over-the-whole-bucket": lambda rules: rules[1]["filter"][0].update(prefix=""),
    "a-log-rule-with-another-expiry": lambda rules: rules[1]["expiration"][0].update(days=1),
    "a-missing-log-rule": lambda rules: rules.pop(2),
    "a-disabled-log-rule": lambda rules: rules[1].update(status="Disabled"),
}


@pytest.mark.parametrize("edit", RULE_EDITS.values(), ids=RULE_EDITS)
def test_a_logging_plan_with_another_lifecycle_change_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], edit: Callable[[list[dict[str, Any]]], object]
) -> None:
    recorded(checkout, "key")
    code, output = check_logging_plan(checkout, edit_rules(document(MOVE), edit), capsys)
    check(code == 2 and "lifecycle rules" in output, f"only the two log rules may be added: exit {code}: {output}")


@pytest.mark.parametrize(
    "values",
    [{"target_bucket": "another-bucket"}, {"target_prefix": ""}, {"bucket": "another-bucket"}],
    ids=["another-target", "another-prefix", "another-bucket"],
)
def test_a_logging_plan_with_another_logging_setting_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], values: dict[str, str]) -> None:
    recorded(checkout, "key")
    plan = document(MOVE)
    change_of(plan, LOGGING)["after"].update(values)
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "logging setting" in output, f"the logs go into the project bucket under their prefix: exit {code}: {output}")


@pytest.mark.parametrize("stage", [None, "pre-key"], ids=["no-record", "pre-key"])
def test_the_logging_migration_is_refused_outside_the_stage_key(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str | None) -> None:
    recorded(checkout, stage)
    code, output = check_logging_plan(checkout, document(MOVE), capsys)
    check(code == 2 and "data key cutover" in output and "stage" in output, f"the recorded stage decides: exit {code}: {output}")


# --- finding 1: the apply wrapper's check of every storage plan, and the two recorded stages ---


def cutover(root: Path, arguments: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    from scripts.infrastructure import data_key_cutover

    if arguments[:1] in (["check-key-plan"], ["apply-key"]) and "--admin-profile" not in arguments:
        arguments = [arguments[0], "--admin-profile", ADMIN, *arguments[1:]]
    code = data_key_cutover.main(["--root", str(root), *arguments])
    captured = capsys.readouterr()
    return code, captured.out + captured.err


def policy_update(required: bool) -> dict[str, Any]:
    """A plan that updates the bucket policy of a bucket whose access logging is on already: its before holds the log statements as its after does."""
    plan = document({POLICY: ["update"]}, required=required)
    change = change_of(plan, POLICY)
    change["before"] = json.loads(json.dumps(change["after"]))
    return plan


def enforcing(key: str = KEY) -> dict[str, Any]:
    return edit_policy(policy_update(required=True), lambda statements: statements.extend(denies(key)))


def another_policy_statement() -> dict[str, Any]:
    return edit_policy(
        policy_update(required=True), lambda statements: statements.append({"Sid": "ProjectUserReadsSavedPlans", "Effect": "Allow", "Action": ["s3:GetObject"]})
    )


def another_lifecycle_rule() -> dict[str, Any]:
    plan = document({LIFECYCLE: ["update"]}, required=True)
    change = change_of(plan, LIFECYCLE)
    change["before"] = json.loads(json.dumps(change["after"]))
    change["after"]["rule"].append({**change["after"]["rule"][0], "id": "expire_saved_plans"})
    return plan


@pytest.mark.parametrize(
    ("stage", "key"), [(None, KEY), ("pre-key", KEY), ("key", KEY), ("roles-named", OTHER_KEY)], ids=["no-record", "pre-key", "key", "another-key"]
)
def test_a_plan_that_turns_the_write_denies_on_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str | None, key: str) -> None:
    recorded(checkout, stage, key)
    code, output = cutover(checkout, ["check-apply", saved(checkout, enforcing())], capsys)
    check(code == 2 and "data key cutover" in output, f"the denies come only at the stage key, for the recorded key: exit {code}: {output}")


def test_a_plan_that_turns_the_write_denies_on_passes_at_the_stage_roles_named(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "roles-named")
    code, output = cutover(checkout, ["check-apply", saved(checkout, enforcing())], capsys)
    check(code == 0, f"the last step applies: exit {code}: {output}")


@pytest.mark.parametrize(("required", "refused"), [(True, True), (False, False)], ids=["enforcement-on", "enforcement-off"])
def test_a_policy_that_is_not_known_yet_is_judged_by_the_requirement(checkout: Path, capsys: pytest.CaptureFixture[str], required: bool, refused: bool) -> None:
    recorded(checkout, "roles-named")
    plan = document({POLICY: ["create"]}, required=required)
    change_of(plan, POLICY).update(after={"bucket": BUCKET}, after_unknown={"policy": True})
    code, output = cutover(checkout, ["check-apply", saved(checkout, plan)], capsys)
    check((code == 2) is refused, f"an unknown policy with enforcement {'on is refused' if required else 'off passes'}: exit {code}: {output}")


UNGUARDED: dict[str, Callable[[], dict[str, Any]]] = {
    "no-policy-change": another_lifecycle_rule,
    "policy-no-op": lambda: document({POLICY: ["no-op"]}, required=True),
    "another-statement": another_policy_statement,
}


@pytest.mark.parametrize("make", UNGUARDED.values(), ids=UNGUARDED)
def test_a_plan_that_adds_no_write_deny_needs_no_stage(checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]]) -> None:
    recorded(checkout, None)
    code, output = cutover(checkout, ["check-apply", saved(checkout, make())], capsys)
    check(code == 0, f"nothing is enforced by this plan: exit {code}: {output}")


def test_write_denies_that_are_live_and_unchanged_need_no_stage(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, None)
    plan = enforcing()
    change = change_of(plan, POLICY)
    before = json.loads(change["before"]["policy"])
    before["Statement"] += denies(KEY)
    change["before"]["policy"] = json.dumps(before)
    code, output = cutover(checkout, ["check-apply", saved(checkout, plan)], capsys)
    check(code == 0, f"a later storage apply keeps the denies it found: exit {code}: {output}")


def test_the_rollback_that_removes_the_write_denies_needs_no_stage(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, None)
    plan = policy_update(required=False)
    change = change_of(plan, POLICY)
    before = json.loads(change["before"]["policy"])
    before["Statement"] += denies(KEY)
    change["before"]["policy"] = json.dumps(before)
    code, output = cutover(checkout, ["check-apply", saved(checkout, plan)], capsys)
    check(code == 0, f"removing the denies is always possible: exit {code}: {output}")


def storage_output(root: Path, monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    stand_in = root / "tools" / "terraform"
    stand_in.write_text(f"#!{sys.executable}\nimport json, sys\nsys.stdout.write(json.dumps({key!r}))\n", encoding="utf-8")


def test_the_stage_key_is_recorded_from_the_storage_output(checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    storage_output(checkout, monkeypatch, KEY)
    BUCKETS[checkout].data_key = KEY
    wanted = {"data_key_arn": KEY, "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": "key"}
    for attempt in ("first", "second"):
        code, output = cutover(checkout, ["record", "key"], capsys)
        check(code == 0 and held(checkout) == wanted, f"the {attempt} record of the key: exit {code}: {output}: {held(checkout)}")
        check(json.loads((checkout / RECORD).read_text(encoding="utf-8")) == wanted, "the cache of the record")
    check((checkout / RECORD).stat().st_mode & 0o077 == 0, "the cache is owner only")


def test_there_is_no_ready_stage_and_no_readback_command(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    for arguments in (["record", "ready"], ["readback", "writers", "--object", "mlflow=mlflow/x"]):
        with pytest.raises(SystemExit) as refusal:
            cutover(checkout, arguments, capsys)
        check(refusal.value.code == 2, f"there is no {' '.join(arguments[:2])} command: {refusal.value.code}")
        capsys.readouterr()


def test_a_record_of_another_key_is_never_replaced(checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    storage_output(checkout, monkeypatch, OTHER_KEY)
    recorded(checkout, "key")
    code, output = cutover(checkout, ["record", "key"], capsys)
    check(code == 2 and held(checkout)["data_key_arn"] == KEY, f"the recorded key stays: exit {code}: {output}")


@pytest.mark.parametrize(
    "text",
    [
        "{",
        "[]",
        json.dumps({"stage": "key"}),
        json.dumps({"data_key_arn": KEY, "deployment": "0" * 64, "stage": "key"}),
        json.dumps({"data_key_arn": "alias/x", "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": "key"}),
        json.dumps({"data_key_arn": KEY, "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": "ready"}),
    ],
    ids=["not-json", "a-list", "missing-fields", "another-deployment", "not-a-key", "unknown-stage"],
)
def test_a_record_that_cannot_be_trusted_stops_the_check(checkout: Path, capsys: pytest.CaptureFixture[str], text: str) -> None:
    stored(checkout, text)
    code, output = cutover(checkout, ["check-apply", saved(checkout, enforcing())], capsys)
    check(code == 2 and "data key cutover record" in output, f"an untrusted record is a refusal: exit {code}: {output}")


# --- the targeted plan that creates the key on its own, before the logging migration ---

ADMIN = "example_admin"
ADMIN_ARN = f"arn:aws:sts::{ACCOUNT}:assumed-role/{ADMIN}/owner"
ROOT_ARN, USER_ARN, ADMIN_ROLE = f"arn:aws:iam::{ACCOUNT}:root", f"arn:aws:iam::{ACCOUNT}:user/example_project_dev", f"arn:aws:iam::{ACCOUNT}:role/{ADMIN}"
READER_ROLE, WRITER_ROLE = (f"arn:aws:iam::{ACCOUNT}:role/example_project_{name}_dev" for name in ("control_plane_task", "mlflow_task"))
VIA_S3 = {"StringEquals": {"kms:ViaService": "s3.us-west-2.amazonaws.com"}}
# Round 5: the roles that the key policy names once the roles are named, for example_project and dev with the committed delivery switches, written out here
# (not read from the committed role table infra/kms_key_roles.json that the guard renders from): the IAM state's output data_key_roles names exactly these.
# Each list is in the order that infra/kms.tf writes it: the lakehouse role, the roles of the table, then the delivery roles that are switched on.
COMMITTED_READERS = [
    f"arn:aws:iam::{ACCOUNT}:role/{name}"
    for name in (
        "healthcare_hai_prediction_lakehouse_reader",
        "example_project_control_plane_task_dev",
        "example_project_evidently_ui_task_dev",
        "example_project_host_code_fetch_task_dev",
        "example_project_postgres_restore_task_dev",
        "example_project_prometheus_restore_task_dev",
    )
]
COMMITTED_WRITERS = [
    f"arn:aws:iam::{ACCOUNT}:role/{name}"
    for name in (
        "healthcare_hai_prediction_lakehouse_writer",
        "example_project_airflow_launch_task_dev",
        "example_project_athena_reader_dev",
        "example_project_host_catalog_setup_task_dev",
        "example_project_job_drift_task_dev",
        "example_project_job_openmetadata_task_dev",
        "example_project_job_publisher_task_dev",
        "example_project_job_serve_task_dev",
        "example_project_job_train_task_dev",
        "example_project_job_try_writer_dev",
        "example_project_job_write_bronze_task_dev",
        "example_project_job_write_e2e_task_dev",
        "example_project_job_write_features_task_dev",
        "example_project_job_write_gold_task_dev",
        "example_project_job_write_silver_task_dev",
        "example_project_mlflow_task_dev",
        "example_project_model_api_task_dev",
        "example_project_polaris_task_dev",
        "example_project_postgres_backup_task_dev",
        "example_project_prometheus_history_task_dev",
        "example_project_gh_code_staging_dev",
    )
]
KEY_ROLES = [*COMMITTED_READERS, *COMMITTED_WRITERS]


def minus(roles: list[str], *left_out: str) -> list[str]:
    return [role for role in roles if role not in left_out]


def first_statements(user: str = USER_ARN, administrator: str = ADMIN_ROLE) -> list[dict[str, Any]]:
    """The statements of the first key policy as infra/kms.tf writes it with data_key_roles_named off: the root, the project user and the administrator, each
    with every action that infra/kms.tf gives it (written out here, not read from the key policy table that the guard renders from)."""
    return [
        {
            "Sid": "AccountRootAdministersTheKey",
            "Effect": "Allow",
            "Principal": {"AWS": ROOT_ARN},
            "Action": [
                "kms:Describe*",
                "kms:Get*",
                "kms:List*",
                "kms:PutKeyPolicy",
                "kms:Enable*",
                "kms:Disable*",
                "kms:UpdateAlias",
                "kms:CreateAlias",
                "kms:DeleteAlias",
                "kms:TagResource",
                "kms:UntagResource",
                "kms:ScheduleKeyDeletion",
                "kms:CancelKeyDeletion",
                "kms:EnableKeyRotation",
                "kms:DisableKeyRotation",
                "kms:GetKeyRotationStatus",
            ],
            "Resource": "*",
        },
        {
            "Sid": "KeyAdministration",
            "Effect": "Allow",
            "Principal": {"AWS": [user, administrator]},
            "Action": ["kms:DescribeKey", "kms:EnableKeyRotation", "kms:GetKeyPolicy", "kms:GetKeyRotationStatus", "kms:ListResourceTags", "kms:PutKeyPolicy"],
            "Resource": "*",
        },
        {
            "Sid": "KeyLifecycleByTheAdministrator",
            "Effect": "Allow",
            "Principal": {"AWS": [administrator]},
            "Action": [
                "kms:CancelKeyDeletion",
                "kms:CreateAlias",
                "kms:DeleteAlias",
                "kms:DisableKey",
                "kms:EnableKey",
                "kms:ScheduleKeyDeletion",
                "kms:TagResource",
                "kms:UntagResource",
                "kms:UpdateAlias",
            ],
            "Resource": "*",
        },
        {
            "Sid": "ProjectIdentitiesUseTheKeyForStateAndPlans",
            "Effect": "Allow",
            "Principal": {"AWS": [user, administrator]},
            "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
            "Resource": "*",
            "Condition": {"StringEquals": {"kms:ViaService": "s3.us-west-2.amazonaws.com", "kms:CallerAccount": ACCOUNT}},
        },
    ]


def role_statements(readers: list[str] | None = None, writers: list[str] | None = None) -> list[dict[str, Any]]:
    return [
        {
            "Sid": "ProjectRolesReadWithTheKey",
            "Effect": "Allow",
            "Principal": {"AWS": readers or COMMITTED_READERS},
            "Action": ["kms:Decrypt"],
            "Resource": "*",
            "Condition": VIA_S3,
        },
        {
            "Sid": "ProjectRolesWriteWithTheKey",
            "Effect": "Allow",
            "Principal": {"AWS": writers or COMMITTED_WRITERS},
            "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
            "Resource": "*",
            "Condition": VIA_S3,
        },
    ]


def key_policy_of(statements: list[dict[str, Any]]) -> str:
    return json.dumps({"Version": "2012-10-17", "Statement": statements})


FIRST_POLICY: str = key_policy_of(first_statements())
NAMED_POLICY: str = key_policy_of(first_statements() + role_statements())


SERVICE_ROLES = {
    "volume_role": ["ecs_host", "snapshots"],
    "log_role": ["airflow_launch_task", "job_execution", "serving_execution", "task_execution"],
    "alert_publisher_role": ["control_plane_task", "job_train_task", "job_write_bronze_task"],
    "parameter_reader_role": ["job_execution", "job_write_features_task", "mlflow_user_task", "serving_execution", "task_execution"],
    "parameter_writer_role": ["host_catalog_setup_task", "job_write_bronze_task", "openmetadata_host_task"],
}
SERVICE_NAMES = {kind: [f"example_project_{name}_dev" for name in names] for kind, names in SERVICE_ROLES.items()}
SERVICE_ARNS = {kind: [f"arn:aws:iam::{ACCOUNT}:role/{name}" for name in names] for kind, names in SERVICE_NAMES.items()}


def service_statements() -> list[dict[str, Any]]:
    def via(service: str) -> dict[str, Any]:
        return {"StringEquals": {"kms:ViaService": f"{service}.us-west-2.amazonaws.com", "kms:CallerAccount": ACCOUNT}}

    def grant(sid: str, principals: list[str], actions: list[str], condition: dict[str, Any], field: str = "AWS") -> dict[str, Any]:
        return {
            "Sid": sid,
            "Effect": "Allow",
            "Principal": {field: principals},
            "Resource": "*",
            "Action": actions,
            **({"Condition": condition} if condition else {}),
        }

    scaling = [f"arn:aws:iam::{ACCOUNT}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling"]
    volumes = [USER_ARN, *SERVICE_ARNS["volume_role"]]
    resource = {"Bool": {"kms:GrantIsForAWSResource": "true"}}
    use = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*"]
    logs = [*use, "kms:Describe*"]
    publish = ["kms:GenerateDataKey*", "kms:Decrypt"]
    return [
        grant("AutoScalingUsesTheKeyForHostVolumes", scaling, [*use, "kms:DescribeKey"], {}),
        grant("AutoScalingGrantsForHostVolumes", scaling, ["kms:CreateGrant"], resource),
        grant(
            "VolumeUsersUseTheKeyThroughEc2", volumes, ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKeyWithoutPlaintext", "kms:ReEncrypt*"], via("ec2")
        ),
        grant("VolumeUsersGrantThroughEc2", volumes, ["kms:CreateGrant"], {**resource, **via("ec2")}),
        grant("ProjectUserGrantsThroughEcr", [USER_ARN], ["kms:CreateGrant", "kms:DescribeKey"], via("ecr")),
        grant(
            "LogsServiceUsesTheKeyForProjectLogGroups",
            ["logs.us-west-2.amazonaws.com"],
            logs,
            {"ArnLike": {"kms:EncryptionContext:aws:logs:arn": f"arn:aws:logs:us-west-2:{ACCOUNT}:log-group:example_project_*_dev"}},
            "Service",
        ),
        grant("LogUsersUseTheKeyThroughLogs", [USER_ARN, *SERVICE_ARNS["log_role"]], logs, via("logs")),
        grant("AlertPublishersUseTheKeyThroughSns", [USER_ARN, *SERVICE_ARNS["alert_publisher_role"]], publish, via("sns")),
        grant(
            "BudgetsUsesTheKeyForBudgetAlerts",
            ["budgets.amazonaws.com"],
            publish,
            {"StringEquals": {"aws:SourceAccount": ACCOUNT}, "ArnLike": {"aws:SourceArn": f"arn:aws:budgets::{ACCOUNT}:*"}},
            "Service",
        ),
    ]


def parameter_statements() -> list[dict[str, Any]]:
    """The two statements of the stage parameters-named: the key through Parameter Store, only for the parameters in the project's folder."""
    condition = {
        "StringEquals": {"kms:ViaService": "ssm.us-west-2.amazonaws.com", "kms:CallerAccount": ACCOUNT},
        "ArnLike": {"kms:EncryptionContext:PARAMETER_ARN": f"arn:aws:ssm:us-west-2:{ACCOUNT}:parameter/example_project/*"},
    }
    return [
        {
            "Sid": sid,
            "Effect": "Allow",
            "Principal": {"AWS": principals},
            "Action": actions,
            "Resource": "*",
            "Condition": condition,
        }
        for sid, principals, actions in (
            ("ParameterReadersUseTheKeyThroughParameterStore", SERVICE_ARNS["parameter_reader_role"], ["kms:Decrypt"]),
            ("ParameterWritersUseTheKeyThroughParameterStore", [USER_ARN, *SERVICE_ARNS["parameter_writer_role"]], ["kms:Encrypt", "kms:Decrypt"]),
        )
    ]


SERVICES_POLICY = key_policy_of(first_statements() + role_statements() + service_statements())
NEWEST_POLICY = key_policy_of(first_statements() + role_statements() + service_statements() + parameter_statements())


def policy_with(change: Callable[[list[dict[str, Any]]], object], policy: str = NEWEST_POLICY) -> str:
    """The valid key policy ``policy`` with ``change`` made to its statements and nothing else changed."""
    statements: list[dict[str, Any]] = json.loads(policy)["Statement"]
    change(statements)
    return key_policy_of(statements)


def statement_of(statements: list[dict[str, Any]], sid: str) -> dict[str, Any]:
    return next(statement for statement in statements if statement["Sid"] == sid)


PLAN_RECORD = Path("plans/state_migration/data_key_plan.json")
KEY_ID = KEY.rsplit("/", 1)[1]
ALIAS_NAME = "alias/example_project_data_dev"
# The first key policy of the administrator's key apply: it names the account root, the project user and the administrator only.
KEY_POLICY = FIRST_POLICY
# The inputs of the deployment as the wrapper renders them for the key plan, and two inputs that the key plan leaves at their committed defaults.
KEY_INPUTS = {
    "aws_profile": "example_project_dev",
    "aws_region": "us-west-2",
    "data_bucket_name": BUCKET,
    "environment": "dev",
    "expected_account_id": ACCOUNT,
    "project_name": "example_project",
    "data_key_writes_required": False,
    "data_key_roles_named": False,
    "key_admin_profile": "example_admin",
    "terraform_state_enabled": True,
    "terraform_state_admin_principals": [READER],
}
DEFAULTS: dict[str, Any] = {
    "github_oidc_subject_prefix": None,
    "data_key_writes_required": True,
    "data_key_roles_named": True,
    "key_admin_profile": None,
    "mlflow_retention_enabled": False,
    "terraform_state_enabled": False,
    "terraform_state_admin_principals": [],
    "access_logging_enabled": False,
    "access_logging_reader_principals": [],
}


def key_fields(**changed: Any) -> dict[str, Any]:
    """The planned data key of infra/kms.tf, with the fields that ``terraform show -json`` writes for the AWS provider 6."""
    return {
        "bypass_policy_lockout_safety_check": False,
        "custom_key_store_id": None,
        "customer_master_key_spec": "SYMMETRIC_DEFAULT",
        "deletion_window_in_days": 30,
        "description": f"Encryption of every write to the {BUCKET} data bucket (example_project, dev). Existing versions stay SSE-S3.",
        "enable_key_rotation": True,
        "is_enabled": True,
        "key_usage": "ENCRYPT_DECRYPT",
        "multi_region": False,
        "policy": KEY_POLICY,
        "region": "us-west-2",
        "rotation_period_in_days": 365,
        "tags": None,
        "tags_all": {"Environment": "dev", "Project": "example_project"},
        "timeouts": None,
        "xks_key_id": None,
        **changed,
    }


def live_key(**changed: Any) -> dict[str, Any]:
    """The key as the state holds it once KMS created it."""
    return key_fields(**{"arn": KEY, "id": KEY_ID, "key_id": KEY_ID, "tags": {}, **changed})


def key_create() -> dict[str, Any]:
    unknown = {"arn": True, "id": True, "key_id": True, "tags_all": {}}
    return {"address": KEY_ADDRESS, "change": {"actions": ["create"], "before": None, "after": key_fields(), "after_unknown": unknown}}


def alias_create(target: str | None = None) -> dict[str, Any]:
    after = {"name": ALIAS_NAME, "region": "us-west-2", **({} if target is None else {"target_key_id": target})}
    unknown = {name: True for name in ("arn", "id", "name_prefix", "target_key_arn", *(("target_key_id",) if target is None else ()))}
    return {"address": ALIAS_ADDRESS, "change": {"actions": ["create"], "before": None, "after": after, "after_unknown": unknown}}


def key_update(**before: Any) -> dict[str, Any]:
    """The in-place update of a key whose create stopped at its rotation setting. ``before`` holds what the state says in place of the planned values."""
    old = {"enable_key_rotation": False, "rotation_period_in_days": None, **before}
    return {"address": KEY_ADDRESS, "change": {"actions": ["update"], "before": live_key(**old), "after": live_key(), "after_unknown": {"tags_all": {}}}}


def key_kept() -> dict[str, Any]:
    return {"address": KEY_ADDRESS, "change": {"actions": ["no-op"], "before": live_key(), "after": live_key(), "after_unknown": {}}}


def output_changes(arn: str | None = None) -> dict[str, Any]:
    """The two outputs of the key: the ARN is not known while the key is created, and known once the key exists."""
    known = {"after_unknown": True} if arn is None else {"after": arn, "after_unknown": False}
    return {
        "data_key_arn": {"actions": ["create"], "before": None, **known},
        "data_key_alias": {"actions": ["create"], "before": None, "after": ALIAS_NAME, "after_unknown": False},
    }


def key_document(entries: list[dict[str, Any]], outputs: dict[str, Any] | None = None, **inputs: Any) -> dict[str, Any]:
    """A saved key plan as the wrapper's render makes it. ``inputs`` change its variables."""
    return {
        "complete": False,
        "errored": False,
        "variables": {name: {"value": value} for name, value in {**DEFAULTS, **KEY_INPUTS, **inputs}.items()},
        "configuration": {
            "root_module": {"variables": {**{name: {} for name in KEY_INPUTS}, **{name: {"default": value} for name, value in DEFAULTS.items()}}}
        },
        "resource_changes": entries,
        "output_changes": output_changes() if outputs is None else outputs,
    }


def first_create() -> dict[str, Any]:
    return key_document([key_create(), alias_create()])


def recovery(key: dict[str, Any] | None = None) -> dict[str, Any]:
    return key_document([key_update() if key is None else key, alias_create(KEY_ID)], output_changes(KEY))


def edited(plan: dict[str, Any], address: str, **after: Any) -> dict[str, Any]:
    change_of(plan, address)["after"].update(after)
    return plan


def kept_output(plan: dict[str, Any]) -> dict[str, Any]:
    plan["output_changes"]["data_key_arn"] = {"actions": ["no-op"], "before": KEY, "after": KEY, "after_unknown": False}
    return plan


ACCEPTED_KEY_PLANS: dict[str, Callable[[], dict[str, Any]]] = {
    "the-first-create": first_create,
    "after-a-failed-rotation-setting": recovery,
    "after-a-failed-rotation-period": lambda: recovery(key_update(enable_key_rotation=True, rotation_period_in_days=90)),
    "after-a-failed-alias": lambda: kept_output(recovery(key_kept())),
}


@pytest.mark.parametrize("make", ACCEPTED_KEY_PLANS.values(), ids=ACCEPTED_KEY_PLANS)
def test_the_targeted_plan_of_the_key_passes(checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]]) -> None:
    recorded(checkout, "pre-key")
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, make())], capsys)
    check(code == 0 and "nothing else" in output, f"the key is created on its own: exit {code}: {output}")


@pytest.mark.parametrize(
    ("more", "named"),
    [
        ({"address": POLICY, "change": {"actions": ["update"]}}, "aws_s3_bucket_policy.tls update"),
        ({"address": LOGGING, "change": {"actions": ["create"]}}, "aws_s3_bucket_logging.data create"),
        ({"address": "aws_s3_bucket.data", "change": {"actions": ["forget"]}}, "aws_s3_bucket.data forget"),
        ({"address": "aws_s3_bucket.data", "previous_address": "aws_s3_bucket.old", "change": {"actions": ["no-op"]}}, "aws_s3_bucket.data: moved"),
        ({"address": "aws_s3_bucket.data", "change": {"actions": ["no-op"], "importing": {"id": "synthetic"}}}, "aws_s3_bucket.data: imported"),
        ({"address": "aws_kms_key.data[1]", "change": {"actions": ["create"]}}, "aws_kms_key.data create"),
    ],
    ids=["a-policy-change", "the-logging-setting", "a-forgotten-resource", "a-move", "an-import", "a-second-key"],
)
@pytest.mark.parametrize("make", [first_create, recovery], ids=["first-create", "recovery"])
def test_a_key_plan_with_another_resource_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]], more: dict[str, Any], named: str
) -> None:
    recorded(checkout, "pre-key")
    plan = make()
    plan["resource_changes"].append(more)
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, plan)], capsys)
    check(code == 2 and named in output, f"only the key and its alias: exit {code}: {output}")


def without(plan: dict[str, Any], address: str) -> dict[str, Any]:
    plan["resource_changes"] = [item for item in plan["resource_changes"] if item["address"] != address]
    return plan


def with_change(plan: dict[str, Any], address: str, **change: Any) -> dict[str, Any]:
    change_of(plan, address).update(change)
    return plan


def moved_entry(plan: dict[str, Any], address: str) -> dict[str, Any]:
    next(item for item in plan["resource_changes"] if item["address"] == address)["previous_address"] = "aws_kms_key.other"
    return plan


def with_output(plan: dict[str, Any], name: str, **change: Any) -> dict[str, Any]:
    plan["output_changes"].setdefault(name, {"actions": ["no-op"]}).update(change)
    return plan


REFUSED_KEY_PLANS: dict[str, tuple[Callable[[], dict[str, Any]], str]] = {
    # The reviewer's two plans: an alias with no key entry, and an alias beside a key update that turns the rotation off.
    "an-alias-without-a-key-entry": (lambda: without(recovery(), KEY_ADDRESS), "no existing data key"),
    "a-recovery-that-turns-the-rotation-off": (
        lambda: with_change(recovery(), KEY_ADDRESS, before=live_key(), after=live_key(enable_key_rotation=False)),
        "enable_key_rotation",
    ),
    "a-recovery-that-keeps-the-rotation-off": (lambda: edited(recovery(), KEY_ADDRESS, enable_key_rotation=False), "enable_key_rotation"),
    "a-recovery-with-another-rotation-period": (lambda: edited(recovery(), KEY_ADDRESS, rotation_period_in_days=90), "rotation_period_in_days"),
    "a-recovery-that-changes-the-key-policy": (lambda: edited(recovery(), KEY_ADDRESS, policy=json.dumps({"Statement": []})), "policy"),
    "a-recovery-that-changes-the-description": (lambda: recovery(key_update(description="another description")), "description"),
    "a-recovery-that-changes-the-deletion-window": (lambda: recovery(key_update(deletion_window_in_days=7)), "deletion_window_in_days"),
    "a-recovery-that-disables-the-key": (lambda: edited(recovery(), KEY_ADDRESS, is_enabled=False), "is_enabled"),
    "a-recovery-of-another-key": (lambda: edited(recovery(), KEY_ADDRESS, key_id="another"), "key_id"),
    "a-recovery-with-a-field-of-a-later-provider": (lambda: edited(recovery(), KEY_ADDRESS, a_new_field="a value"), "a_new_field"),
    "a-recovery-with-a-value-that-is-not-known": (lambda: with_change(recovery(), KEY_ADDRESS, after_unknown={"arn": True}), "not known"),
    "a-recovery-without-the-key-of-the-state": (lambda: with_change(recovery(), KEY_ADDRESS, before=None), "no existing data key"),
    "a-kept-key-without-rotation": (
        lambda: recovery(
            {"address": KEY_ADDRESS, "change": {"actions": ["no-op"], **{side: live_key(enable_key_rotation=False) for side in ("before", "after")}}}
        ),
        "enable_key_rotation",
    ),
    "an-alias-of-another-key": (lambda: edited(recovery(), ALIAS_ADDRESS, target_key_id="another"), "target_key_id"),
    "an-alias-of-a-key-that-is-not-known": (
        lambda: key_document([key_update(), alias_create()], output_changes(KEY)),
        "target_key_id",
    ),
    "another-alias-name": (lambda: edited(first_create(), ALIAS_ADDRESS, name="alias/other"), "name"),
    "a-first-create-without-rotation": (lambda: edited(first_create(), KEY_ADDRESS, enable_key_rotation=False), "enable_key_rotation"),
    "a-first-create-of-a-multi-region-key": (lambda: edited(first_create(), KEY_ADDRESS, multi_region=True), "multi_region"),
    "a-first-create-with-a-short-deletion-window": (lambda: edited(first_create(), KEY_ADDRESS, deletion_window_in_days=7), "deletion_window_in_days"),
    "a-first-create-without-the-lockout-check": (
        lambda: edited(first_create(), KEY_ADDRESS, bypass_policy_lockout_safety_check=True),
        "bypass_policy_lockout_safety_check",
    ),
    "a-first-create-whose-policy-is-not-known": (
        lambda: with_change(first_create(), KEY_ADDRESS, after_unknown={"arn": True, "id": True, "key_id": True, "policy": True}),
        "not known",
    ),
    "a-first-create-without-a-policy": (lambda: edited(first_create(), KEY_ADDRESS, policy=None), "policy"),
    "a-first-create-with-a-policy-that-is-no-document": (lambda: edited(first_create(), KEY_ADDRESS, policy="text"), "no key policy"),
    "a-first-create-with-a-policy-field-twice": (
        lambda: edited(first_create(), KEY_ADDRESS, policy=KEY_POLICY.replace('"Effect": "Allow"', '"Effect": "Deny", "Effect": "Allow"')),
        "no key policy",
    ),
    "a-replaced-key": (lambda: with_change(recovery(), KEY_ADDRESS, actions=["delete", "create"]), "aws_kms_key.data delete create"),
    "a-moved-key": (lambda: moved_entry(recovery(key_kept()), KEY_ADDRESS), "moved"),
    "a-moved-alias": (lambda: moved_entry(first_create(), ALIAS_ADDRESS), "moved"),
    "an-imported-key": (lambda: with_change(recovery(key_kept()), KEY_ADDRESS, importing={"id": "synthetic"}), "imported"),
    "a-key-update-without-the-alias": (lambda: without(recovery(), ALIAS_ADDRESS), "creates no alias"),
    "a-key-create-without-the-alias": (lambda: without(first_create(), ALIAS_ADDRESS), "creates no alias"),
    "a-key-update-beside-a-kept-alias": (lambda: with_change(recovery(), ALIAS_ADDRESS, actions=["no-op"]), "creates no alias"),
    "another-output": (lambda: with_output(first_create(), "bucket_name", actions=["update"]), "output.bucket_name update"),
    "an-updated-output": (lambda: with_output(first_create(), "data_key_arn", actions=["update"]), "output.data_key_arn update"),
    "an-output-that-names-another-key": (lambda: with_output(recovery(), "data_key_arn", after=OTHER_KEY), "output.data_key_arn"),
    "an-output-that-names-another-alias": (lambda: with_output(first_create(), "data_key_alias", after="alias/other"), "output.data_key_alias"),
    "a-plan-without-the-outputs": (lambda: key_document([key_create(), alias_create()], {}), "output.data_key_arn"),
}


@pytest.mark.parametrize("name", REFUSED_KEY_PLANS)
def test_the_review_of_a_key_plan_compares_every_field(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    recorded(checkout, "pre-key")
    make, named = REFUSED_KEY_PLANS[name]
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, make())], capsys)
    check(code == 2 and named in output, f"only the key of infra/kms.tf and its alias: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


# --- finding 3: the backend step of the cutover as the guide gives it ---


def test_the_guide_gives_a_backend_invocation_that_each_stack_accepts(checkout: Path) -> None:
    from scripts.infrastructure import state_migration

    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    section = text[text.index("## Data key cutover") :]
    step = section[section.index("\n4. **The backends**") : section.index("\n5. **The writers**")]
    commands = re.findall(r"state_migration (backend --stack [^`\n]+)", step)
    accepted = set()
    for command in commands:
        arguments = shlex.split(command)
        stacks = sorted(state_migration.STACKS) if "<stack>" not in arguments else [name for name in state_migration.STACKS if name != "iam"]
        for stack in stacks:
            concrete = [stack if argument == "<stack>" else argument for argument in arguments]
            if "<stack>" not in arguments and concrete[concrete.index("--stack") + 1] != stack:
                continue
            parsed = state_migration.parse(concrete)
            try:
                state_migration.load_settings(checkout, parsed.stack)
            except state_migration.Stopped as stop:
                raise AssertionError(f"the guide's invocation for {stack} is refused: {command}: {stop.line}") from None
            accepted.add(stack)
    check(accepted == set(state_migration.STACKS), f"the guide gives an invocation for every stack: missing {sorted(set(state_migration.STACKS) - accepted)}")


def test_the_guide_upgrades_a_moved_deployment_without_a_second_state_move() -> None:
    from infra.iam.scripts import manage_policies

    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    cutover_steps = text[text.index("## Data key cutover") : text.index("## Service encryption")]
    section = text[text.index("## Service encryption") : text.index("### CloudWatch Logs")]
    steps = re.findall(r"^\d+\. .+$", section, re.MULTILINE)
    commands = [command for step in steps for command in re.findall(r"`([^`]*(?:scripts/|-m )[^`]+)`", step)]
    check(not [command for command in commands if "state_migration" in command], f"a finished state move is not repeated: {commands}")
    policies = [shlex.split(command.partition("manage_policies ")[2]) for command in commands if "manage_policies" in command]
    parsed = [manage_policies.build_parser().parse_args(arguments) for arguments in policies]
    check([(given.action, bool(given.data_key_arn), bool(given.digest)) for given in parsed] == [("plan", True, False), ("apply", True, True)], f"{policies}")
    confirmed = f"{manage_policies.CONFIRMATION_VARIABLE}={manage_policies.CONFIRMATION} "
    check([command.startswith(confirmed) for command in commands if "manage_policies" in command] == [False, True], "only the apply takes the confirmation")
    others = [command for command in commands if "manage_policies" not in command]
    wanted = ("render_policy --boundary", "--iam", "--iam", "plan -target=aws_kms_key.data", "review-key-policy", "apply-key-policy", "record parameters-named")
    check(len(others) == len(wanted) and all(words in command for words, command in zip(wanted, others, strict=True)), f"the order of the steps: {others}")
    check(all(f"`{command}`" in cutover_steps for command in others), f"each other command is the one of the cutover steps: {others}")


def test_the_order_of_a_new_account_gives_the_key_commands_of_the_cutover_steps() -> None:
    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    cutover = text[text.index("## Data key cutover") : text.index("## Service encryption")]
    first_step = cutover[cutover.index("\n1. **The key**") : cutover.index("\n2. ")]
    order = text[text.index("### Order of a new account") : text.index("## Data key cutover")]
    step = order[order.index("\n4. **Plan and review the key**") : order.index("\n5. **Create the key**")]
    commands = [command.strip() for command in re.findall(r"```sh\n(.*?)```", step, re.DOTALL)]
    wanted = ("plan -target=aws_kms_key.data", "review-key <the saved plan>")
    check(
        len(commands) == len(wanted) and all(words in command for words, command in zip(wanted, commands, strict=True)), f"the commands of step 4: {commands}"
    )
    check(all(f"`{command}`" in first_step for command in commands), f"each command is the one of cutover step 1: {commands}")


def test_the_guide_lists_every_stage_and_records_the_newest_after_the_key_policy_update() -> None:
    from scripts.infrastructure import data_key_cutover

    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    cutover_steps = text[text.index("## Data key cutover") : text.index("## Service encryption")]
    rows = re.findall(r"^\| `([a-z-]+)` \|", cutover_steps, re.MULTILINE)
    check(tuple(rows) == data_key_cutover.STAGES, f"the table has one row for each stage, in order: {rows}")
    records = re.findall(r"data_key_cutover record ([a-z-]+)`", text)
    check(records.count(data_key_cutover.STAGES[-1]) == 2, f"both places that apply the key policy update record its stage: {records}")
    check("services-named" not in records, f"no step records a stage that this checkout's key policy update passes: {records}")


def test_the_guide_moves_the_secrets_and_takes_them_back_with_commands_that_the_module_accepts() -> None:
    from scripts.infrastructure import secret_metadata_apply

    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    section = text.split("\n### Parameter Store\n", 1)[1].split("\n### ", 1)[0]
    confirmed = f"{secret_metadata_apply.CONFIRM_VARIABLE}={secret_metadata_apply.CONFIRM_VALUE} "
    module = ".venv/bin/python -m scripts.infrastructure.secret_metadata_apply "
    commands = [command for command in re.findall(r"`([^`]+)`", section) if module in command]
    given = [secret_metadata_apply.command_line().parse_args(shlex.split(command.partition(module)[2])) for command in commands]
    steps = [(item.command, item.aws_managed_key, bool(item.digest)) for item in given]
    move = [("init", False, False), ("plan", False, False), ("apply", False, True), ("verify", False, False)]
    back = [("plan", True, False), ("apply", True, True), ("verify", True, False)]
    check(steps == [*move, *back], f"the move and the way back, each planned, applied and verified: {steps}")
    check([command.startswith(confirmed) for command in commands] == [item.command == "apply" for item in given], "only an apply takes the confirmation")
    order = [
        section.find(words)
        for words in ("steps 1 to 5", "host_session stop", "secret_metadata_apply plan", "secret_metadata_apply verify", "host_session start")
    ]
    check(-1 not in order and order == sorted(order), f"the key policy, the host off, the move, its check and the start: {order}")
    check("keep every entry that `data_key_services` already has" in section, "the repeated IAM step keeps the services that are on the key")
    managed = data_key.MANAGED_KEY
    check(
        section.count(f"export {data_key.VARIABLE}={managed}") == 2 and f"`key_id` is `{managed}` in this plan" in section, "the AWS managed key by its alias"
    )


# --- round 8, item 1: a storage apply is classified by the content of its saved plan, and the guard of each class runs whatever options are passed ---


def apply_check(root: Path, plan: dict[str, Any], capsys: pytest.CaptureFixture[str], reader: str | None = None) -> tuple[int, str]:
    options = [] if reader is None else ["--access-logging", reader]
    return cutover(root, ["check-apply", *options, saved(root, plan)], capsys)


FIRST_CREATES = (
    "aws_s3_bucket.data",
    "aws_s3_bucket_lifecycle_configuration.data",
    "aws_s3_bucket_ownership_controls.data",
    "aws_s3_bucket_policy.tls",
    "aws_s3_bucket_public_access_block.data",
    "aws_s3_bucket_server_side_encryption_configuration.data",
    "aws_s3_bucket_versioning.data",
)
BUCKET_ADDRESS, BLOCK, VERSIONING = FIRST_CREATES[0], FIRST_CREATES[4], FIRST_CREATES[6]
# The bucket and the account of another deployment.
OTHER_BUCKET, OTHER_ACCOUNT = "example-other-data", "2" * 12
# The inputs that the render of the first storage apply writes for the deployment of the checkout, written out here and not read from the renderer.
FIRST_INPUTS = {
    "aws_profile": "example_project_dev",
    "aws_region": "us-west-2",
    "data_bucket_name": BUCKET,
    "data_key_enabled": False,
    "data_key_writes_required": False,
    "environment": "dev",
    "expected_account_id": ACCOUNT,
    "key_admin_profile": None,
    "project_name": "example_project",
}
# What every refusal of the option says beside what it found.
ONLY_FROM_NOTHING = ("works only from nothing", "Nothing was applied", "docs/terraform_state_migration.md")
Edit = Callable[[dict[str, Any]], object]


def first_storage(edit: Edit | None = None) -> dict[str, Any]:
    """The plan that the wrapper makes for the first storage apply of an empty account, in the form of Terraform 1.16: a create of each of the seven resources
    and of each output that has a value. An output of the data key has none before and none after, which Terraform names no-op. ``edit`` changes the plan."""
    plan = {
        "complete": True,
        "errored": False,
        "variables": {name: {"value": value} for name, value in FIRST_INPUTS.items()} | {"terraform_state_enabled": {"value": False}},
        "resource_changes": [{"address": address, "change": {"actions": ["create"]}} for address in FIRST_CREATES],
        "output_changes": {name: {"actions": ["create"]} for name in ("bucket_name", "dataset_prefixes", "collection_prefixes")}
        | {name: {"actions": ["no-op"]} for name in ("data_key_arn", "data_key_alias")},
        "configuration": {"root_module": {"variables": {"terraform_state_enabled": {"default": False}}}},
    }
    if edit is not None:
        edit(plan)
    return plan


def actions_of(address: str, *actions: str) -> Edit:
    return lambda plan: change_of(plan, address).update(actions=list(actions))


def another_entry(address: str, *actions: str, **fields: str) -> Edit:
    return lambda plan: plan["resource_changes"].append({"address": address, "change": {"actions": list(actions)}, **fields})


def without_entry(address: str) -> Edit:
    return lambda plan: plan.update(resource_changes=[item for item in plan["resource_changes"] if item["address"] != address])


def output_actions(name: str, *actions: str) -> Edit:
    return lambda plan: plan["output_changes"].update({name: {"actions": list(actions)}})


def input_value(name: str, value: object) -> Edit:
    return lambda plan: plan["variables"].update({name: {"value": value}})


def administrator_by_default(plan: dict[str, Any]) -> None:
    """A checkout whose own default of ``key_admin_profile`` names an administrator: the plan holds that default, and the provider would sign with it."""
    plan["variables"]["key_admin_profile"] = {"value": ADMIN}
    plan["configuration"]["root_module"]["variables"]["key_admin_profile"] = {"default": ADMIN}


# Each plan: what is changed in the plan of the seven creates and the words of the refusal (None for the plan that passes). A resource that the plan leaves as
# it is, updates, replaces or deletes was there before, and so was an output that it updates or deletes: the option does not start from nothing.
FIRST_PLANS: dict[str, tuple[Edit | None, str | None]] = {
    "the-seven-creates": (None, None),
    "a-setting-that-is-there-already": (actions_of(VERSIONING, "no-op"), f"{VERSIONING} no-op"),
    "a-bucket-that-is-there-already": (actions_of(BUCKET_ADDRESS, "no-op"), "aws_s3_bucket.data no-op"),
    "an-update-of-the-bucket": (actions_of(BUCKET_ADDRESS, "update"), "aws_s3_bucket.data update"),
    "a-replacement": (actions_of(VERSIONING, "delete", "create"), f"{VERSIONING} delete create"),
    "a-delete": (actions_of(BLOCK, "delete"), f"{BLOCK} delete"),
    "a-resource-that-no-file-declares": (another_entry("aws_kms_key.data[0]", "delete"), "aws_kms_key.data[0] delete"),
    "an-earlier-object-of-a-resource": (another_entry(VERSIONING, "delete", deposed="00000001"), f"{VERSIONING} delete"),
    "the-data-key": (another_entry("aws_kms_key.data[0]", "create"), "aws_kms_key.data[0] create"),
    "the-access-logging": (another_entry("aws_s3_bucket_logging.data[0]", "create"), "aws_s3_bucket_logging.data[0] create"),
    "a-data-source": (another_entry("data.aws_caller_identity.current", "read"), "data.aws_caller_identity.current read"),
    "a-missing-resource": (without_entry(BLOCK), f"no {BLOCK} create"),
    "a-resource-twice": (another_entry(BLOCK, "create"), f"{BLOCK} create twice"),
    "an-output-that-changes": (output_actions("bucket_name", "update"), "output bucket_name update"),
    "an-output-that-no-file-declares": (output_actions("other", "delete"), "output other delete"),
    "an-administrator-profile-by-default": (administrator_by_default, "inputs differ"),
    "an-administrator-profile": (input_value("key_admin_profile", ADMIN), "inputs differ"),
    "a-data-key": (input_value("data_key_enabled", True), "inputs differ"),
    "another-region": (input_value("aws_region", "us-east-1"), "inputs differ"),
    "another-account": (input_value("expected_account_id", OTHER_ACCOUNT), "inputs differ"),
    "another-bucket": (input_value("data_bucket_name", OTHER_BUCKET), "inputs differ"),
    "an-input-that-is-not-its-default": (input_value("terraform_state_enabled", True), "terraform_state_enabled is not its committed default"),
    "a-plan-that-failed": (lambda plan: plan.update(errored=True), "complete, successful"),
}


def first_account(root: Path, monkeypatch: pytest.MonkeyPatch) -> StateBucket:
    """The checkout of a new account: it holds no record of a deployment, and the account holds no bucket with the name of ``.env``."""
    shutil.rmtree(root / "plans", ignore_errors=True)
    monkeypatch.delenv("TF_WORKSPACE", raising=False)
    monkeypatch.delenv("TF_DATA_DIR", raising=False)
    bucket = BUCKETS[root]
    bucket.name = OTHER_BUCKET
    return bucket


def first_render(root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], plan: dict[str, Any] | None = None) -> tuple[int, str]:
    """The render of the first storage apply as the wrapper runs it: before the plan, and with the plan that the wrapper made (``plan``)."""
    from scripts.infrastructure import render_project_config as renderer

    checked = [] if plan is None else ["--check-plan", saved(root, plan)]
    monkeypatch.setattr(renderer, "REPO_ROOT", root)
    monkeypatch.setattr(sys, "argv", ["render_project_config", "--stack", "storage", "--new-account", "--verify-identity", *checked])
    code = 0
    try:
        renderer.main()
    except SystemExit as stopped:
        code = int(stopped.code or 0)
    captured = capsys.readouterr()
    return code, captured.out + captured.err


@pytest.mark.parametrize("name", FIRST_PLANS)
def test_the_first_storage_apply_of_a_new_account_takes_only_the_plan_of_the_seven_creates(
    checkout: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: str
) -> None:
    edit, refusal = FIRST_PLANS[name]
    first_account(checkout, monkeypatch)
    code, output = first_render(checkout, monkeypatch, capsys, first_storage(edit))
    if refusal is None:
        check(code == 0, f"{name} passes: exit {code}: {output}")
        return
    check(code == 2 and refusal in output, f"{name} is refused by name: exit {code}: {output}")
    check(ADMIN not in output and OTHER_BUCKET not in output and OTHER_ACCOUNT not in output, f"{name}: the refusal echoes no value of the plan: {output}")
    check(
        "inputs differ" in refusal or "default" in refusal or "successful" in refusal or "a clean checkout of a released commit" in output,
        f"{name}: the way on: {output}",
    )


def test_the_render_of_the_first_storage_apply_writes_no_key_and_no_administrator(
    checkout: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Terraform takes a null from the inputs file over a default (seen with Terraform 1.16), so the project profile signs whatever a default says."""
    first_account(checkout, monkeypatch)
    code, output = first_render(checkout, monkeypatch, capsys)
    written = json.loads((checkout / "infra/deployment.auto.tfvars.json").read_text(encoding="utf-8"))
    check(code == 0 and written == FIRST_INPUTS, f"the inputs of the first storage apply: exit {code}: {sorted(written)}: {output}")


def state_file(text: str) -> Callable[[Path, StateBucket, pytest.MonkeyPatch], object]:
    return lambda root, bucket, monkeypatch: (root / "infra/terraform.tfstate").write_text(text, encoding="utf-8")


def absent_answer(status: int, code: str) -> Callable[[Path, StateBucket, pytest.MonkeyPatch], object]:
    def answer(root: Path, bucket: StateBucket, monkeypatch: pytest.MonkeyPatch) -> None:
        bucket.faults.absent = (status, code)

    return answer


def bucket_there(policy: dict[str, Any] | None = None, denied: bool = False) -> Callable[[Path, StateBucket, pytest.MonkeyPatch], object]:
    def there(root: Path, bucket: StateBucket, monkeypatch: pytest.MonkeyPatch) -> None:
        bucket.name, bucket.policy, bucket.faults.deny_all = BUCKET, policy, denied

    return there


# The bucket policy that the first storage apply writes.
TRANSPORT_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "DenyInsecureTransport",
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:*",
            "Resource": [f"arn:aws:s3:::{BUCKET}", f"arn:aws:s3:::{BUCKET}/*"],
            "Condition": {"Bool": {"aws:SecureTransport": "false"}},
        }
    ],
}
TAINTED_BUCKET = {"mode": "managed", "type": "aws_s3_bucket", "name": "data", "instances": [{"status": "tainted", "attributes": {"id": BUCKET}}]}
# What is there when the option runs, and the words that name it in the refusal. A first apply that stopped leaves the state file, which holds the bucket as
# tainted when its create failed part way. A bucket that S3 does not answer for with 404 NoSuchBucket may exist, in this account or in another one.
NOT_NOTHING: dict[str, tuple[Callable[[Path, StateBucket, pytest.MonkeyPatch], object], str]] = {
    "a-state-with-a-tainted-bucket": (state_file(json.dumps({"version": 4, "resources": [TAINTED_BUCKET], "outputs": {}})), "infra/terraform.tfstate"),
    "a-state-with-an-old-output": (
        state_file(json.dumps({"version": 4, "resources": [], "outputs": {"bucket_name": {"value": BUCKET, "type": "string"}}})),
        "infra/terraform.tfstate",
    ),
    "a-state-without-a-resource": (state_file(json.dumps({"version": 4, "resources": [], "outputs": {}})), "infra/terraform.tfstate"),
    "an-empty-state-file": (state_file(""), "infra/terraform.tfstate"),
    "a-bucket-that-is-there-and-empty": (bucket_there(), "S3 shows the bucket of .env"),
    "a-bucket-with-a-policy": (bucket_there(TRANSPORT_POLICY), "S3 shows the bucket of .env"),
    "a-bucket-of-another-account": (bucket_there(denied=True), "AccessDenied"),
    "an-answer-with-another-code": (absent_answer(404, "NotFound"), "HTTP status 404"),
    "a-busy-service": (absent_answer(503, "SlowDown"), "HTTP status 503"),
    "the-code-of-a-missing-bucket-with-another-status": (absent_answer(500, "NoSuchBucket"), "HTTP status 500"),
    "no-answer": (lambda root, bucket, monkeypatch: monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:1"), "S3 gave no answer"),
}


@pytest.mark.parametrize("planned", [False, True])
@pytest.mark.parametrize("name", NOT_NOTHING)
def test_the_first_storage_apply_works_only_from_nothing(
    checkout: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: str, planned: bool
) -> None:
    """The render before the plan and the one with the plan of the seven creates each refuse a state file, whatever it holds, and every answer of S3 but the
    one that the bucket does not exist. The refusal names what was found and its own way on, and it writes no input."""
    prepare, found = NOT_NOTHING[name]
    prepare(checkout, first_account(checkout, monkeypatch), monkeypatch)
    code, output = first_render(checkout, monkeypatch, capsys, first_storage() if planned else None)
    check(code == 2 and found in output, f"{name} is refused by name: exit {code}: {output}")
    way_on = "go on with a plan with --before-data-key" if found == "infra/terraform.tfstate" else "take the owner order"
    named = all(words in output for words in (*ONLY_FROM_NOTHING, way_on, "way back after a first apply that stopped"))
    check(named, f"{name}: the refusal says where the option works and names its own way on: {output}")
    check(BUCKET not in output and ACCOUNT not in output, f"{name}: the refusal echoes no value of .env: {output}")
    check(not (checkout / "infra/deployment.auto.tfvars.json").exists(), f"{name}: the refusal writes no input")


def only_logging_setting(actions: list[str]) -> dict[str, Any]:
    return document({LOGGING: actions, POLICY: ["no-op"], LIFECYCLE: ["no-op"]}, required=True)


def only_log_statements() -> dict[str, Any]:
    return document({LOGGING: ["no-op"], POLICY: ["update"], LIFECYCLE: ["no-op"]}, required=True)


def only_log_rules() -> dict[str, Any]:
    return document({LOGGING: ["no-op"], POLICY: ["no-op"], LIFECYCLE: ["update"]}, required=True)


def moved_logging_setting() -> dict[str, Any]:
    plan = document({LOGGING: ["no-op"]}, required=True)
    plan["resource_changes"][0]["previous_address"] = "aws_s3_bucket_logging.old[0]"
    return plan


def unknown_policy_update() -> dict[str, Any]:
    plan = document({POLICY: ["update"]})
    change_of(plan, POLICY).update(after={"bucket": BUCKET}, after_unknown={"policy": True})
    return plan


LOGGING_PLANS: dict[str, Callable[[], dict[str, Any]]] = {
    "the-reviewed-migration": lambda: document(MOVE),
    "the-logging-setting-alone": lambda: only_logging_setting(["update"]),
    "the-log-statements-alone": only_log_statements,
    "the-log-rules-alone": only_log_rules,
    "a-moved-logging-setting": moved_logging_setting,
    "a-destroyed-old-logging-bucket": lambda: document({"aws_s3_bucket.logs[0]": ["delete"]}),
    "a-policy-that-is-not-known": unknown_policy_update,
}


@pytest.mark.parametrize("make", LOGGING_PLANS.values(), ids=LOGGING_PLANS)
def test_a_logging_apply_without_the_logging_option_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]]) -> None:
    recorded(checkout, "key")
    code, output = apply_check(checkout, make(), capsys)
    check(code == 2 and "--access-logging" in output, f"a plan that changes the logging needs the logging guard: exit {code}: {output}")


def test_the_reviewed_logging_apply_passes_with_the_option(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    code, output = apply_check(checkout, document(MOVE), capsys, READER)
    check(code == 0, f"the approved migration applies: exit {code}: {output}")


@pytest.mark.parametrize("stage", [None, "pre-key"], ids=["no-record", "pre-key"])
def test_a_logging_apply_with_the_option_is_refused_outside_the_stage_key(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str | None) -> None:
    recorded(checkout, stage)
    code, output = apply_check(checkout, document(MOVE), capsys, READER)
    check(code == 2 and "stage" in output, f"the recorded stage decides: exit {code}: {output}")


@pytest.mark.parametrize(
    "actions",
    [KEY_CREATES, {ALIAS_ADDRESS: ["create"]}, {KEY_ADDRESS: ["delete", "create"]}],
    ids=["key-and-alias", "the-alias-alone", "a-replaced-key"],
)
@pytest.mark.parametrize("reader", [None, READER], ids=["no-option", "logging-option"])
def test_a_storage_apply_that_creates_the_key_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], actions: dict[str, list[str]], reader: str | None
) -> None:
    recorded(checkout, "key")
    code, output = apply_check(checkout, document(actions, required=True), capsys, reader)
    check(code == 2 and "apply-key" in output, f"the key is created only by its own entry point: exit {code}: {output}")


@pytest.mark.parametrize(
    "entry",
    [
        {"address": "aws_s3_bucket_versioning.data", "change": {"actions": ["update"]}},
    ],
    ids=["another-resource"],
)
def test_a_storage_apply_of_another_class_needs_no_stage_and_no_option(checkout: Path, capsys: pytest.CaptureFixture[str], entry: dict[str, Any]) -> None:
    recorded(checkout, None)
    plan = document({}, required=True)
    plan["resource_changes"].append(entry)
    code, output = apply_check(checkout, plan, capsys)
    check(code == 0, f"nothing guarded is changed: exit {code}: {output}")


@pytest.mark.parametrize(
    "change",
    [
        {"before": live_key(), "after": live_key(enable_key_rotation=False), "after_unknown": {}},
        {"before": live_key(), "after": live_key(is_enabled=False), "after_unknown": {}},
        {"before": live_key(policy="{}"), "after": live_key(deletion_window_in_days=7), "after_unknown": {}},
        {"before": live_key(policy="{}"), "after": live_key(), "after_unknown": {"key_id": True}},
        {},
    ],
    ids=["rotation-off", "a-disabled-key", "a-policy-and-a-deletion-window", "a-value-that-is-not-known", "no-values"],
)
def test_a_storage_apply_that_changes_more_of_the_key_than_its_policy_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], change: dict[str, Any]
) -> None:
    recorded(checkout, "key")
    plan = document({}, required=True)
    plan["resource_changes"].append({"address": KEY_ADDRESS, "change": {"actions": ["update"], **change}})
    code, output = apply_check(checkout, plan, capsys)
    check(code == 2 and "key policy" in output, f"a later apply changes only the key policy: exit {code}: {output}")


SETTING_FIELDS: dict[str, dict[str, Any]] = {
    "a-partitioned-object-key-format": {"target_object_key_format": [{"partitioned_prefix": [{"partition_date_source": "EventTime"}], "simple_prefix": []}]},
    "a-simple-object-key-format": {"target_object_key_format": [{"partitioned_prefix": [], "simple_prefix": [{}]}]},
    "a-target-grant": {"target_grant": [{"grantee": [{"type": "Group", "uri": "http://acs.amazonaws.com/groups/global/AllUsers"}], "permission": "READ"}]},
    "an-expected-bucket-owner": {"expected_bucket_owner": "999999999999"},
    "another-region": {"region": "eu-central-1"},
    "a-field-of-a-later-provider": {"a_new_field": "a value"},
}


@pytest.mark.parametrize("action", ["update", "create"])
@pytest.mark.parametrize("extra", SETTING_FIELDS.values(), ids=SETTING_FIELDS)
def test_a_logging_plan_with_an_extra_logging_field_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], action: str, extra: dict[str, Any]) -> None:
    recorded(checkout, "key")
    plan = document({**MOVE, LOGGING: [action]})
    change_of(plan, LOGGING)["after"].update(extra)
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "logging setting" in output, f"the whole logging change is compared: exit {code}: {output}")


@pytest.mark.parametrize("name", ["target_object_key_format", "target_grant"])
def test_a_logging_plan_that_drops_a_field_of_the_logging_setting_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    recorded(checkout, "key")
    plan = document(MOVE)
    change_of(plan, LOGGING)["before"].update(SETTING_FIELDS["a-simple-object-key-format" if name == "target_object_key_format" else "a-target-grant"])
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "logging setting" in output, f"a field that the update removes is a change: exit {code}: {output}")


@pytest.mark.parametrize("action", ["update", "create"])
def test_a_logging_plan_with_a_logging_value_that_is_not_known_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], action: str) -> None:
    recorded(checkout, "key")
    plan = document({**MOVE, LOGGING: [action]})
    change_of(plan, LOGGING)["after_unknown"] = {"target_object_key_format": True}
    code, output = check_logging_plan(checkout, plan, capsys)
    check(code == 2 and "logging setting" in output, f"a value that is not known cannot be compared: exit {code}: {output}")


# --- round 8, item 2: the key apply has its own entry point, which applies only the reviewed file ---


def applying_terraform(root: Path) -> None:
    """A terraform on PATH that prints the saved plan for show and keeps a copy of the bytes of the plan file it is told to apply."""
    stand_in = root / "tools" / "terraform"
    log = root / "applied"
    log.mkdir(exist_ok=True)
    stand_in.write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
        "arguments = sys.argv[1:]\n"
        "data = Path(arguments[-1]).read_bytes()\n"
        "if 'apply' in arguments:\n"
        f"    folder = Path({str(log)!r})\n"
        "    (folder / f'{len(list(folder.iterdir()))}.plan').write_bytes(data)\n"
        "else:\n"
        "    sys.stdout.write(data.decode('utf-8'))\n",
        encoding="utf-8",
    )
    stand_in.chmod(0o700)


def applied(root: Path) -> list[bytes]:
    return [path.read_bytes() for path in sorted((root / "applied").iterdir())]


def test_the_key_apply_applies_exactly_the_reviewed_file(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    applying_terraform(checkout)
    path = saved(checkout, first_create())
    code, output = cutover(checkout, ["check-key-plan", path], capsys)
    digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
    check(code == 0 and digest in output, f"the review prints the digest of the file: exit {code}: {output}")
    code, output = cutover(checkout, ["apply-key", path], capsys)
    check(code == 0 and applied(checkout) == [Path(path).read_bytes()], f"the reviewed bytes are applied once: exit {code}: {output}")


def shown_policy(output: str) -> Any:
    """The key policy that the review printed: the JSON document after its heading."""
    _, _, text = output.partition("key policy of the saved plan:\n")
    return json.JSONDecoder().raw_decode(text)[0] if text else None


def key_plan_with(policy: dict[str, Any], make: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """The key plan with ``policy`` as the key policy on every side that holds one."""
    plan = make()
    change = change_of(plan, KEY_ADDRESS)
    for side in ("before", "after"):
        if change[side] is not None:
            change[side]["policy"] = json.dumps(policy)
    return plan


# A first key policy with other bytes that the guard still admits (design 4): the same statements in their closed form, written with the root's principal
# as a one-element list, the condition values as one-element lists and the fields of each statement in reverse order.
ANOTHER_POLICY = {
    "Statement": [
        dict(
            reversed(
                {
                    **statement,
                    "Principal": {"AWS": [statement["Principal"]["AWS"]] if isinstance(statement["Principal"]["AWS"], str) else statement["Principal"]["AWS"]},
                    **(
                        {"Condition": {"StringEquals": {name: [value] for name, value in statement["Condition"]["StringEquals"].items()}}}
                        if "Condition" in statement
                        else {}
                    ),
                }.items()
            )
        )
        for statement in first_statements()
    ],
    "Version": "2012-10-17",
}


@pytest.mark.parametrize("make", [first_create, recovery], ids=["first-create", "recovery"])
@pytest.mark.parametrize("policy", [json.loads(KEY_POLICY), ANOTHER_POLICY], ids=["the-intended-policy", "another-policy"])
def test_the_review_prints_the_key_policy_of_the_plan(
    checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]], policy: dict[str, Any]
) -> None:
    recorded(checkout, "pre-key")
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, key_plan_with(policy, make))], capsys)
    check(code == 0 and shown_policy(output) == policy, f"the owner reads the policy of this plan: exit {code}: {output}")
    check(output.index("key policy of the saved plan:") < output.index("reviewed, sha256"), "the policy comes before the recorded review")


def test_the_review_prints_the_policy_of_the_bytes_it_records(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    path = saved(checkout, first_create())
    reviewed = Path(path).read_bytes()
    later = json.dumps(key_plan_with(ANOTHER_POLICY, first_create))
    reads = checkout / "reads.log"
    # Each read of a saved plan replaces the file that was read and the owner's file with a plan of another policy, so a second read shows that one.
    (checkout / "tools" / "terraform").write_text(
        f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\nplan = Path(sys.argv[-1])\nsys.stdout.write(plan.read_text(encoding='utf-8'))\n"
        f"with open({str(reads)!r}, 'a') as log:\n    log.write('read\\n')\n"
        f"for path in (plan, Path({path!r})):\n    path.write_text({later!r}, encoding='utf-8')\n",
        encoding="utf-8",
    )
    code, output = cutover(checkout, ["check-key-plan", path], capsys)
    recorded_digest = json.loads((checkout / PLAN_RECORD).read_text(encoding="utf-8"))["sha256"]
    check(code == 0 and shown_policy(output) == json.loads(KEY_POLICY), f"the policy of the inspected bytes is printed: exit {code}: {output}")
    check(recorded_digest == hashlib.sha256(reviewed).hexdigest(), "the digest covers the same bytes")
    check(reads.read_text(encoding="utf-8").splitlines() == ["read"], "the plan is read once")


def test_a_review_that_cannot_print_the_key_policy_records_nothing(checkout: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.infrastructure import data_key_cutover

    recorded(checkout, "pre-key")
    read_end, write_end = os.pipe()
    os.close(read_end)
    # Unbuffered below the text layer, so nothing is left to write when the pipe is closed.
    closed = os.fdopen(write_end, "w", encoding="utf-8")
    monkeypatch.setattr(sys, "stdout", closed)
    with pytest.raises(BrokenPipeError):
        data_key_cutover.main(["--root", str(checkout), "check-key-plan", "--admin-profile", ADMIN, saved(checkout, first_create())])
    monkeypatch.undo()
    check(not (checkout / PLAN_RECORD).exists(), "a policy that nobody saw is not recorded as reviewed")


def test_a_refused_key_plan_prints_no_policy(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, edited(first_create(), KEY_ADDRESS, multi_region=True))], capsys)
    check(code == 2 and "kms:DescribeKey" not in output, f"only an accepted plan is shown for the review: exit {code}: {output}")


def test_the_key_apply_refuses_another_file_than_the_reviewed_one(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    applying_terraform(checkout)
    path = saved(checkout, first_create())
    code, output = cutover(checkout, ["check-key-plan", path], capsys)
    check(code == 0, f"the review: exit {code}: {output}")
    saved(checkout, recovery())
    code, output = cutover(checkout, ["apply-key", path], capsys)
    check(
        code == 2 and "not the reviewed file" in output and applied(checkout) == [],
        f"a file that changed after the review is not applied: exit {code}: {output}",
    )


def test_the_key_apply_refuses_a_plan_that_nobody_reviewed(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    applying_terraform(checkout)
    code, output = cutover(checkout, ["apply-key", saved(checkout, first_create())], capsys)
    check(code == 2 and "no reviewed key plan" in output and applied(checkout) == [], f"the review comes first: exit {code}: {output}")


@pytest.mark.parametrize("stage", [None, "key"], ids=["no-record", "key"])
@pytest.mark.parametrize("command", ["check-key-plan", "apply-key"])
def test_the_key_entry_point_runs_only_at_the_stage_pre_key(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str | None, command: str) -> None:
    recorded(checkout, stage)
    applying_terraform(checkout)
    code, output = cutover(checkout, [command, saved(checkout, first_create())], capsys)
    check(code == 2 and "pre-key" in output and applied(checkout) == [], f"the key is created once, before it is recorded: exit {code}: {output}")


# --- the two key commands called directly, without the wrapper, run every check of the deployment, the identity and the inputs ---


def approved(root: Path, name: str, field: str, principal: str = READER) -> None:
    """A verified record of an approved principal, as the wrapper's storage steps keep it."""
    path = root / "plans" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({field: [principal], "deployment": deployment_digest(BUCKET, ACCOUNT), "status": "verified"}), encoding="utf-8")


def approved_state(root: Path) -> None:
    approved(root, "state_migration/state_protection.json", "terraform_state_admin_principals")


def approved_logging(root: Path) -> None:
    approved(root, "access_logging/access_logging.json", "access_logging_reader_principals")


def unapproved_state(root: Path) -> None:
    (root / "plans/state_migration/state_protection.json").unlink()


def unapproved_and_protected(root: Path) -> None:
    unapproved_state(root)
    live_state_protection(root)


def failing_identity(root: Path) -> None:
    (root / "tools" / "aws").write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")


def live_state_protection(root: Path) -> None:
    BUCKETS[root].policy = {
        "Version": "2012-10-17",
        "Statement": [{"Sid": "DenyStatePrefixToEveryoneElse", "Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": "*"}],
    }


def secret(plan: dict[str, Any]) -> dict[str, Any]:
    plan["resource_changes"].append(
        {"address": "aws_secretsmanager_secret.x", "type": "aws_secretsmanager_secret", "mode": "managed", "change": {"actions": ["no-op"]}}
    )
    return plan


# Each wrong input of a direct call: what is wrong in the checkout, the plan that is given and the words of the refusal.
DIRECT_CALLS: dict[str, tuple[Callable[[Path], object], Callable[[], dict[str, Any]], str]] = {
    "another-user": (lambda root: identity(root, user="someone_else"), first_create, "named administrator"),
    "another-account": (lambda root: identity(root, account="2" * 12), first_create, "named administrator"),
    "no-identity": (failing_identity, first_create, "could not be verified"),
    "the-write-denies-required": (
        lambda root: None,
        lambda: key_document([key_create(), alias_create()], data_key_writes_required=True),
        "Saved plan inputs differ",
    ),
    "a-plan-of-another-bucket": (lambda root: None, lambda: key_document([key_create(), alias_create()], data_bucket_name="other"), "Saved plan inputs differ"),
    "a-plan-of-another-account": (
        lambda root: None,
        lambda: key_document([key_create(), alias_create()], expected_account_id="2" * 12),
        "Saved plan inputs differ",
    ),
    "a-plan-without-inputs": (lambda root: None, lambda: {**first_create(), "variables": {}}, "Saved plan inputs differ"),
    "another-input": (lambda root: None, lambda: key_document([key_create(), alias_create()], mlflow_retention_enabled=True), "mlflow_retention_enabled"),
    "no-approved-state-administrator": (unapproved_state, first_create, "no verified state administrator"),
    "an-unapproved-state-administrator": (
        lambda root: None,
        lambda: key_document([key_create(), alias_create()], terraform_state_admin_principals=["role/other_admin"]),
        "Saved plan inputs differ",
    ),
    "a-live-protection-without-a-record": (unapproved_and_protected, first_create, "no verified state administrator"),
    "no-approved-logging-reader": (approved_logging, first_create, "Saved plan inputs differ"),
    "a-secret-resource": (lambda root: None, lambda: secret(first_create()), "no secret may be managed by Terraform"),
    "an-errored-plan": (lambda root: None, lambda: {**first_create(), "errored": True}, "Only a complete, successful saved plan"),
    "a-file-of-another-deployment": (
        lambda root: (root / ".env").write_text(ENVIRONMENT.replace("example_project_dev", "example_admin"), encoding="utf-8"),
        first_create,
        "AWS_PROFILE",
    ),
}


@pytest.mark.parametrize("name", DIRECT_CALLS)
def test_a_direct_review_of_the_key_plan_runs_the_checks_of_the_wrapper(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    recorded(checkout, "pre-key")
    breaks, make, words = DIRECT_CALLS[name]
    breaks(checkout)
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, make())], capsys)
    check(code == 2 and words in output, f"{name} is refused by the review itself: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


@pytest.mark.parametrize("name", DIRECT_CALLS)
def test_a_direct_apply_of_the_key_plan_runs_the_checks_of_the_wrapper(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    recorded(checkout, "pre-key")
    applying_terraform(checkout)
    breaks, make, words = DIRECT_CALLS[name]
    path = saved(checkout, make())
    reviewed = {"deployment": deployment_digest(BUCKET, ACCOUNT), "sha256": hashlib.sha256(Path(path).read_bytes()).hexdigest()}
    (checkout / PLAN_RECORD).write_text(json.dumps(reviewed), encoding="utf-8")
    breaks(checkout)
    code, output = cutover(checkout, ["apply-key", path], capsys)
    check(code == 2 and words in output and applied(checkout) == [], f"{name} is refused by the apply itself: exit {code}: {output}")


@pytest.mark.parametrize("name", ["TF_CLI_ARGS", "TF_CLI_ARGS_show", "TF_CLI_ARGS_apply", "TF_VAR_environment"])
@pytest.mark.parametrize("command", ["check-key-plan", "apply-key"])
def test_a_direct_key_command_refuses_arguments_from_the_environment(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, command: str, name: str
) -> None:
    recorded(checkout, "pre-key")
    applying_terraform(checkout)
    path = saved(checkout, first_create())
    if command == "apply-key":
        cutover(checkout, ["check-key-plan", path], capsys)
    monkeypatch.setenv(name, "-no-color")
    code, output = cutover(checkout, [command, path], capsys)
    check(code == 2 and f"Unset {name}" in output and applied(checkout) == [], f"{name} is refused: exit {code}: {output}")


def test_the_key_plan_carries_the_approved_principals(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    approved_state(checkout)
    approved_logging(checkout)
    inputs: dict[str, Any] = {
        "terraform_state_enabled": True,
        "terraform_state_admin_principals": [READER],
        "access_logging_enabled": True,
        "access_logging_reader_principals": [READER],
    }
    code, output = cutover(checkout, ["check-key-plan", saved(checkout, key_document([key_create(), alias_create()], **inputs))], capsys)
    check(code == 0, f"the plan of the wrapper's render passes: exit {code}: {output}")


def test_the_key_apply_runs_without_the_credentials_of_the_caller(checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    recorded(checkout, "pre-key")
    stand_in = checkout / "tools" / "terraform"
    log = checkout / "credentials.log"
    stand_in.write_text(
        f"#!{sys.executable}\nimport os, sys\nfrom pathlib import Path\n"
        "if 'apply' in sys.argv:\n"
        f"    Path({str(log)!r}).write_text(' '.join(sorted(name for name in os.environ if name.startswith('AWS_'))))\n"
        "else:\n    sys.stdout.write(Path(sys.argv[-1]).read_text(encoding='utf-8'))\n",
        encoding="utf-8",
    )
    path = saved(checkout, first_create())
    cutover(checkout, ["check-key-plan", path], capsys)
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(name, "stand-in")
    code, output = cutover(checkout, ["apply-key", path], capsys)
    names = log.read_text(encoding="utf-8").split() if log.is_file() else ["no apply"]
    check(code == 0 and not {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "no apply"} & set(names), f"exit {code}: {output}: {names}")


# --- the enforcement step changes exactly the two write denies, compared over the whole plan ---


def test_an_enforcing_plan_with_an_unknown_policy_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "roles-named")
    plan = enforcing()
    change_of(plan, POLICY).update(after={"bucket": BUCKET}, after_unknown={"policy": True})
    code, output = apply_check(checkout, plan, capsys)
    check(code == 2 and "not known" in output, f"the key in the denies must be known and recorded: exit {code}: {output}")


def test_an_enforcing_plan_whose_key_deny_names_no_key_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "roles-named")
    plan = edit_policy(policy_update(required=True), lambda statements: statements.append(denies(KEY)[0]))
    code, output = apply_check(checkout, plan, capsys)
    check(code == 2 and "another key" in output, f"the denies name the recorded key: exit {code}: {output}")


def beside(address: str, actions: list[str], **extra: Any) -> Callable[[dict[str, Any]], object]:
    return lambda plan: plan["resource_changes"].append({"address": address, "change": {"actions": actions, "before": {}, "after": {}}, **extra})


def removed_transport_deny(plan: dict[str, Any]) -> None:
    edit_policy(plan, lambda statements: statements.pop(0))


def denied(edit: Callable[[dict[str, Any], dict[str, Any]], object]) -> Callable[[dict[str, Any]], object]:
    """An edit of the two write denies of the planned policy."""
    return lambda plan: edit_policy(plan, lambda statements: edit(statements[-2], statements[-1]))


MORE_THAN_ENFORCEMENT: dict[str, Callable[[dict[str, Any]], object]] = {
    "another-resource": beside("aws_s3_bucket_versioning.data", ["update"]),
    "a-key-policy-update": lambda plan: plan["resource_changes"].append(
        {
            "address": KEY_ADDRESS,
            "change": {"actions": ["update"], "before": live_key(policy=FIRST_POLICY), "after": live_key(policy=NAMED_POLICY), "after_unknown": {}},
        }
    ),
    "another-create": beside("aws_s3_bucket_notification.data", ["create"]),
    "a-moved-resource": beside("aws_s3_bucket.data", ["no-op"], previous_address="aws_s3_bucket.old"),
    "the-policy-moved": lambda plan: next(entry for entry in plan["resource_changes"] if entry["address"] == POLICY).update(
        previous_address="aws_s3_bucket_policy.old"
    ),
    "the-policy-imported": lambda plan: change_of(plan, POLICY).update(importing={"id": BUCKET}),
    "an-output-change": lambda plan: plan["output_changes"].update(bucket_name={"actions": ["update"]}),
    "an-incomplete-plan": lambda plan: plan.update(complete=False),
    "an-errored-plan": lambda plan: plan.update(errored=True),
    "another-policy-attribute": lambda plan: change_of(plan, POLICY)["after"].update(bucket="another-bucket"),
    "a-value-that-is-not-known": lambda plan: change_of(plan, POLICY).update(after_unknown={"id": True}),
    "an-extra-statement": lambda plan: edit_policy(plan, lambda statements: statements.append({"Sid": "AllowAnotherReader", "Effect": "Allow"})),
    "a-statement-without-a-sid": lambda plan: edit_policy(plan, lambda statements: statements.append({"Effect": "Allow"})),
    "a-removed-transport-deny": removed_transport_deny,
    "a-changed-log-statement": lambda plan: edit_policy(plan, lambda statements: statements[1].update(Action=["s3:DeleteObject"])),
    "another-policy-version": lambda plan: change_of(plan, POLICY)["after"].update(
        policy=json.dumps({**json.loads(change_of(plan, POLICY)["after"]["policy"]), "Version": "2008-10-17"})
    ),
    "a-deny-that-allows": denied(lambda encryption, key: encryption.update(Effect="Allow")),
    "a-deny-of-another-action": denied(lambda encryption, key: key.update(Action=["s3:GetObject"])),
    "a-deny-that-leaves-out-more-objects": denied(lambda encryption, key: key.update(NotResource=[f"arn:aws:s3:::{BUCKET}/*"])),
    "a-deny-for-one-principal": denied(lambda encryption, key: key.update(Principal={"AWS": "arn:aws:iam::999:root"})),
    "a-deny-with-another-condition": denied(lambda encryption, key: encryption["Condition"].update(Bool={"aws:SecureTransport": "true"})),
    "another-encryption": denied(lambda encryption, key: encryption["Condition"]["StringNotEquals"].update({"s3:x-amz-server-side-encryption": "AES256"})),
    "only-the-key-deny": lambda plan: edit_policy(plan, lambda statements: statements.pop(-2)),
    "a-deny-twice": lambda plan: edit_policy(plan, lambda statements: statements.append(statements[-1])),
}


@pytest.mark.parametrize("edit", MORE_THAN_ENFORCEMENT.values(), ids=MORE_THAN_ENFORCEMENT)
def test_an_enforcing_plan_that_changes_anything_else_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], edit: Callable[[dict[str, Any]], object]
) -> None:
    recorded(checkout, "roles-named")
    plan = enforcing()
    edit(plan)
    code, output = apply_check(checkout, plan, capsys)
    # The key policy update has its own entry point, so the storage apply refuses a plan that changes the key policy and names that entry point.
    words = "review-key-policy" if edit is MORE_THAN_ENFORCEMENT["a-key-policy-update"] else "only the two write denies"
    check(code == 2 and words in output, f"the enforcement step changes nothing else: exit {code}: {output}")


def another_deny(position: int, key: str = OTHER_KEY) -> dict[str, Any]:
    """A statement with the Sid of one of the two write denies and other content: the key deny of another key, or the encryption deny of another encryption."""
    statement = denies(key)[position]
    if position == 0:
        statement["Condition"] = {"StringNotEquals": {"s3:x-amz-server-side-encryption": "AES256"}}
    return statement


FOUND_DENIES: dict[str, Callable[[], list[dict[str, Any]]]] = {
    "another-encryption-deny": lambda: [another_deny(0)],
    "another-key-deny": lambda: [another_deny(1)],
    "both-with-other-content": lambda: [another_deny(0), another_deny(1)],
    "the-approved-encryption-deny": lambda: denies(KEY)[:1],
    "the-approved-key-deny": lambda: denies(KEY)[1:],
}


@pytest.mark.parametrize("make", FOUND_DENIES.values(), ids=FOUND_DENIES)
def test_an_enforcing_plan_over_a_policy_that_holds_a_write_deny_is_refused(
    checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], list[dict[str, Any]]]
) -> None:
    recorded(checkout, "roles-named")
    code, output = apply_check(checkout, policy_before(enforcing(), make()), capsys)
    check(
        code == 2 and "only the two write denies" in output and "holds a write deny already" in output,
        f"the enforcement step adds both denies and replaces none: exit {code}: {output}",
    )


@pytest.mark.parametrize("reader", [None, READER], ids=["no-option", "logging-option"])
def test_an_enforcing_plan_that_also_turns_the_logging_on_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str], reader: str | None) -> None:
    recorded(checkout, "roles-named")
    plan = edit_policy(document(MOVE, required=True), lambda statements: statements.extend(denies(KEY)))
    code, output = apply_check(checkout, plan, capsys, reader)
    check(code == 2 and "only the two write denies" in output, f"the logging migration is its own apply: exit {code}: {output}")


def test_the_order_of_the_statements_does_not_count(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "roles-named")
    plan = edit_policy(policy_update(required=True), lambda statements: statements.__setitem__(slice(1, 1), denies(KEY)))
    code, output = apply_check(checkout, plan, capsys)
    check(code == 0, f"infra/main.tf writes the denies after the transport deny: exit {code}: {output}")


# --- round 8, item 4: the record is durable in the project bucket, and a migrated backend without one is refused ---


def migrated(root: Path, given: str) -> str:
    """The refusal of the backend steps for a migrated stack with ``DATA_KEY_ARN`` as ``given``, or an empty string when they may go on."""
    from scripts.infrastructure import state_migration

    settings = state_migration.Settings(
        stack="alerts", profile="example_project_dev", region="us-west-2", bucket=BUCKET, account=ACCOUNT, project_user="user", root=root, data_key_arn=given
    )
    try:
        state_migration.require_recorded_key(settings)
    except state_migration.Stopped as stop:
        return stop.line
    return ""


@pytest.mark.parametrize("given", ["", KEY], ids=["no-key", "a-key"])
def test_record_and_cache_both_missing_refuses(checkout: Path, given: str) -> None:
    recorded(checkout, None)
    refusal = migrated(checkout, given)
    check("no data key cutover record" in refusal, f"nothing says that the deployment is before its key: {refusal!r}")


def test_a_verified_pre_key_record_lets_a_migrated_backend_initialize_without_a_key(checkout: Path) -> None:
    recorded(checkout, "pre-key")
    check(migrated(checkout, "") == "", "before the key the backend names no key")
    check("no data key cutover record names a key" in migrated(checkout, KEY), "a key that no record names is refused")


def test_a_lost_cache_is_refreshed_from_the_bucket(checkout: Path) -> None:
    recorded(checkout, "key")
    (checkout / RECORD).unlink()
    check("unset or names another key" in migrated(checkout, ""), "the bucket record decides without the cache")
    check(json.loads((checkout / RECORD).read_text(encoding="utf-8"))["stage"] == "key", "the cache is written again from the bucket")
    check(migrated(checkout, KEY) == "", "the recorded key initializes")


def test_a_stale_cache_does_not_decide(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    (checkout / RECORD).write_text(json.dumps({"data_key_arn": KEY, "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": "key"}), encoding="utf-8")
    code, output = apply_check(checkout, enforcing(), capsys)
    check(code == 2 and "recorded stage is pre-key" in output, f"the bucket says pre-key: exit {code}: {output}")


def test_a_cache_without_a_durable_record_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    del BUCKETS[checkout].objects[RECORD_KEY]
    code, output = apply_check(checkout, enforcing(), capsys)
    check(code == 2 and "the bucket holds no data key cutover record" in output, f"a cache alone proves nothing: exit {code}: {output}")


def test_a_bucket_that_cannot_be_read_refuses(checkout: Path) -> None:
    recorded(checkout, "pre-key")
    BUCKETS[checkout].faults.deny_all = True
    check("could not be read" in migrated(checkout, ""), "an unreadable record is no record of the time before the key")


def state_document(root: Path, monkeypatch: pytest.MonkeyPatch, resources: list[dict[str, Any]]) -> None:
    text = json.dumps({"version": 4, "outputs": {"bucket_name": {"value": BUCKET}}, "resources": resources})
    stand_in = root / "tools" / "terraform"
    stand_in.write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.write({text!r})\n", encoding="utf-8")


def test_the_stage_pre_key_is_recorded_only_for_a_storage_state_without_a_key(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded(checkout, None)
    state_document(checkout, monkeypatch, [{"mode": "managed", "type": "aws_kms_key", "name": "data", "instances": []}])
    code, output = cutover(checkout, ["record", "pre-key"], capsys)
    check(code == 2 and RECORD_KEY not in BUCKETS[checkout].objects, f"a storage state with the key is not before the key: exit {code}: {output}")
    state_document(checkout, monkeypatch, [])
    code, output = cutover(checkout, ["record", "pre-key"], capsys)
    check(code == 0, f"the verified state records pre-key: exit {code}: {output}")
    check(held(checkout) == {"data_key_arn": "", "deployment": deployment_digest(BUCKET, ACCOUNT), "stage": "pre-key"}, f"the record: {held(checkout)}")


def test_the_stage_pre_key_is_never_recorded_over_a_key(checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    recorded(checkout, "key")
    state_document(checkout, monkeypatch, [])
    code, output = cutover(checkout, ["record", "pre-key"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key", f"a stage never goes back: exit {code}: {output}")


def test_the_stage_key_follows_the_pre_key_record(checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    storage_output(checkout, monkeypatch, KEY)
    recorded(checkout, "pre-key")
    BUCKETS[checkout].data_key = KEY
    code, output = cutover(checkout, ["record", "key"], capsys)
    check(code == 0 and held(checkout)["stage"] == "key", f"pre-key to key: exit {code}: {output}")
    writes = [named for name, *named in BUCKETS[checkout].puts_naming if name == RECORD_KEY]
    check(writes == [["aws:kms", KEY]], f"the record write names the data key: {writes}")


# --- design 3: key-first bootstrap. The administrator creates the key with a first key policy that names no project role, the stage key is recorded only
# after the project profile reads the key back, one key policy update names the roles that the IAM state holds, and the write denies come only after it ---

ADMIN_INPUTS = {"data_key_roles_named": False, "key_admin_profile": ADMIN, "terraform_state_enabled": True, "terraform_state_admin_principals": [READER]}


def administrator(root: Path, arn: str = ADMIN_ARN) -> None:
    """An aws on PATH that answers the identity call of each profile: the project profile as its user, the administrator profile with ``arn``."""
    answers = {
        "example_project_dev": {"Account": ACCOUNT, "Arn": USER_ARN},
        ADMIN: {"Account": ACCOUNT, "Arn": arn},
    }
    stand_in = root / "tools" / "aws"
    stand_in.write_text(
        f"#!{sys.executable}\nimport json, sys\narguments = sys.argv[1:]\nanswers = {answers!r}\n"
        "profile = arguments[arguments.index('--profile') + 1]\n"
        "sys.stdout.write(json.dumps(answers[profile])) if profile in answers else sys.exit(255)\n",
        encoding="utf-8",
    )
    stand_in.chmod(0o700)


def admin_key_plan(policy: str = FIRST_POLICY, **inputs: Any) -> dict[str, Any]:
    plan = key_document([key_create(), alias_create()], **{**ADMIN_INPUTS, **inputs})
    change_of(plan, KEY_ADDRESS)["after"]["policy"] = policy
    plan["configuration"]["root_module"]["variables"] |= {"data_key_roles_named": {"default": True}, "key_admin_profile": {"default": None}}
    return plan


def admin_review(root: Path, plan: dict[str, Any], capsys: pytest.CaptureFixture[str], *options: str) -> tuple[int, str]:
    recorded(root, "pre-key")
    approved_state(root)
    administrator(root)
    return cutover(root, ["check-key-plan", *(options or ("--admin-profile", ADMIN)), saved(root, plan)], capsys)


def test_the_administrator_reviews_the_first_key_plan(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, output = admin_review(checkout, admin_key_plan(), capsys)
    check(code == 0 and "nothing else" in output, f"the administrator's key plan with the first key policy passes: exit {code}: {output}")


def with_root_use(statements: list[dict[str, Any]]) -> list[dict[str, Any]]:
    statements[0]["Action"] = [*statements[0]["Action"], "kms:Decrypt"]
    return statements


def granted(index: int, *actions: str, removed: str | None = None) -> str:
    """The first key policy with ``actions`` added to its statement ``index`` (0 the root, 1 the administration of the project user and the administrator,
    2 the lifecycle of the administrator, 3 the use for state and plans) and ``removed`` taken out of it."""
    statements = first_statements()
    statements[index]["Action"] = [action for action in statements[index]["Action"] if action != removed] + list(actions)
    return key_policy_of(statements)


def other_administrator(principal: str, arn: str) -> Callable[[Path], object]:
    """The approved state administrator ``principal``, as whom the administrator profile signs in (``arn``)."""

    def breaks(root: Path) -> None:
        approved(root, "state_migration/state_protection.json", "terraform_state_admin_principals", principal)
        administrator(root, arn)

    return breaks


# The spellings of rounds 1 to 3 that a first key policy may hold, each still refused: none is the key policy that the guard renders from the key policy
# table (infra/kms_key_policy.json), and the identities are separate.
# Design 4: every key policy other than the one this checkout renders is refused with one text.
RENDERED = "not the key policy that this checkout renders"
CLOSED_FORM = "outside the closed form of a key policy"
PATH_USER = f"arn:aws:iam::{ACCOUNT}:user/ops/example_project_dev"


def administrator_key_plan(principal: str) -> Callable[[], dict[str, Any]]:
    """The first key plan whose administrator, named by its kind and name, is principal."""
    return lambda: admin_key_plan(
        key_policy_of(first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}")), terraform_state_admin_principals=[principal]
    )


FIRST_KEY_TABLE_REFUSALS: dict[str, tuple[Callable[[Path], object], Callable[[], dict[str, Any]], str]] = {
    "the-project-user-may-tag-the-key": (lambda root: None, lambda: admin_key_plan(granted(1, "kms:TagResource")), RENDERED),
    "the-project-user-may-untag-the-key": (lambda root: None, lambda: admin_key_plan(granted(1, "kms:UntagResource")), RENDERED),
    "the-project-user-may-create-an-alias": (lambda root: None, lambda: admin_key_plan(granted(1, "kms:CreateAlias")), RENDERED),
    "the-project-user-holds-a-create-wildcard": (lambda root: None, lambda: admin_key_plan(granted(1, "kms:Create*")), RENDERED),
    "the-project-user-holds-an-action-in-lowercase": (lambda root: None, lambda: admin_key_plan(granted(1, "kms:createalias")), RENDERED),
    "the-project-user-holds-an-approved-action-in-lowercase": (
        lambda root: None,
        lambda: admin_key_plan(granted(1, "kms:putkeypolicy", removed="kms:PutKeyPolicy")),
        RENDERED,
    ),
    "the-project-user-holds-every-kms-action": (
        lambda root: None,
        lambda: admin_key_plan(
            key_policy_of([*first_statements(), {"Sid": "Extra", "Effect": "Allow", "Principal": {"AWS": USER_ARN}, "Action": "kms:*", "Resource": "*"}])
        ),
        RENDERED,
    ),
    "the-project-user-lacks-an-approved-action": (lambda root: None, lambda: admin_key_plan(granted(1, removed="kms:PutKeyPolicy")), RENDERED),
    "the-root-may-generate-a-data-key-pair": (lambda root: None, lambda: admin_key_plan(granted(0, "kms:GenerateDataKeyPair")), RENDERED),
    "the-root-may-sign-with-the-key": (lambda root: None, lambda: admin_key_plan(granted(0, "kms:Sign")), RENDERED),
    "the-administrator-may-create-a-grant": (lambda root: None, lambda: admin_key_plan(granted(2, "kms:CreateGrant")), RENDERED),
    "a-deny-statement": (
        lambda root: None,
        lambda: admin_key_plan(
            key_policy_of(
                [
                    *first_statements(),
                    {"Sid": "DenyDeletion", "Effect": "Deny", "Principal": {"AWS": USER_ARN}, "Action": "kms:ScheduleKeyDeletion", "Resource": "*"},
                ]
            )
        ),
        RENDERED,
    ),
    "a-statement-on-another-resource": (
        lambda root: None,
        lambda: admin_key_plan(key_policy_of([{**first_statements()[0], "Resource": OTHER_KEY}, *first_statements()[1:]])),
        RENDERED,
    ),
    "the-administrator-is-the-project-user": (
        other_administrator("user/example_project_dev", USER_ARN),
        lambda: admin_key_plan(key_policy_of(first_statements(administrator=USER_ARN)), terraform_state_admin_principals=["user/example_project_dev"]),
        "separate identities",
    ),
    "the-administrator-is-the-project-user-under-a-path": (
        other_administrator("user/ops/example_project_dev", PATH_USER),
        lambda: admin_key_plan(key_policy_of(first_statements(administrator=PATH_USER)), terraform_state_admin_principals=["user/ops/example_project_dev"]),
        "separate identities",
    ),
    # Round 4: the administrator is compared with every project role of the role table (infra/kms_key_roles.json), the first key policy names none of them.
    **{
        f"the-administrator-is-{name}": (
            other_administrator(principal, f"arn:aws:sts::{ACCOUNT}:assumed-role/{principal.rsplit('/', 1)[1]}/owner"),
            administrator_key_plan(principal),
            "separate identities",
        )
        for name, principal in {
            "a-writer-role": "role/example_project_mlflow_task_dev",
            "the-lakehouse-reader-under-a-path": "role/team/healthcare_hai_prediction_lakehouse_reader",
            "a-delivery-role-whose-switch-is-off": "role/example_project_gh_terraform_plan_dev",
        }.items()
    },
    # Round 4: each statement is compared whole, its condition included: the use of the key goes only through S3 of the project account.
    "the-use-of-the-key-without-its-condition": (
        lambda root: None,
        lambda: admin_key_plan(key_policy_of([*first_statements()[:3], {key: value for key, value in first_statements()[3].items() if key != "Condition"}])),
        RENDERED,
    ),
    "the-use-of-the-key-without-the-account-condition": (
        lambda root: None,
        lambda: admin_key_plan(key_policy_of([*first_statements()[:3], {**first_statements()[3], "Condition": VIA_S3}])),
        RENDERED,
    ),
    "the-use-of-the-key-through-another-service": (
        lambda root: None,
        lambda: admin_key_plan(FIRST_POLICY.replace("s3.us-west-2.amazonaws.com", "ec2.us-west-2.amazonaws.com", 1)),
        RENDERED,
    ),
    "the-use-of-the-key-from-another-account": (
        lambda root: None,
        lambda: admin_key_plan(FIRST_POLICY.replace(f'"kms:CallerAccount": "{ACCOUNT}"', f'"kms:CallerAccount": "{"2" * 12}"', 1)),
        RENDERED,
    ),
    "a-condition-on-the-administration-of-the-key": (
        lambda root: None,
        lambda: admin_key_plan(key_policy_of([first_statements()[0], {**first_statements()[1], "Condition": VIA_S3}, *first_statements()[2:]])),
        RENDERED,
    ),
    "the-use-of-the-key-in-the-administration-statement": (
        lambda root: None,
        lambda: admin_key_plan(
            key_policy_of(
                [
                    first_statements()[0],
                    {**first_statements()[1], "Action": [*first_statements()[1]["Action"], "kms:Decrypt"], "Condition": first_statements()[3]["Condition"]},
                    *first_statements()[2:],
                ]
            )
        ),
        RENDERED,
    ),
}


@pytest.mark.parametrize("name", FIRST_KEY_TABLE_REFUSALS)
def test_the_first_key_policy_is_the_approved_key_policy_table(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    breaks, make, words = FIRST_KEY_TABLE_REFUSALS[name]
    recorded(checkout, "pre-key")
    approved_state(checkout)
    administrator(checkout)
    breaks(checkout)
    code, output = cutover(checkout, ["check-key-plan", "--admin-profile", ADMIN, saved(checkout, make())], capsys)
    check(code == 2 and words in output, f"{name} is refused: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


# Round 4: the project role table (infra/kms_key_roles.json) is read in its closed shape; a table outside it stops the review of the first key plan.
ROLE_TABLE_DEFECTS: dict[str, Callable[[dict[str, Any]], object]] = {
    "no-table": lambda table: None,
    "another-kind": lambda table: {**table, "admin_role": ["example_task"]},
    "a-kind-missing": lambda table: {name: value for name, value in table.items() if name != "delivery_writer_role"},
    "a-role-in-two-kinds": lambda table: {**table, "reader_role": [*table["reader_role"], table["writer_role"][0]]},
    "a-role-named-twice": lambda table: {**table, "writer_role": [*table["writer_role"], table["writer_role"][0]]},
    "a-role-that-is-no-name": lambda table: {**table, "reader_role": [*table["reader_role"], "a/b"]},
    "a-delivery-role-without-a-switch": lambda table: {**table, "delivery_writer_role": {**table["delivery_writer_role"], "gh_terraform_plan": []}},
    "an-empty-kind": lambda table: {**table, "reader_role": []},
    # Round 5: the lakehouse reader and writer are named by the table.
    "no-lakehouse-roles": lambda table: {name: value for name, value in table.items() if name != "lakehouse_role"},
    "a-lakehouse-role-that-is-a-table-role": lambda table: {
        **table,
        "lakehouse_role": {**table["lakehouse_role"], "reader_role": "example_project_mlflow_task_dev"},
    },
    "the-lakehouse-reader-is-the-writer": lambda table: {
        **table,
        "lakehouse_role": {**table["lakehouse_role"], "reader_role": table["lakehouse_role"]["writer_role"]},
    },
    "a-lakehouse-name-that-is-no-role-name": lambda table: {**table, "lakehouse_role": {**table["lakehouse_role"], "writer_role": "a b"}},
    "a-third-lakehouse-role": lambda table: {**table, "lakehouse_role": {**table["lakehouse_role"], "admin_role": "example_task"}},
    "a-delivery-role-with-another-switch": lambda table: {
        **table,
        "delivery_writer_role": {**table["delivery_writer_role"], "gh_code_staging": ["other_enabled"]},
    },
}


@pytest.mark.parametrize("name", ROLE_TABLE_DEFECTS)
def test_a_role_table_outside_its_shape_stops_the_review(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory, name: str
) -> None:
    from scripts.infrastructure import data_key_cutover

    copy = tmp_path_factory.mktemp("repository")
    (copy / "infra").mkdir()
    (copy / "infra/kms_key_policy.json").write_bytes((ROOT / "infra/kms_key_policy.json").read_bytes())
    table = ROLE_TABLE_DEFECTS[name](json.loads((ROOT / "infra/kms_key_roles.json").read_text(encoding="utf-8")))
    if table is not None:
        (copy / "infra/kms_key_roles.json").write_text(json.dumps(table), encoding="utf-8")
    monkeypatch.setattr(data_key_cutover, "REPO_ROOT", copy)
    recorded(checkout, "pre-key")
    code, output = cutover(checkout, ["check-key-plan", "--admin-profile", ADMIN, saved(checkout, admin_key_plan())], capsys)
    check(code == 2 and "project role table" in output, f"{name} stops the review: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


def test_the_committed_role_table_admits_the_first_key_plan(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from scripts.infrastructure import data_key_policy

    roles = data_key_policy.project_roles(data_key_policy.load(ROOT), "example_project", "dev")
    expected = set(KEY_ROLES).union(*SERVICE_ARNS.values())
    check(
        len(roles.every) == len(set(roles.every)) == len(expected) + 1 and role_name(PLAN_ROLE) in roles.every,
        f"all named roles and the inactive plan role: {roles.every}",
    )
    named = {f"arn:aws:iam::{ACCOUNT}:role/{name}" for names in roles.named.values() for name in names}
    check(named == expected, f"the guard names exactly the bucket and service roles: {sorted(named ^ expected)}")
    code, output = admin_review(checkout, admin_key_plan(), capsys)
    check(code == 0, f"the administrator's key plan passes with the committed role table: exit {code}: {output}")


def key_plan_without_the_prefix() -> dict[str, Any]:
    plan = admin_key_plan()
    del plan["variables"]["github_oidc_subject_prefix"], plan["configuration"]["root_module"]["variables"]["github_oidc_subject_prefix"]
    return plan


FIRST_KEY_PLAN_REFUSALS: dict[str, tuple[Callable[[Path], object], Callable[[], dict[str, Any]], tuple[str, ...], str]] = {
    "the-project-user-creates-the-key": (lambda root: administrator(root, USER_ARN), admin_key_plan, ("--admin-profile", ADMIN), "named administrator"),
    "another-administrator": (
        lambda root: administrator(root, f"arn:aws:sts::{ACCOUNT}:assumed-role/someone_else/owner"),
        admin_key_plan,
        ("--admin-profile", ADMIN),
        "named administrator",
    ),
    "an-administrator-of-another-account": (
        lambda root: administrator(root, f"arn:aws:sts::{'2' * 12}:assumed-role/{ADMIN}/owner"),
        admin_key_plan,
        ("--admin-profile", ADMIN),
        "named administrator",
    ),
    "no-administrator-profile": (lambda root: None, admin_key_plan, ("--admin-profile", "example_project_dev"), "administrator profile"),
    "the-roles-named-in-the-first-policy": (
        lambda root: None,
        lambda: admin_key_plan(data_key_roles_named=True),
        ("--admin-profile", ADMIN),
        "Saved plan inputs differ",
    ),
    "a-first-policy-that-names-a-role": (
        lambda root: None,
        lambda: admin_key_plan(NAMED_POLICY),
        ("--admin-profile", ADMIN),
        RENDERED,
    ),
    "a-first-policy-that-lets-the-root-use-the-key": (
        lambda root: None,
        lambda: admin_key_plan(key_policy_of(with_root_use(first_statements()))),
        ("--admin-profile", ADMIN),
        RENDERED,
    ),
    "a-first-policy-outside-the-closed-form": (
        lambda root: None,
        lambda: admin_key_plan(FIRST_POLICY.replace('"Resource": "*"', '"Resource": NaN', 1)),
        ("--admin-profile", ADMIN),
        CLOSED_FORM,
    ),
    "a-plan-signed-by-another-profile": (lambda root: None, lambda: admin_key_plan(key_admin_profile="other_admin"), ("--admin-profile", ADMIN), "Saved plan"),
    "a-plan-from-before-the-github-input": (lambda root: None, key_plan_without_the_prefix, ("--admin-profile", ADMIN), "Saved plan"),
}


@pytest.mark.parametrize("name", FIRST_KEY_PLAN_REFUSALS)
def test_the_first_key_plan_is_the_administrators_and_names_no_role(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    breaks, make, options, words = FIRST_KEY_PLAN_REFUSALS[name]
    recorded(checkout, "pre-key")
    approved_state(checkout)
    administrator(checkout)
    breaks(checkout)
    code, output = cutover(checkout, ["check-key-plan", *options, saved(checkout, make())], capsys)
    check(code == 2 and words in output, f"{name} is refused: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


def test_the_key_commands_need_the_administrator_profile(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from scripts.infrastructure import data_key_cutover

    for command in ("check-key-plan", "apply-key"):
        with pytest.raises(SystemExit) as refusal:
            data_key_cutover.main(["--root", str(checkout), command, saved(checkout, admin_key_plan())])
        check(refusal.value.code == 2, f"{command} without --admin-profile is a usage error: {refusal.value.code}")
        capsys.readouterr()


def test_the_stages_are_recorded_in_order(checkout: Path) -> None:
    from scripts.infrastructure import data_key_cutover

    check(data_key_cutover.STAGES == ("pre-key", "key", "roles-named", "services-named", "parameters-named"), f"the stages: {data_key_cutover.STAGES}")


def kms_key(root: Path, policy: str | None = FIRST_POLICY, key: str = KEY) -> None:
    """The key as the KMS stand-in of the bucket answers it, or no key."""
    BUCKETS[root].kms_keys = {} if policy is None else {key: policy}


def test_the_stage_key_is_recorded_only_after_the_project_profile_reads_the_key_back(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    storage_output(checkout, monkeypatch, KEY)
    recorded(checkout, "pre-key")
    BUCKETS[checkout].data_key = KEY
    kms_key(checkout, None)
    code, output = cutover(checkout, ["record", "key"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "pre-key" and "could not read the data key back" in output,
        f"a key that does not answer stops the record: exit {code}: {output}",
    )
    kms_key(checkout)
    BUCKETS[checkout].kms_denied = {"GetKeyPolicy"}
    code, output = cutover(checkout, ["record", "key"], capsys)
    check(code == 2 and held(checkout)["stage"] == "pre-key", f"a refused GetKeyPolicy stops the record: exit {code}: {output}")
    BUCKETS[checkout].kms_denied = set()
    code, output = cutover(checkout, ["record", "key"], capsys)
    check(code == 0 and held(checkout)["stage"] == "key", f"the key read back records key: exit {code}: {output}")
    calls = [seen.query for seen in BUCKETS[checkout].requests(method="KMS", role="project")]
    check(("DescribeKey",) in calls and ("GetKeyPolicy",) in calls, f"DescribeKey and GetKeyPolicy with the project profile: {calls}")


def role_name(arn: str) -> str:
    return arn.rsplit("/", 1)[1]


# The IAM state's output data_key_roles as the IAM stack writes it: every role with data bucket access by name, with its use of the key.
USES = {**{arn: "read" for arn in COMMITTED_READERS}, **{arn: "write" for arn in COMMITTED_WRITERS}}


def terraform_with_states(
    root: Path,
    storage_policy: str,
    roles: list[str],
    uses: dict[str, str] | None = None,
    storage_key: str = KEY,
    missing_host: bool = False,
    wrong_output: bool = False,
    kinds: tuple[str, ...] = tuple(SERVICE_ROLES),
) -> None:
    """A terraform on PATH that prints the saved plan for show, the key output for output, and for state pull the storage state with the key of
    ``storage_policy`` or the IAM state with the roles ``roles`` (by name and ARN) and its output data_key_roles from ``uses`` (by role ARN)."""
    storage = {
        "version": 4,
        "outputs": {"bucket_name": {"value": BUCKET}, "data_key_arn": {"value": storage_key}},
        "resources": [
            {"mode": "managed", "type": "aws_kms_key", "name": "data", "instances": [{"attributes": {"arn": storage_key, "policy": storage_policy}}]}
        ],
    }
    named = dict.fromkeys(arn for kind in kinds for arn in SERVICE_ARNS[kind])
    roles = [*roles, *(arn for arn in named if arn not in KEY_ROLES and not (missing_host and "_ecs_host_" in arn))]
    iam = {
        "version": 4,
        "outputs": {
            "data_key_service_roles": {"value": {} if wrong_output else {kind: SERVICE_NAMES[kind] for kind in kinds}},
            "data_key_roles": {"value": {role_name(arn): use for arn, use in (USES if uses is None else uses).items()}},
        },
        "resources": [
            {
                "mode": "managed",
                "type": "aws_iam_role",
                "name": "role",
                "instances": [{"index_key": arn, "attributes": {"arn": arn, "name": role_name(arn)}} for arn in roles],
            }
        ],
    }
    stand_in = root / "tools" / "terraform"
    (root / "applied").mkdir(exist_ok=True)
    stand_in.write_text(
        f"#!{sys.executable}\nimport json, sys\nfrom pathlib import Path\narguments = sys.argv[1:]\n"
        "if 'show' in arguments:\n    sys.stdout.write(Path(arguments[-1]).read_text(encoding='utf-8'))\n"
        f"elif 'apply' in arguments:\n    folder = Path({str(root / 'applied')!r})\n"
        "    (folder / f'{len(list(folder.iterdir()))}.plan').write_bytes(Path(arguments[-1]).read_bytes())\n"
        f"elif 'output' in arguments:\n    sys.stdout.write(json.dumps({storage_key!r}))\n"
        f"elif arguments[0].endswith('/iam'):\n    sys.stdout.write({json.dumps(iam)!r})\n"
        f"else:\n    sys.stdout.write({json.dumps(storage)!r})\n",
        encoding="utf-8",
    )
    stand_in.chmod(0o700)


# The inputs of the project profile's targeted plan of the key policy (data key cutover step 3.1): the write denies off, the roles named, no administrator
# profile, the approved state administrator and the subject prefix that GitHub gives for the repository of .env.
GITHUB_SUBJECT = {"github_oidc_subject_prefix": ANSWER["sub_claim_prefix"]}
POLICY_INPUTS = {**KEY_INPUTS, "data_key_roles_named": True, "key_admin_profile": None, **GITHUB_SUBJECT}


def key_policy_update(before: str = FIRST_POLICY, after: str = NEWEST_POLICY, **changed: Any) -> dict[str, Any]:
    """The targeted plan of the key policy update as the wrapper renders it for the project profile: not complete, its one change the key."""
    entry = {
        "address": KEY_ADDRESS,
        "change": {"actions": ["update"], "before": live_key(policy=before), "after": live_key(policy=after, **changed), "after_unknown": {}},
    }
    return key_document([entry], {}, **POLICY_INPUTS)


def update_that_keeps(change: Callable[[list[dict[str, Any]]], object]) -> dict[str, Any]:
    """The key policy update over a first key policy with ``change``, which the update keeps as it is."""
    return key_policy_update(policy_with(change, FIRST_POLICY), policy_with(change))


def policy_review(root: Path, plan: dict[str, Any], capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    """The review of a key policy plan through its own entry point (the wrapper's review-key-policy)."""
    return cutover(root, ["check-key-policy-plan", saved(root, plan)], capsys)


def test_the_key_policy_update_that_names_the_roles_of_the_iam_state_passes(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, [*KEY_ROLES, ADMIN_ROLE])
    code, output = policy_review(checkout, key_policy_update(), capsys)
    check(code == 0, f"the in-place update adds exactly the reader and writer statements: exit {code}: {output}")
    check(shown_policy(output) == json.loads(NEWEST_POLICY), f"the owner reads the key policy that the apply writes: {output}")


KEY_POLICY_UPDATE_REFUSALS: dict[str, tuple[str | None, list[str], Callable[[], dict[str, Any]], str]] = {
    "a-named-role-missing-from-the-iam-state": ("key", [READER_ROLE], key_policy_update, "IAM state"),
    "an-iam-state-with-no-role": ("key", [], key_policy_update, "IAM state"),
    "before-the-key-is-recorded": ("pre-key", KEY_ROLES, key_policy_update, "stage"),
    "with-no-record": (None, KEY_ROLES, key_policy_update, "stage"),
    "another-attribute-of-the-key": ("key", KEY_ROLES, lambda: key_policy_update(description="another"), "more of the key"),
    "another-statement-too": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(after=policy_with(lambda statements: statements.append({**statements[1], "Sid": "Wide"}))),
        RENDERED,
    ),
    "a-changed-first-statement": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(after=policy_with(with_root_use)),
        RENDERED,
    ),
    "only-the-reader-statement": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(after=policy_with(lambda statements: statements.remove(statement_of(statements, "ProjectRolesWriteWithTheKey")))),
        RENDERED,
    ),
    "a-reader-statement-that-allows-more": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(after=policy_with(lambda statements: statement_of(statements, "ProjectRolesReadWithTheKey").update(Action=["kms:*"]))),
        RENDERED,
    ),
    "a-policy-that-names-the-roles-already": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(before=NAMED_POLICY),
        RENDERED,
    ),
    "a-policy-outside-the-closed-form": (
        "key",
        KEY_ROLES,
        lambda: key_policy_update(after=NEWEST_POLICY.replace('"Resource": "*"', '"Resource": Infinity', 1)),
        CLOSED_FORM,
    ),
    # Round 3: a first key policy beyond the approved key policy table stays beyond it when the update keeps it unchanged.
    "a-first-policy-where-the-project-user-may-create-an-alias": (
        "key",
        KEY_ROLES,
        lambda: update_that_keeps(lambda statements: statements[1]["Action"].append("kms:CreateAlias")),
        RENDERED,
    ),
    "a-first-policy-where-the-root-may-generate-a-data-key-pair": (
        "key",
        KEY_ROLES,
        lambda: update_that_keeps(lambda statements: statements[0]["Action"].append("kms:GenerateDataKeyPair")),
        RENDERED,
    ),
}


def test_the_key_policy_update_refuses_an_administrator_that_is_a_project_role(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    approved(checkout, "state_migration/state_protection.json", "terraform_state_admin_principals", "role/example_project_mlflow_task_dev")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    first = first_statements(administrator=WRITER_ROLE)
    plan = key_policy_update(before=key_policy_of(first), after=key_policy_of([*first, *role_statements(), *service_statements(), *parameter_statements()]))
    plan["variables"]["terraform_state_admin_principals"] = {"value": ["role/example_project_mlflow_task_dev"]}
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and "separate identities" in output, f"an administrator that is a writer role is refused: exit {code}: {output}")


# Round 4: the project roles that the IAM state does not name (a delivery role whose switch is off, a lakehouse role) are project roles too.
@pytest.mark.parametrize(
    "principal",
    ["role/example_project_gh_terraform_plan_dev", "role/team/healthcare_hai_prediction_lakehouse_reader"],
    ids=["delivery-role-off", "lakehouse-reader"],
)
def test_the_key_policy_update_refuses_an_administrator_that_is_a_project_role_outside_the_iam_state(
    checkout: Path, capsys: pytest.CaptureFixture[str], principal: str
) -> None:
    recorded(checkout, "key")
    approved(checkout, "state_migration/state_protection.json", "terraform_state_admin_principals", principal)
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    first = first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}")
    plan = key_policy_update(before=key_policy_of(first), after=key_policy_of([*first, *role_statements(), *service_statements(), *parameter_statements()]))
    plan["variables"]["terraform_state_admin_principals"] = {"value": [principal]}
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and "separate identities" in output, f"an administrator that is {principal} is refused: exit {code}: {output}")


def test_the_key_policy_update_refuses_a_first_policy_whose_use_has_no_condition(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    plan = update_that_keeps(lambda statements: statements[3].pop("Condition"))
    terraform_with_states(checkout, change_of(plan, KEY_ADDRESS)["before"]["policy"], KEY_ROLES)
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and RENDERED in output, f"a first key policy whose use has no condition stays refused: exit {code}: {output}")


def test_the_stage_roles_named_refuses_an_administrator_that_is_a_delivery_role_whose_switch_is_off(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    principal = "role/example_project_gh_terraform_plan_dev"
    recorded(checkout, "key")
    approved(checkout, "state_migration/state_protection.json", "terraform_state_admin_principals", principal)
    live = key_policy_of(first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}") + role_statements())
    terraform_with_states(checkout, live, KEY_ROLES)
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "key" and "separate identities" in output,
        f"an administrator that is a delivery role whose switch is off stops the record: exit {code}: {output}",
    )


def test_the_stage_roles_named_refuses_a_live_policy_whose_use_has_no_condition(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    live = key_policy_of([*first_statements()[:3], {key: value for key, value in first_statements()[3].items() if key != "Condition"}, *role_statements()])
    terraform_with_states(checkout, live, KEY_ROLES)
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key" and RENDERED in output, f"a live use without its condition stops the record: exit {code}: {output}")


def test_the_stage_roles_named_needs_the_approved_key_policy_table(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    wide = key_policy_of([*json.loads(granted(1, "kms:CreateAlias"))["Statement"], *role_statements()])
    terraform_with_states(checkout, wide, KEY_ROLES)
    kms_key(checkout, wide)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "key" and RENDERED in output,
        f"a live key policy that lets the project user create an alias stops the record: exit {code}: {output}",
    )


UPDATES_WITHOUT_A_FAULT: dict[str, Callable[[], dict[str, Any]]] = {
    "the-newest-policy": lambda: key_policy_update(after=policy_with(lambda statements: None)),
    "a-first-policy-that-the-update-keeps": lambda: update_that_keeps(lambda statements: None),
}


@pytest.mark.parametrize("make", UPDATES_WITHOUT_A_FAULT.values(), ids=UPDATES_WITHOUT_A_FAULT)
def test_the_documents_of_the_refused_key_policy_updates_pass_without_their_fault(
    checkout: Path, capsys: pytest.CaptureFixture[str], make: Callable[[], dict[str, Any]]
) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    code, output = policy_review(checkout, make(), capsys)
    check(code == 0 and shown_policy(output) == json.loads(NEWEST_POLICY), f"the unchanged document passes: exit {code}: {output}")


@pytest.mark.parametrize("name", KEY_POLICY_UPDATE_REFUSALS)
def test_the_key_policy_update_is_refused_unless_it_names_existing_roles_only(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    stage, roles, make, words = KEY_POLICY_UPDATE_REFUSALS[name]
    recorded(checkout, stage)
    terraform_with_states(checkout, FIRST_POLICY, roles)
    code, output = policy_review(checkout, make(), capsys)
    check(code == 2 and words in output, f"{name} is refused: exit {code}: {output}")


@pytest.mark.parametrize(("stage", "passes"), [("key", False), ("roles-named", True), ("services-named", True), ("parameters-named", True)])
def test_the_write_denies_come_only_after_the_roles_are_named(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str, passes: bool) -> None:
    recorded(checkout, stage)
    code, output = cutover(checkout, ["check-apply", saved(checkout, enforcing())], capsys)
    check((code == 0) is passes, f"the denies at the stage {stage}: exit {code}: {output}")


def test_the_stage_roles_named_is_recorded_from_the_live_key_policy(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, NAMED_POLICY, KEY_ROLES)
    kms_key(checkout, FIRST_POLICY)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key", f"a live key policy without the roles stops the record: exit {code}: {output}")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key", f"a storage state without the roles stops the record: exit {code}: {output}")
    terraform_with_states(checkout, NAMED_POLICY, KEY_ROLES)
    kms_key(checkout, NAMED_POLICY)
    for attempt in ("first", "second"):
        code, output = cutover(checkout, ["record", "roles-named"], capsys)
        check(code == 0 and held(checkout)["stage"] == "roles-named" and held(checkout)["data_key_arn"] == KEY, f"the {attempt} record: exit {code}: {output}")


def test_the_stage_roles_named_follows_only_the_stage_key(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "pre-key")
    # Everything else would let the record through: the bucket takes a write with the key, the storage state and the live key name the roles.
    BUCKETS[checkout].data_key = KEY
    terraform_with_states(checkout, NAMED_POLICY, KEY_ROLES)
    kms_key(checkout, NAMED_POLICY)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "pre-key" and "follows the recorded stage key" in output,
        f"roles-named needs the recorded key: exit {code}: {output}",
    )


@pytest.mark.parametrize("stage", ["key", "roles-named", "services-named", "parameters-named"])
def test_the_logging_migration_stays_admitted_from_the_stage_key(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str) -> None:
    recorded(checkout, stage)
    code, output = check_logging_plan(checkout, document(MOVE), capsys)
    check(code == 0, f"the logging migration at the stage {stage}: exit {code}: {output}")


# --- design 3, fix round 1: the key policy update and the stage roles-named compare each role statement with the IAM state exactly (its output
# data_key_roles and the ARN of each role it names), and the update changes only the key of the durable record ---

SECOND_WRITER = f"arn:aws:iam::{ACCOUNT}:role/example_project_job_train_task_dev"
ROLES = [*KEY_ROLES, ADMIN_ROLE]
TWO_WRITERS = USES


def named_policy(readers: list[str], writers: list[str]) -> str:
    return key_policy_of(first_statements() + role_statements(readers, writers))


def newest_policy(readers: list[str], writers: list[str]) -> str:
    return key_policy_of(first_statements() + role_statements(readers, writers) + service_statements() + parameter_statements())


EXACT_POLICY = named_policy(COMMITTED_READERS, COMMITTED_WRITERS)


def test_the_key_policy_update_that_names_exactly_the_roles_of_the_iam_state_passes(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    code, output = policy_review(checkout, key_policy_update(after=NEWEST_POLICY), capsys)
    check(code == 0 and shown_policy(output) == json.loads(NEWEST_POLICY), f"the role sets of the IAM state pass: exit {code}: {output}")


ROLE_SET_REFUSALS: dict[str, tuple[Callable[[], dict[str, Any]], str]] = {
    "the-reader-and-writer-sets-swapped": (
        lambda: key_policy_update(after=newest_policy(COMMITTED_WRITERS, COMMITTED_READERS)),
        RENDERED,
    ),
    "a-reader-named-twice": (lambda: key_policy_update(after=newest_policy([*COMMITTED_READERS, READER_ROLE], COMMITTED_WRITERS)), RENDERED),
    "a-writer-named-twice-in-place-of-another": (
        lambda: key_policy_update(after=newest_policy(COMMITTED_READERS, [WRITER_ROLE if role == SECOND_WRITER else role for role in COMMITTED_WRITERS])),
        RENDERED,
    ),
    "a-writer-of-the-iam-state-left-out": (
        lambda: key_policy_update(after=newest_policy(COMMITTED_READERS, minus(COMMITTED_WRITERS, SECOND_WRITER))),
        RENDERED,
    ),
    "a-writer-named-as-a-reader-too": (
        lambda: key_policy_update(after=newest_policy([*COMMITTED_READERS, WRITER_ROLE], COMMITTED_WRITERS)),
        RENDERED,
    ),
    "a-role-of-the-iam-state-without-data-bucket-access": (
        lambda: key_policy_update(after=newest_policy([*COMMITTED_READERS, ADMIN_ROLE], COMMITTED_WRITERS)),
        RENDERED,
    ),
}


@pytest.mark.parametrize("name", ROLE_SET_REFUSALS)
def test_the_key_policy_update_names_exactly_the_role_sets_of_the_iam_state(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    make, words = ROLE_SET_REFUSALS[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    code, output = policy_review(checkout, make(), capsys)
    check(code == 2 and words in output, f"{name} is refused: exit {code}: {output}")
    check("key policy of the saved plan" not in output, f"{name}: a refused update prints no policy: {output}")


IAM_STATE_REFUSALS: dict[str, tuple[list[str], dict[str, str] | None, str]] = {
    "an-iam-state-without-key-grants": (ROLES, {}, "has no output data_key_roles"),
    "a-use-that-is-neither-read-nor-write": (ROLES, {**TWO_WRITERS, SECOND_WRITER: "admin"}, "has no output data_key_roles"),
    "a-role-of-the-output-that-the-iam-state-does-not-hold": (minus(KEY_ROLES, SECOND_WRITER), TWO_WRITERS, "does not hold once"),
    "a-role-of-the-output-in-another-account": (
        [*minus(KEY_ROLES, SECOND_WRITER), SECOND_WRITER.replace(ACCOUNT, "2" * 12), ADMIN_ROLE],
        TWO_WRITERS,
        "does not hold once",
    ),
    "a-role-of-the-output-held-twice": ([*ROLES, SECOND_WRITER], TWO_WRITERS, "does not hold once"),
}


@pytest.mark.parametrize("name", IAM_STATE_REFUSALS)
def test_the_key_policy_update_needs_an_iam_state_with_every_key_grant(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    roles, uses, words = IAM_STATE_REFUSALS[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, roles, uses)
    code, output = policy_review(checkout, key_policy_update(after=NEWEST_POLICY), capsys)
    check(code == 2 and words in output, f"{name} is refused: exit {code}: {output}")


def test_the_key_policy_update_names_no_role_of_another_account(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    foreign = SECOND_WRITER.replace(ACCOUNT, "2" * 12)
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, [*minus(KEY_ROLES, SECOND_WRITER), foreign, ADMIN_ROLE], TWO_WRITERS)
    writers = [foreign if role == SECOND_WRITER else role for role in COMMITTED_WRITERS]
    code, output = policy_review(checkout, key_policy_update(after=newest_policy(COMMITTED_READERS, writers)), capsys)
    check(code == 2 and "does not hold once" in output, f"a role of another account is refused even when the plan names it: exit {code}: {output}")


OTHER_KEY_ID = OTHER_KEY.rsplit("/", 1)[1]
KEY_IDENTITY_REFUSALS: dict[str, tuple[str, Callable[[], dict[str, Any]]]] = {
    "a-plan-of-another-key-than-the-record": (OTHER_KEY, lambda: key_policy_update(after=NEWEST_POLICY)),
    "a-key-whose-id-is-not-the-id-of-the-recorded-key": (
        KEY,
        lambda: edited_key(key_policy_update(after=NEWEST_POLICY), id=OTHER_KEY_ID, key_id=OTHER_KEY_ID),
    ),
}


def edited_key(plan: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """The plan with ``fields`` set on both sides of the key's change, so that the update itself still changes only the policy."""
    for side in ("before", "after"):
        change_of(plan, KEY_ADDRESS)[side].update(fields)
    return plan


@pytest.mark.parametrize("name", KEY_IDENTITY_REFUSALS)
def test_the_key_policy_update_changes_only_the_recorded_key(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    key, make = KEY_IDENTITY_REFUSALS[name]
    recorded(checkout, "key", key)
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    code, output = policy_review(checkout, make(), capsys)
    check(code == 2 and "recorded key" in output, f"{name} is refused: exit {code}: {output}")


ROLES_NAMED_REFUSALS: dict[str, str] = {
    "the-reader-and-writer-sets-swapped": named_policy(COMMITTED_WRITERS, COMMITTED_READERS),
    "a-writer-of-the-iam-state-left-out": named_policy(COMMITTED_READERS, minus(COMMITTED_WRITERS, SECOND_WRITER)),
    "a-reader-named-twice": named_policy([*COMMITTED_READERS, READER_ROLE], COMMITTED_WRITERS),
    "a-role-without-data-bucket-access": named_policy([*COMMITTED_READERS, ADMIN_ROLE], COMMITTED_WRITERS),
}


@pytest.mark.parametrize("name", ROLES_NAMED_REFUSALS)
def test_the_stage_roles_named_needs_exactly_the_role_sets_of_the_iam_state(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    policy = ROLES_NAMED_REFUSALS[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, policy, ROLES, TWO_WRITERS)
    kms_key(checkout, policy)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key", f"{name}: the live key policy with these grants stops the record: exit {code}: {output}")
    terraform_with_states(checkout, EXACT_POLICY, ROLES, TWO_WRITERS)
    kms_key(checkout, EXACT_POLICY)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 0 and held(checkout)["stage"] == "roles-named", f"{name}: the exact role sets then record roles-named: exit {code}: {output}")


# --- design 3 step 3.1: the key policy update has its own targeted entry point, built like review-key and apply-key. The project
# profile's targeted plan of the key policy is reviewed (its key policy printed, its SHA-256 recorded) and only those bytes are applied; the storage apply
# refuses a plan that changes the key policy, so the key-policy guard and the access-logging guard each admit only their own change ---

POLICY_PLAN_RECORD = Path("plans/state_migration/data_key_policy_plan.json")


def test_the_key_policy_update_is_reviewed_and_applied_through_its_own_entry_point(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    path = saved(checkout, key_policy_update(after=NEWEST_POLICY))
    code, output = cutover(checkout, ["check-key-policy-plan", path], capsys)
    digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
    check(
        code == 0 and shown_policy(output) == json.loads(NEWEST_POLICY) and digest in output,
        f"the review prints the policy and digest: exit {code}: {output}",
    )
    check(json.loads((checkout / POLICY_PLAN_RECORD).read_text(encoding="utf-8"))["sha256"] == digest, "the review records the digest of the file")
    code, output = cutover(checkout, ["apply-key-policy", path], capsys)
    check(code == 0 and applied(checkout) == [Path(path).read_bytes()], f"the reviewed bytes are applied once: exit {code}: {output}")
    check(held(checkout)["stage"] == "key", "the apply records no stage: record roles-named reads the live key back")


def test_the_key_policy_apply_applies_only_the_reviewed_file(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    path = saved(checkout, key_policy_update(after=NEWEST_POLICY))
    code, output = cutover(checkout, ["apply-key-policy", path], capsys)
    check(code == 2 and "no reviewed key policy plan" in output, f"an apply without a review is refused: exit {code}: {output}")
    code, output = cutover(checkout, ["check-key-policy-plan", path], capsys)
    check(code == 0, f"the review passes: exit {code}: {output}")
    other = saved(checkout, key_policy_update(after=newest_policy(COMMITTED_READERS, COMMITTED_WRITERS[::-1])))
    code, output = cutover(checkout, ["apply-key-policy", other], capsys)
    check(code == 2 and "not the reviewed file" in output and applied(checkout) == [], f"other bytes are refused: exit {code}: {output}")
    code, output = cutover(checkout, ["check-key-plan", "--admin-profile", ADMIN, path], capsys)
    check(code == 2, f"the key policy review is no review of the key create: exit {code}: {output}")
    recorded(checkout, "pre-key")
    code, output = cutover(checkout, ["apply-key-policy", path], capsys)
    check(code == 2 and applied(checkout) == [], f"the apply runs every check of the review again, the stage included: exit {code}: {output}")


def test_an_id_that_changed_after_the_review_stops_the_key_policy_apply(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    path = saved(checkout, key_policy_update())
    code, output = cutover(checkout, ["check-key-policy-plan", path], capsys)
    check(code == 0, f"the review passes: exit {code}: {output}")
    gh = checkout / "tools/gh"
    gh.write_text(gh.read_text(encoding="utf-8").replace(str(ANSWER["sub_claim_prefix"]), OTHER_SUBJECT), encoding="utf-8")
    code, output = cutover(checkout, ["apply-key-policy", path], capsys)
    check(code == 2 and "Saved plan inputs differ" in output and applied(checkout) == [], f"the reviewed plan is not applied: exit {code}: {output}")


@pytest.mark.parametrize("reader", [None, READER], ids=["no-option", "logging-option"])
def test_the_storage_apply_updates_no_key_policy(checkout: Path, capsys: pytest.CaptureFixture[str], reader: str | None) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    plan = {**key_policy_update(after=NEWEST_POLICY), "complete": True}
    code, output = apply_check(checkout, plan, capsys, reader)
    check(code == 2 and "review-key-policy" in output and "key policy of the saved plan" not in output, f"the storage apply is refused: exit {code}: {output}")


def with_logging_migration(plan: dict[str, Any]) -> dict[str, Any]:
    plan["resource_changes"] += document(MOVE)["resource_changes"]
    return plan


def test_neither_guard_admits_the_key_policy_update_with_the_logging_migration(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    code, output = policy_review(checkout, with_logging_migration(key_policy_update(after=NEWEST_POLICY)), capsys)
    check(code == 2 and "aws_s3_bucket_logging" in output, f"the key policy entry point refuses the logging changes: exit {code}: {output}")
    code, output = apply_check(checkout, {**with_logging_migration(key_policy_update(after=NEWEST_POLICY)), "complete": True}, capsys, READER)
    check(code == 2 and "review-key-policy" in output, f"the logging apply refuses the key policy change: exit {code}: {output}")


def another_identity(root: Path) -> None:
    identity(root, user="someone_else")


def key_policy_update_for(prefix: str | None, default: str | None = None) -> dict[str, Any]:
    """The key policy update of a plan that holds ``prefix``, in a checkout whose committed default is ``default``."""
    plan = key_policy_update()
    plan["variables"]["github_oidc_subject_prefix"] = {"value": prefix}
    plan["configuration"]["root_module"]["variables"]["github_oidc_subject_prefix"] = {"default": default}
    return plan


def key_policy_update_without_the_prefix() -> dict[str, Any]:
    plan = key_policy_update()
    del plan["variables"]["github_oidc_subject_prefix"], plan["configuration"]["root_module"]["variables"]["github_oidc_subject_prefix"]
    return plan


def without_the_repository(root: Path) -> None:
    (root / ".env").write_text(ENVIRONMENT.replace(f"GITHUB_REPOSITORY={REPOSITORY}\n", ""), encoding="utf-8")


def silent_github(root: Path) -> None:
    (root / "tools/gh").write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")


OWN_SUBJECT = str(GITHUB_SUBJECT["github_oidc_subject_prefix"])
OTHER_SUBJECT = "repo:example-owner@111/example-repository@999"
KEY_POLICY_ENTRY_REFUSALS: dict[str, tuple[Callable[[Path], object], Callable[[], dict[str, Any]], str]] = {
    "a-plan-that-declares-no-github-repository": (lambda root: None, key_policy_update_without_the_prefix, "Saved plan inputs differ"),
    "a-plan-without-a-github-repository": (lambda root: None, lambda: key_policy_update_for(None), "Saved plan inputs differ"),
    "a-plan-of-another-github-repository": (lambda root: None, lambda: key_policy_update_for(OTHER_SUBJECT, OTHER_SUBJECT), "Saved plan inputs differ"),
    "a-plan-of-a-committed-github-repository": (
        lambda root: None,
        lambda: key_policy_update_for(OWN_SUBJECT, OWN_SUBJECT),
        "GITHUB_REPOSITORY",
    ),
    "no-github-repository-in-the-settings": (without_the_repository, lambda: key_policy_update_for(None), "Set GITHUB_REPOSITORY"),
    "another-origin": (
        lambda root: origin_remote(root, "https://github.com/other-owner/example-repository.git"),
        lambda: key_policy_update_for(None),
        "The origin remote",
    ),
    "no-answer-of-github": (silent_github, lambda: key_policy_update_for(None), "gh auth login"),
    "a-plan-of-the-administrator-profile": (lambda root: None, lambda: key_document(key_policy_update()["resource_changes"], {}, **KEY_INPUTS), "Saved plan"),
    "a-plan-with-the-write-denies-on": (
        lambda root: None,
        lambda: key_document(key_policy_update()["resource_changes"], {}, **{**POLICY_INPUTS, "data_key_writes_required": True}),
        "Saved plan",
    ),
    "a-plan-that-errored": (lambda root: None, lambda: {**key_policy_update(), "errored": True}, "successful"),
    "another-identity-than-the-project-user": (another_identity, key_policy_update, "authenticate as its same-named IAM user"),
    "an-unapproved-state-administrator": (unapproved_state, key_policy_update, "Saved plan"),
}


@pytest.mark.parametrize("name", KEY_POLICY_ENTRY_REFUSALS)
def test_the_key_policy_entry_point_runs_the_checks_of_the_wrapper(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    breaks, make, words = KEY_POLICY_ENTRY_REFUSALS[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    breaks(checkout)
    code, output = policy_review(checkout, make(), capsys)
    check(code == 2 and words in output and "key policy of the saved plan" not in output, f"{name} is refused: exit {code}: {output}")
    check(not (checkout / POLICY_PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


@pytest.mark.parametrize("name", ["TF_CLI_ARGS", "TF_CLI_ARGS_apply", "TF_VAR_environment"])
@pytest.mark.parametrize("command", ["check-key-policy-plan", "apply-key-policy"])
def test_the_key_policy_entry_point_refuses_arguments_from_the_environment(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, name: str, command: str
) -> None:
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    path = saved(checkout, key_policy_update())
    if command == "apply-key-policy":
        check(cutover(checkout, ["check-key-policy-plan", path], capsys)[0] == 0, "the review passes")
    monkeypatch.setenv(name, "-var=environment=prod")
    code, output = cutover(checkout, [command, path], capsys)
    check(code == 2 and f"Unset {name}" in output and applied(checkout) == [], f"{command} with {name}: exit {code}: {output}")


@pytest.mark.parametrize("stage", [None, "pre-key"])
def test_the_key_policy_entry_point_follows_the_recorded_key(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str | None) -> None:
    recorded(checkout, stage)
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    code, output = policy_review(checkout, key_policy_update(), capsys)
    check(code == 2 and "stage" in output, f"the review at the stage {stage}: exit {code}: {output}")


# --- design 3, fix round 5: every set that the guard compares with comes from the committed tables of the code checkout that runs it (the lakehouse reader and
# writer and the delivery switches included, infra/kms_key_roles.json), never from the saved plan or the IAM state that it checks (m1);
# a key policy statement names principals of one kind only (m2); the checks of rounds 3 to 5 that were taken out are back where a case reaches them ---

LAKEHOUSE_READER, LAKEHOUSE_WRITER = "healthcare_hai_prediction_lakehouse_reader", "healthcare_hai_prediction_lakehouse_writer"
OTHER_LAKEHOUSE = {"lakehouse_reader_role_name": "example_other_reader", "lakehouse_writer_role_name": "example_other_writer"}
OTHER_READER, OTHER_WRITER = (f"arn:aws:iam::{ACCOUNT}:role/{name}" for name in OTHER_LAKEHOUSE.values())
COMMITTED_LAKEHOUSE = [f"arn:aws:iam::{ACCOUNT}:role/{name}" for name in (LAKEHOUSE_READER, LAKEHOUSE_WRITER)]
PLAN_ROLE = f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_terraform_plan_dev"


def renamed(roles: list[str]) -> list[str]:
    """The roles of another checkout whose lakehouse reader and writer have other names."""
    return [{COMMITTED_LAKEHOUSE[0]: OTHER_READER, COMMITTED_LAKEHOUSE[1]: OTHER_WRITER}.get(role, role) for role in roles]


def with_inputs(plan: dict[str, Any], **inputs: Any) -> dict[str, Any]:
    """The plan of another checkout: ``inputs`` are both the values of its variables and their declared defaults."""
    plan["variables"] |= {name: {"value": value} for name, value in inputs.items()}
    plan["configuration"]["root_module"]["variables"] |= {name: {"default": value} for name, value in inputs.items()}
    return plan


def uses_of(readers: list[str], writers: list[str]) -> dict[str, str]:
    return {**{arn: "read" for arn in readers}, **{arn: "write" for arn in writers}}


COMMITTED_LAKEHOUSE_ADMINISTRATORS = {"reader": f"role/team/{LAKEHOUSE_READER}", "writer": f"role/team/{LAKEHOUSE_WRITER}"}


@pytest.mark.parametrize("principal", COMMITTED_LAKEHOUSE_ADMINISTRATORS.values(), ids=COMMITTED_LAKEHOUSE_ADMINISTRATORS)
def test_the_first_key_plan_refuses_a_committed_lakehouse_role_as_administrator_whatever_the_plan_names(
    checkout: Path, capsys: pytest.CaptureFixture[str], principal: str
) -> None:
    recorded(checkout, "pre-key")
    other_administrator(principal, f"arn:aws:sts::{ACCOUNT}:assumed-role/{principal.rsplit('/', 1)[1]}/owner")(checkout)
    plan = with_inputs(administrator_key_plan(principal)(), **OTHER_LAKEHOUSE)
    code, output = cutover(checkout, ["check-key-plan", "--admin-profile", ADMIN, saved(checkout, plan)], capsys)
    check(code == 2 and "separate identities" in output, f"the committed lakehouse {principal} under a path is refused as administrator: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


@pytest.mark.parametrize("principal", COMMITTED_LAKEHOUSE_ADMINISTRATORS.values(), ids=COMMITTED_LAKEHOUSE_ADMINISTRATORS)
def test_the_key_policy_update_refuses_a_committed_lakehouse_role_as_administrator_whatever_the_plan_and_the_iam_state_name(
    checkout: Path, capsys: pytest.CaptureFixture[str], principal: str
) -> None:
    readers, writers = renamed(COMMITTED_READERS), renamed(COMMITTED_WRITERS)
    recorded(checkout, "key")
    approved(checkout, "state_migration/state_protection.json", "terraform_state_admin_principals", principal)
    terraform_with_states(checkout, FIRST_POLICY, [*readers, *writers], uses_of(readers, writers))
    first = first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}")
    plan = with_inputs(
        key_policy_update(
            before=key_policy_of(first), after=key_policy_of([*first, *role_statements(readers, writers), *service_statements(), *parameter_statements()])
        ),
        **OTHER_LAKEHOUSE,
    )
    plan["variables"]["terraform_state_admin_principals"] = {"value": [principal]}
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and "separate identities" in output, f"the committed lakehouse {principal} under a path is refused as administrator: exit {code}: {output}")
    check(not (checkout / POLICY_PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


@pytest.mark.parametrize("principal", COMMITTED_LAKEHOUSE_ADMINISTRATORS.values(), ids=COMMITTED_LAKEHOUSE_ADMINISTRATORS)
def test_the_stage_roles_named_refuses_a_committed_lakehouse_role_as_administrator_whatever_the_iam_state_names(
    checkout: Path, capsys: pytest.CaptureFixture[str], principal: str
) -> None:
    readers, writers = renamed(COMMITTED_READERS), renamed(COMMITTED_WRITERS)
    recorded(checkout, "key")
    approved(checkout, "state_migration/state_protection.json", "terraform_state_admin_principals", principal)
    live = key_policy_of(first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}") + role_statements(readers, writers))
    terraform_with_states(checkout, live, [*readers, *writers], uses_of(readers, writers))
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "key" and "separate identities" in output,
        f"the committed lakehouse {principal} under a path stops the record: exit {code}: {output}",
    )


# Design 4 (C4): an input of another checkout decides nothing by itself. The plan that it makes holds either another key policy, refused like any other
# policy, or the rendered one, which is the approved policy. The first key policy names no role, so lakehouse inputs leave it the rendered one.
def test_the_first_key_plan_admits_lakehouse_inputs_that_leave_its_policy_the_rendered_one(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, output = admin_review(checkout, with_inputs(admin_key_plan(), **OTHER_LAKEHOUSE), capsys)
    check(code == 0 and shown_policy(output) == json.loads(FIRST_POLICY), f"the rendered first key policy passes: exit {code}: {output}")


GH_CODE_STAGING = f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_code_staging_dev"
# Each case: the values of the plan's inputs, the defaults that the plan declares for them, the key policy that such a checkout plans and the words of the
# refusal (None: the plan passes, because its key policy is the rendered one).
INPUTS_OF_ANOTHER_CHECKOUT: dict[str, tuple[dict[str, Any], dict[str, Any], str, str | None]] = {
    "other-lakehouse-roles": (OTHER_LAKEHOUSE, OTHER_LAKEHOUSE, newest_policy(renamed(COMMITTED_READERS), renamed(COMMITTED_WRITERS)), RENDERED),
    "the-plan-role-switch-on": (
        {"github_oidc_plan_role_enabled": True},
        {"github_oidc_plan_role_enabled": True},
        newest_policy(COMMITTED_READERS, [*COMMITTED_WRITERS, PLAN_ROLE]),
        RENDERED,
    ),
    "the-delivery-switch-off": (
        {"github_oidc_enabled": False},
        {"github_oidc_enabled": False},
        newest_policy(COMMITTED_READERS, minus(COMMITTED_WRITERS, GH_CODE_STAGING)),
        RENDERED,
    ),
    # A switch value that switches nothing leaves the rendered key policy.
    "a-switch-of-another-type": ({"github_oidc_enabled": 1}, {"github_oidc_enabled": True}, NEWEST_POLICY, None),
    # The committed names as values beside another checkout's declared defaults: verify_plan_variables refuses a value other than its declared default.
    "a-declared-default-of-another-checkout": (
        {"lakehouse_reader_role_name": LAKEHOUSE_READER, "lakehouse_writer_role_name": LAKEHOUSE_WRITER},
        OTHER_LAKEHOUSE,
        NEWEST_POLICY,
        "committed default",
    ),
    "the-declared-defaults-of-this-checkout": (
        {"lakehouse_reader_role_name": LAKEHOUSE_READER, "lakehouse_writer_role_name": LAKEHOUSE_WRITER},
        {"lakehouse_reader_role_name": LAKEHOUSE_READER, "lakehouse_writer_role_name": LAKEHOUSE_WRITER},
        NEWEST_POLICY,
        None,
    ),
}


@pytest.mark.parametrize("name", INPUTS_OF_ANOTHER_CHECKOUT)
def test_the_key_policy_update_judges_the_policy_that_inputs_of_another_checkout_plan(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    values, defaults, after, words = INPUTS_OF_ANOTHER_CHECKOUT[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    plan = key_policy_update(after=after)
    plan["variables"] |= {input_name: {"value": value} for input_name, value in values.items()}
    plan["configuration"]["root_module"]["variables"] |= {input_name: {"default": value} for input_name, value in defaults.items()}
    code, output = policy_review(checkout, plan, capsys)
    if words is None:
        check(code == 0 and shown_policy(output) == json.loads(after), f"{name}: the rendered key policy passes: exit {code}: {output}")
    else:
        check(code == 2 and words in output, f"{name}: the plan is refused: exit {code}: {output}")


# The IAM state and the plan agree with each other and not with the committed role table: another checkout's roles, a role of the table left out, the plan
# role whose committed switch is off, and a committed role under a path.
OTHER_OUTPUT, NOT_HELD = "output data_key_roles is not the roles of the committed role table", "does not hold once"
IAM_STATES_OTHER_THAN_THE_TABLE: dict[str, tuple[list[str], list[str], str]] = {
    "other-lakehouse-roles": (renamed(COMMITTED_READERS), renamed(COMMITTED_WRITERS), OTHER_OUTPUT),
    "a-reader-of-the-table-left-out": (minus(COMMITTED_READERS, READER_ROLE), COMMITTED_WRITERS, OTHER_OUTPUT),
    "the-plan-role-whose-switch-is-off": (COMMITTED_READERS, [*COMMITTED_WRITERS, PLAN_ROLE], OTHER_OUTPUT),
    "a-role-under-a-path": (
        COMMITTED_READERS,
        [role.replace(":role/", ":role/team/") if role == WRITER_ROLE else role for role in COMMITTED_WRITERS],
        NOT_HELD,
    ),
}


@pytest.mark.parametrize("name", IAM_STATES_OTHER_THAN_THE_TABLE)
def test_the_key_policy_update_refuses_an_iam_state_other_than_the_committed_role_table(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    readers, writers, words = IAM_STATES_OTHER_THAN_THE_TABLE[name]
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, [*readers, *writers], uses_of(readers, writers))
    plan = key_policy_update(after=newest_policy(readers, writers))
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and words in output, f"{name}: the update is refused: exit {code}: {output}")


@pytest.mark.parametrize("name", IAM_STATES_OTHER_THAN_THE_TABLE)
def test_the_stage_roles_named_refuses_an_iam_state_other_than_the_committed_role_table(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    readers, writers, words = IAM_STATES_OTHER_THAN_THE_TABLE[name]
    recorded(checkout, "key")
    live = named_policy(readers, writers)
    terraform_with_states(checkout, live, [*readers, *writers], uses_of(readers, writers))
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key" and words in output, f"{name}: the record is refused: exit {code}: {output}")


def test_the_iam_state_of_the_committed_role_table_passes_the_update_and_the_record(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    readers, writers = COMMITTED_READERS, COMMITTED_WRITERS
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, [*readers, *writers], uses_of(readers, writers))
    code, output = policy_review(checkout, key_policy_update(after=newest_policy(readers, writers)), capsys)
    check(code == 0, f"the update passes with the committed roles: exit {code}: {output}")
    live = named_policy(readers, writers)
    terraform_with_states(checkout, live, [*readers, *writers], uses_of(readers, writers))
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 0 and held(checkout)["stage"] == "roles-named", f"the record passes with the committed roles: exit {code}: {output}")


# m2: a statement beside the original grants that names principals of two kinds, each with an action that its kind already holds, so that the sums of the
# actions stay the approved key policy table.
def additional_use(*principals: str, condition: dict[str, Any] | None = None) -> dict[str, Any]:
    use = condition if condition is not None else first_statements()[3]["Condition"]
    return {"Sid": "AdditionalUse", "Effect": "Allow", "Principal": {"AWS": list(principals)}, "Action": ["kms:Decrypt"], "Resource": "*", "Condition": use}


MIXED_STATEMENTS: dict[str, dict[str, Any]] = {
    "the-project-user-and-a-reader": additional_use(USER_ARN, READER_ROLE),
    "a-reader-and-a-writer": additional_use(READER_ROLE, WRITER_ROLE, condition=VIA_S3),
    "the-administrator-and-a-writer": additional_use(ADMIN_ROLE, WRITER_ROLE),
}


@pytest.mark.parametrize("name", MIXED_STATEMENTS)
def test_the_key_policy_update_refuses_a_statement_that_names_two_kinds(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    plan = update_that_keeps(lambda statements: statements.insert(len(first_statements()), MIXED_STATEMENTS[name]))
    recorded(checkout, "key")
    terraform_with_states(checkout, change_of(plan, KEY_ADDRESS)["before"]["policy"], KEY_ROLES)
    code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and RENDERED in output, f"{name}: a statement of two kinds is refused: exit {code}: {output}")


@pytest.mark.parametrize("name", MIXED_STATEMENTS)
def test_the_stage_roles_named_refuses_a_statement_that_names_two_kinds(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    live = key_policy_of([*first_statements(), MIXED_STATEMENTS[name], *role_statements()])
    recorded(checkout, "key")
    terraform_with_states(checkout, live, KEY_ROLES)
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key" and RENDERED in output, f"{name}: a statement of two kinds stops the record: exit {code}: {output}")


def test_the_first_key_plan_refuses_a_statement_that_names_the_root_and_the_project_user(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    both = {"Sid": "Both", "Effect": "Allow", "Principal": {"AWS": [ROOT_ARN, USER_ARN]}, "Action": ["kms:PutKeyPolicy"], "Resource": "*"}
    code, output = admin_review(checkout, admin_key_plan(key_policy_of([*first_statements(), both])), capsys)
    check(code == 2 and RENDERED in output, f"a statement that names the root and the project user is refused: exit {code}: {output}")


# Round 3 took the exact actions out of the reader and writer statements and kept only the sum of each principal's actions; a writer statement that gives
# only Decrypt beside a statement of the writers that gives GenerateDataKey keeps those sums, and stays refused.
def test_the_stage_roles_named_refuses_a_writer_statement_without_its_actions(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    readers, writers = role_statements()
    split = {**writers, "Sid": "WritersGenerate", "Action": ["kms:GenerateDataKey"]}
    live = key_policy_of([*first_statements(), readers, {**writers, "Action": ["kms:Decrypt"]}, split])
    recorded(checkout, "key")
    terraform_with_states(checkout, live, KEY_ROLES)
    kms_key(checkout, live)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(
        code == 2 and held(checkout)["stage"] == "key" and RENDERED in output,
        f"a writer statement without its actions stops the record: exit {code}: {output}",
    )


# Round 3 took out the root's deny list of data actions (matched without case, wildcards included) for the approved key policy table; each spelling it
# refused stays refused.
ROOT_SPELLINGS: dict[str, list[str]] = {
    "a-data-action-in-lowercase": ["kms:decrypt"],
    "every-kms-action": ["kms:*"],
    "a-wildcard-of-the-data-actions": ["kms:Generate*"],
}


@pytest.mark.parametrize("name", ROOT_SPELLINGS)
def test_the_first_key_plan_refuses_every_spelling_of_a_root_data_action(checkout: Path, capsys: pytest.CaptureFixture[str], name: str) -> None:
    code, output = admin_review(checkout, admin_key_plan(granted(0, *ROOT_SPELLINGS[name])), capsys)
    check(code == 2 and RENDERED in output, f"{name} for the account root is refused: exit {code}: {output}")


def test_the_first_key_plan_refuses_a_root_statement_of_not_action(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    statements = first_statements()
    statements[0] = {**{key: value for key, value in statements[0].items() if key != "Action"}, "NotAction": ["kms:Decrypt"]}
    code, output = admin_review(checkout, admin_key_plan(key_policy_of(statements)), capsys)
    check(code == 2 and RENDERED in output, f"a root statement of NotAction is refused: exit {code}: {output}")


def test_the_first_key_plan_refuses_a_project_role_in_the_first_key_policy(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    extra = {"Sid": "Early", "Effect": "Allow", "Principal": {"AWS": [READER_ROLE]}, "Action": ["kms:Decrypt"], "Resource": "*", "Condition": VIA_S3}
    code, output = admin_review(checkout, admin_key_plan(key_policy_of([*first_statements(), extra])), capsys)
    check(
        code == 2 and RENDERED in output,
        f"a project role in the first key policy is refused: exit {code}: {output}",
    )


# --- design 4: one rendered key policy. The guard renders the one key policy that this checkout approves for the deployment and the stage
# (scripts/infrastructure/data_key_policy.py, from infra/kms_key_policy.json and infra/kms_key_roles.json) and admits a key policy only when it equals that
# rendering whole. No key path reads a Terraform file ---


def tables_only(monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory) -> None:
    """Make the checkout that runs the guard a copy with the two committed tables and no Terraform file."""
    from scripts.infrastructure import data_key_cutover

    copy = tmp_path_factory.mktemp("tables_only")
    (copy / "infra").mkdir()
    for name in ("kms_key_policy.json", "kms_key_roles.json"):
        (copy / "infra" / name).write_bytes((ROOT / "infra" / name).read_bytes())
    files = sorted(path.relative_to(copy).as_posix() for path in copy.rglob("*") if path.is_file())
    check(files == ["infra/kms_key_policy.json", "infra/kms_key_roles.json"], f"the copy holds the two tables and nothing else: {files}")
    monkeypatch.setattr(data_key_cutover, "REPO_ROOT", copy)


def test_the_first_key_plan_passes_with_no_terraform_file(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    tables_only(monkeypatch, tmp_path_factory)
    code, output = admin_review(checkout, admin_key_plan(), capsys)
    check(code == 0 and shown_policy(output) == json.loads(FIRST_POLICY), f"the first key plan passes from the two tables alone: exit {code}: {output}")


def test_the_key_policy_update_passes_with_no_terraform_file(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    tables_only(monkeypatch, tmp_path_factory)
    recorded(checkout, "key")
    terraform_with_states(checkout, FIRST_POLICY, ROLES, TWO_WRITERS)
    code, output = policy_review(checkout, key_policy_update(after=NEWEST_POLICY), capsys)
    check(code == 0 and shown_policy(output) == json.loads(NEWEST_POLICY), f"the key policy update passes from the two tables alone: exit {code}: {output}")


def test_the_stage_roles_named_is_recorded_with_no_terraform_file(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    tables_only(monkeypatch, tmp_path_factory)
    recorded(checkout, "key")
    terraform_with_states(checkout, EXACT_POLICY, ROLES, TWO_WRITERS)
    kms_key(checkout, EXACT_POLICY)
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 0 and held(checkout)["stage"] == "roles-named", f"roles-named is recorded from the two tables alone: exit {code}: {output}")


# Each side of record roles-named is compared whole with the rendering: a live key policy or a storage state that holds a statement more than the other is
# refused, even when the other side is the rendered one (plant guard-roles-named-compares-a-subset).
ONE_SIDE_WIDER = {"the-live-key-policy": ("live", "storage"), "the-storage-state": ("storage", "live")}


@pytest.mark.parametrize("name", ONE_SIDE_WIDER)
def test_the_stage_roles_named_refuses_one_side_that_holds_more_than_the_rendered_key_policy(
    checkout: Path, capsys: pytest.CaptureFixture[str], name: str
) -> None:
    extra = {"Sid": "OneSideOnly", "Effect": "Allow", "Principal": {"AWS": USER_ARN}, "Action": "kms:CreateGrant", "Resource": "*"}
    wider = key_policy_of([*json.loads(EXACT_POLICY)["Statement"], extra])
    policies = dict(zip(ONE_SIDE_WIDER[name], (wider, EXACT_POLICY), strict=True))
    recorded(checkout, "key")
    terraform_with_states(checkout, policies["storage"], ROLES, TWO_WRITERS)
    kms_key(checkout, policies["live"])
    code, output = cutover(checkout, ["record", "roles-named"], capsys)
    check(code == 2 and held(checkout)["stage"] == "key" and RENDERED in output, f"{name} with a statement more stops the record: exit {code}: {output}")
    check("OneSideOnly" not in output, f"the refusal names no Sid of the key policy under check: {output}")


def test_a_first_key_policy_with_a_renamed_sid_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    statements = first_statements()
    statements[0]["Sid"] = "RootKeyAdministration"
    code, output = admin_review(checkout, admin_key_plan(key_policy_of(statements)), capsys)
    check(code == 2 and RENDERED in output and "AccountRootAdministersTheKey" in output, f"a renamed Sid is refused: exit {code}: {output}")
    check("RootKeyAdministration" not in output, f"the refusal names no Sid of the plan, only the rendered ones: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


def test_a_first_key_policy_whose_administration_is_split_over_two_statements_is_refused(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    statements = first_statements()
    administration = statements[1]
    split = [
        {**administration, "Action": administration["Action"][:3]},
        {**administration, "Sid": "KeyAdministrationRest", "Action": administration["Action"][3:]},
    ]
    code, output = admin_review(checkout, admin_key_plan(key_policy_of([statements[0], *split, *statements[2:]])), capsys)
    check(code == 2 and RENDERED in output and "KeyAdministration" in output, f"administration split over two statements is refused: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


def first_statements_without_an_administrator() -> list[dict[str, Any]]:
    """The first key policy of a deployment with no approved state administrator, written out: no lifecycle statement, and the project user alone in the
    administration and the use for state and plans."""
    statements = first_statements()
    return [statements[0], {**statements[1], "Principal": {"AWS": [USER_ARN]}}, {**statements[3], "Principal": {"AWS": [USER_ARN]}}]


# The renderer for the deployment of these cases (example_project, dev, us-west-2), each beside the fixture written out above (not read from the tables).
RENDERER_FIXTURES: dict[str, tuple[str, tuple[str, ...], str]] = {
    "key": ("key", (READER,), FIRST_POLICY),
    "roles-named": ("roles-named", (READER,), NAMED_POLICY),
    "services-named": ("services-named", (READER,), SERVICES_POLICY),
    "parameters-named": ("parameters-named", (READER,), NEWEST_POLICY),
    "key-without-an-administrator": ("key", (), key_policy_of(first_statements_without_an_administrator())),
    "roles-named-without-an-administrator": ("roles-named", (), key_policy_of(first_statements_without_an_administrator() + role_statements())),
}


@pytest.mark.parametrize("name", RENDERER_FIXTURES)
def test_the_renderer_writes_the_key_policy_of_the_fixtures(name: str) -> None:
    from scripts.infrastructure import data_key_policy

    stage, administrators, fixture = RENDERER_FIXTURES[name]
    facts = data_key_policy.Facts(ACCOUNT, "us-west-2", "example_project", "dev", "example_project_dev", administrators)
    rendered = data_key_policy.render(data_key_policy.load(ROOT), facts, stage)
    check(
        parse_policy(json.dumps(rendered), "resource") == parse_policy(fixture, "resource"),
        f"{name}: the rendered key policy is the fixture: {json.dumps(rendered)}",
    )


def table_copy(root: Path, policy: Callable[[Any], object] | None = None, roles: Callable[[Any], object] | None = None) -> Path:
    """A checkout with the two committed tables under ``root``, each passed through its edit."""
    (root / "infra").mkdir()
    for name, edit in (("kms_key_policy.json", policy), ("kms_key_roles.json", roles)):
        table = json.loads((ROOT / "infra" / name).read_text(encoding="utf-8"))
        (root / "infra" / name).write_text(json.dumps(table if edit is None else edit(table)), encoding="utf-8")
    return root


def first_edited(table: list[dict[str, Any]], **fields: Any) -> list[dict[str, Any]]:
    return [{**table[0], **fields}, *table[1:]]


# Case 6: the key policy table is read in its closed shape, a statement table in the order infra/kms.tf writes the statements.
POLICY_TABLE_DEFECTS: dict[str, Callable[[Any], object]] = {
    "an-unknown-field": lambda table: first_edited(table, effect="Deny"),
    "a-field-missing": lambda table: [{name: value for name, value in table[0].items() if name != "condition"}, *table[1:]],
    "an-unknown-kind": lambda table: first_edited(table, principal=["service"]),
    "a-kind-twice": lambda table: first_edited(table, principal=["account_root", "account_root"]),
    "no-kind": lambda table: first_edited(table, principal=[]),
    "an-unknown-condition": lambda table: first_edited(table, condition="through_ec2"),
    "an-unknown-stage": lambda table: first_edited(table, from_stage="pre-key"),
    "a-sid-twice": lambda table: [*table, {**table[1], "action": ["kms:DescribeKey"]}],
    "a-sid-that-is-not-alphanumeric": lambda table: first_edited(table, sid="Account root"),
    "an-empty-action-list": lambda table: first_edited(table, action=[]),
    "an-action-twice": lambda table: first_edited(table, action=["kms:Describe*", "kms:Describe*"]),
    "an-action-outside-the-iam-form": lambda table: first_edited(table, action=["kms Decrypt"]),
    "a-statement-that-is-no-object": lambda table: [*table, "kms:Decrypt"],
    "no-statement": lambda table: [],
    "the-old-shape": lambda table: {"account_root": ["kms:Describe*"]},
}


@pytest.mark.parametrize("name", POLICY_TABLE_DEFECTS)
def test_a_key_policy_table_outside_its_shape_is_refused(tmp_path: Path, name: str) -> None:
    from scripts.infrastructure import data_key_policy

    root = table_copy(tmp_path, policy=POLICY_TABLE_DEFECTS[name])
    with pytest.raises(data_key_policy.PolicyRefused) as refusal:
        data_key_policy.load(root)
    check("key policy table" in str(refusal.value), f"{name}: {refusal.value}")


def switches_edited(table: dict[str, Any], **switches: Any) -> dict[str, Any]:
    return {**table, "delivery_switch": {**table["delivery_switch"], **switches}}


ROLE_TABLE_SWITCH_DEFECTS: dict[str, Callable[[Any], object]] = {
    "a-switch-that-is-not-a-bool": lambda table: switches_edited(table, github_oidc_enabled="true"),
    "a-switch-that-is-a-number": lambda table: switches_edited(table, github_oidc_plan_role_enabled=0),
    "no-switch-values": lambda table: {name: value for name, value in table.items() if name != "delivery_switch"},
    "a-switch-that-no-delivery-role-needs": lambda table: switches_edited(table, other_enabled=True),
    "a-delivery-role-whose-switch-has-no-value": lambda table: {
        **table,
        "delivery_switch": {name: value for name, value in table["delivery_switch"].items() if name != "github_oidc_plan_role_enabled"},
    },
}


@pytest.mark.parametrize("name", ROLE_TABLE_SWITCH_DEFECTS)
def test_a_role_table_whose_switches_are_outside_their_shape_is_refused(tmp_path: Path, name: str) -> None:
    from scripts.infrastructure import data_key_policy

    root = table_copy(tmp_path, roles=ROLE_TABLE_SWITCH_DEFECTS[name])
    with pytest.raises(data_key_policy.PolicyRefused) as refusal:
        data_key_policy.load(root)
    check("project role table" in str(refusal.value), f"{name}: {refusal.value}")


@pytest.mark.parametrize("name", ["kms_key_policy.json", "kms_key_roles.json"])
def test_a_table_that_writes_a_key_twice_is_refused(tmp_path: Path, name: str) -> None:
    from scripts.infrastructure import data_key_policy

    root = table_copy(tmp_path)
    path = root / "infra" / name
    text = path.read_text(encoding="utf-8")
    path.write_text(
        text.replace('"from_stage"', '"from_stage": "key", "from_stage"', 1) if name == "kms_key_policy.json" else '{"lakehouse_role": {}, ' + text[1:]
    )
    with pytest.raises(data_key_policy.PolicyRefused):
        data_key_policy.load(root)


def test_a_key_policy_table_outside_its_shape_stops_the_review(
    checkout: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path_factory: pytest.TempPathFactory
) -> None:
    from scripts.infrastructure import data_key_cutover

    monkeypatch.setattr(data_key_cutover, "REPO_ROOT", table_copy(tmp_path_factory.mktemp("repository"), policy=POLICY_TABLE_DEFECTS["an-unknown-stage"]))
    code, output = admin_review(checkout, admin_key_plan(), capsys)
    check(code == 2 and "key policy table" in output, f"a key policy table outside its shape stops the review: exit {code}: {output}")
    check(not (checkout / PLAN_RECORD).exists(), "a refused plan is not recorded as reviewed")


@pytest.mark.parametrize(
    "stage,before",
    ids=["key", "roles-named", "services-named"],
    argvalues=[("key", FIRST_POLICY), ("roles-named", NAMED_POLICY), ("services-named", SERVICES_POLICY)],
)
def test_service_update(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str, before: str) -> None:
    recorded(checkout, stage)
    terraform_with_states(checkout, before, KEY_ROLES)
    code, output = policy_review(checkout, key_policy_update(before), capsys)
    check(code == 0 and shown_policy(output) == json.loads(NEWEST_POLICY), output)


@pytest.mark.parametrize(
    "fault",
    [
        "old",
        "before",
        "missing",
        "wide",
        "region",
        "source",
        "mixed",
        "scaling",
        "extra",
        "latest",
        "no-parameters",
        "all-parameters",
        "another-folder",
        "parameter-account",
        "reader-encrypts",
    ],
)
def test_service_update_refusal(checkout: Path, capsys: pytest.CaptureFixture[str], fault: str) -> None:
    recorded(checkout, "parameters-named" if fault == "latest" else "key")
    terraform_with_states(checkout, FIRST_POLICY, KEY_ROLES)
    rows = service_statements()
    if fault == "old":
        rows.clear()
    if fault == "missing":
        rows.pop()
    if fault == "wide":
        rows[5]["Condition"]["ArnLike"]["kms:EncryptionContext:aws:logs:arn"] = "*"
    if fault == "region":
        rows[5]["Principal"]["Service"] = ["logs.us-east-1.amazonaws.com"]
    if fault == "source":
        del rows[-1]["Condition"]
    if fault == "mixed":
        rows[5]["Principal"]["AWS"] = [USER_ARN]
    if fault == "scaling":
        rows[0]["Principal"]["AWS"] = [*rows[0]["Principal"]["AWS"], USER_ARN]
    if fault == "extra":
        rows.append({**rows[0], "Sid": "Extra"})
    parameters = parameter_statements()
    if fault == "no-parameters":
        parameters.clear()
    if fault == "all-parameters":
        del parameters[0]["Condition"]["ArnLike"]
    if fault == "another-folder":
        parameters[1]["Condition"]["ArnLike"]["kms:EncryptionContext:PARAMETER_ARN"] = f"arn:aws:ssm:us-west-2:{ACCOUNT}:parameter/*"
    if fault == "parameter-account":
        del parameters[1]["Condition"]["StringEquals"]["kms:CallerAccount"]
    if fault == "reader-encrypts":
        parameters[0]["Action"].append("kms:Encrypt")
    after = key_policy_of(first_statements() + role_statements() + rows + parameters)
    code, output = policy_review(checkout, key_policy_update(NAMED_POLICY if fault == "before" else FIRST_POLICY, after), capsys)
    check(code == 2 and ("stage" if fault == "latest" else RENDERED) in output, output)


def test_service_in_first_policy(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, output = admin_review(checkout, admin_key_plan(key_policy_of([*first_statements(), service_statements()[5]])), capsys)
    check(code == 2 and RENDERED in output, output)


@pytest.mark.parametrize("stage", ["services-named", "parameters-named"])
@pytest.mark.parametrize("fault", ["none", "state", "live", "role", "output", "old"])
def test_service_record(checkout: Path, capsys: pytest.CaptureFixture[str], fault: str, stage: str) -> None:
    recorded(checkout, "key")
    wanted, older = (SERVICES_POLICY, NAMED_POLICY) if stage == "services-named" else (NEWEST_POLICY, SERVICES_POLICY)
    wider = key_policy_of([*json.loads(wanted)["Statement"], {**first_statements()[0], "Sid": "Extra"}])
    policy = older if fault == "old" else wanted
    terraform_with_states(checkout, wider if fault == "state" else policy, KEY_ROLES, missing_host=fault == "role", wrong_output=fault == "output")
    kms_key(checkout, wider if fault == "live" else policy)
    code, output = cutover(checkout, ["record", stage], capsys)
    if fault == "none":
        check(code == 0 and held(checkout)["stage"] == stage, output)
    else:
        check(code == 2 and held(checkout)["stage"] == "key" and ("IAM state" if fault in ("role", "output") else RENDERED) in output, output)


# An IAM state from before the parameter role lists existed: its output names the three service kinds, and the roles that only use a parameter may be missing.
@pytest.mark.parametrize(("stage", "passes"), [("services-named", True), ("parameters-named", False)])
def test_each_stage_needs_only_the_roles_that_its_statements_name(checkout: Path, capsys: pytest.CaptureFixture[str], stage: str, passes: bool) -> None:
    recorded(checkout, "key")
    policy = SERVICES_POLICY if stage == "services-named" else NEWEST_POLICY
    terraform_with_states(checkout, policy, KEY_ROLES, kinds=("volume_role", "log_role", "alert_publisher_role"))
    kms_key(checkout, policy)
    code, output = cutover(checkout, ["record", stage], capsys)
    check((code == 0) is passes and (passes or "IAM state" in output), f"{stage} with an IAM state without the parameter roles: exit {code}: {output}")


@pytest.mark.parametrize("site", ["first", "update", "record"])
def test_service_administrator(checkout: Path, capsys: pytest.CaptureFixture[str], site: str) -> None:
    name = "example_project_ecs_host_dev"
    principal = f"role/{name}"
    recorded(checkout, "pre-key" if site == "first" else "key")
    other_administrator(principal, f"arn:aws:sts::{ACCOUNT}:assumed-role/{name}/owner")(checkout)
    first = first_statements(administrator=f"arn:aws:iam::{ACCOUNT}:{principal}")
    policy = key_policy_of(first + role_statements() + ([*service_statements(), *parameter_statements()] if site == "update" else []))
    if site == "first":
        code, output = cutover(checkout, ["check-key-plan", "--admin-profile", ADMIN, saved(checkout, administrator_key_plan(principal)())], capsys)
    else:
        terraform_with_states(checkout, policy, KEY_ROLES)
        if site == "record":
            kms_key(checkout, policy)
            code, output = cutover(checkout, ["record", "roles-named"], capsys)
        else:
            plan = key_policy_update(key_policy_of(first), policy)
            plan["variables"]["terraform_state_admin_principals"] = {"value": [principal]}
            code, output = policy_review(checkout, plan, capsys)
    check(code == 2 and "separate identities" in output, output)


@pytest.mark.parametrize("fault", ["mixed", "service", "role", "parameter", "order", "repeat", "size"])
def test_service_loader(tmp_path: Path, fault: str) -> None:
    from scripts.infrastructure import data_key_policy as policy

    def edit(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if fault == "mixed":
            rows[-3]["principal"].append("project_user")
        if fault == "service":
            rows[-3]["condition"] = "none"
        if fault == "role":
            rows[4]["condition"] = "none"
        if fault == "parameter":
            rows[-2]["condition"] = "through_s3"
        if fault == "order":
            rows.reverse()
        if fault == "size":
            rows[0]["sid"] = "X" * 32768
        return rows

    def roles(table: dict[str, Any]) -> dict[str, Any]:
        if fault == "repeat":
            table["volume_role"] = ["ecs_host", "ecs_host"]
        return table

    root = table_copy(tmp_path, edit, roles)
    with pytest.raises(policy.PolicyRefused, match="32768" if fault == "size" else "table"):
        policy.render(policy.load(root), policy.Facts(**policy.GOLDEN_STORAGE, administrators=()), "key")


@pytest.mark.parametrize("stage", [None, "pre-key", "key", "roles-named", "services-named", "parameters-named"])
def test_service_inputs(checkout: Path, stage: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.infrastructure import render_project_config as config

    recorded(checkout, stage)
    monkeypatch.setattr(config, "REPO_ROOT", checkout)
    _, iam = config.load_configuration(checkout / ".env")
    preparation = {"data_key_enabled": True, "data_key_services": ["host_root", "budget_alerts"]}
    inputs = config.derive_environment_inputs(preparation, iam, config.stand_in_data_key)
    check(inputs["data_key_services"] == ["budget_alerts", "host_root"], "a render with the stand-in key needs no record")
    with pytest.raises(config.ConfigurationError, match="once among host_root, budget_alerts"):
        config.derive_environment_inputs({**preparation, "data_key_services": ["logs"]}, iam, config.stand_in_data_key)
    if stage in ("services-named", "parameters-named"):
        inputs = config.derive_environment_inputs(preparation, iam, lambda _: KEY)
        check(inputs["data_key_services"] == ["budget_alerts", "host_root"], "Terraform orders sets of strings")
        with pytest.raises(config.ConfigurationError):
            config.require_service_key(checkout, ["host_root"], OTHER_KEY)
        config.require_service_key(checkout, ["logs"], KEY, ("volumes", "logs"))
    else:
        with pytest.raises(config.ConfigurationError, match="services-named"):
            config.derive_environment_inputs(preparation, iam, lambda _: KEY)
        with pytest.raises(config.ConfigurationError, match="services-named"):
            config.require_service_key(checkout, ["logs"], KEY, ("volumes", "logs"))
    with pytest.raises(config.ConfigurationError, match="once among host_root, budget_alerts"):
        config.require_service_key(checkout, ["logs"], KEY)
    for services in (["host_root"], ["logs", "logs"], "logs"):
        with pytest.raises(config.ConfigurationError, match="once among volumes, logs"):
            config.require_service_key(checkout, services, KEY, ("volumes", "logs"))


def test_service_default_cannot_enable_the_key() -> None:
    from scripts.infrastructure import render_project_config as config

    value = ["host_root"]
    plan = {
        "complete": True,
        "variables": {"data_key_services": {"value": value}},
        "configuration": {"root_module": {"variables": {"data_key_services": {"default": value}}}},
    }
    with pytest.raises(config.ConfigurationError, match="data_key_services"):
        config.verify_plan_variables(plan, {}, {})


# --- the writer stacks: an apply that hands a task the data key waits until the key policy names the roles ---


def writer_plan(key: str | None) -> dict[str, Any]:
    """A saved plan of the jobs or the services stack: its data key input, null while no task takes the key."""
    return {"complete": True, "errored": False, "variables": {"data_key_arn": {} if key is None else {"value": key}}, "resource_changes": []}


@pytest.mark.parametrize("stack", ["jobs", "services"])
@pytest.mark.parametrize("stage", [None, "pre-key", "key"], ids=["no-record", "pre-key", "key"])
def test_a_writer_stack_that_carries_the_key_is_not_applied_before_the_roles_are_named(
    checkout: Path, capsys: pytest.CaptureFixture[str], stack: str, stage: str | None
) -> None:
    recorded(checkout, stage)
    code, output = cutover(checkout, ["check-apply", "--stack", stack, saved(checkout, writer_plan(KEY))], capsys)
    check(code == 2 and f"the recorded stage is {stage or 'none'}" in output, f"the {stack} apply at {stage}: exit {code}: {output}")
    check("roles-named or services-named" in output and KEY not in output, f"the refusal names the stages and no key: {output}")


@pytest.mark.parametrize("stack", ["jobs", "services"])
@pytest.mark.parametrize("stage", ["roles-named", "services-named", "parameters-named"])
def test_a_writer_stack_that_carries_the_recorded_key_is_applied_once_the_roles_are_named(
    checkout: Path, capsys: pytest.CaptureFixture[str], stack: str, stage: str
) -> None:
    recorded(checkout, stage)
    code, output = cutover(checkout, ["check-apply", "--stack", stack, saved(checkout, writer_plan(KEY))], capsys)
    check(code == 0, f"the {stack} apply at {stage}: exit {code}: {output}")
    code, output = cutover(checkout, ["check-apply", "--stack", stack, saved(checkout, writer_plan(OTHER_KEY))], capsys)
    check(code == 2 and "another key" in output, f"the {stack} apply with another key at {stage}: exit {code}: {output}")


@pytest.mark.parametrize("stack", ["jobs", "services"])
def test_a_writer_stack_without_the_key_needs_no_stage(checkout: Path, capsys: pytest.CaptureFixture[str], stack: str) -> None:
    recorded(checkout, None)
    code, output = cutover(checkout, ["check-apply", "--stack", stack, saved(checkout, writer_plan(None))], capsys)
    check(code == 0, f"the {stack} apply without the key: exit {code}: {output}")


# --- the retention options: a storage plan made without them removes the lifecycle rules that they add ---

RETENTION_OPTIONS = {
    "expire_athena_results": "--athena-retention",
    "expire_replaced_mlflow_versions": "--mlflow-retention",
    "expire_prometheus_blocks": "--prometheus-history-retention",
    "clear_prometheus_delete_markers": "--prometheus-history-retention",
}


def lifecycle_plan(before: list[str], after: list[str] | None) -> dict[str, Any]:
    """A saved storage plan that changes only the lifecycle rules: ``before`` and ``after`` name the retention rules beside the rule that stays. ``after``
    is None for rules that the plan does not know."""
    plan = document({LIFECYCLE: ["update"]})
    change = change_of(plan, LIFECYCLE)
    kept = change["before"]["rule"]
    change["before"]["rule"] = [*kept, *({**kept[0], "id": rule} for rule in before)]
    change["after"]["rule"] = [*kept, *({**kept[0], "id": rule} for rule in after or [])]
    if after is None:
        del change["after"]["rule"]
        change["after_unknown"] = {"rule": True}
    return plan


@pytest.mark.parametrize("rule", RETENTION_OPTIONS)
@pytest.mark.parametrize("stage", ["key", "services-named"])
def test_a_storage_plan_that_only_removes_a_retention_rule_is_refused_by_name(
    checkout: Path, capsys: pytest.CaptureFixture[str], rule: str, stage: str
) -> None:
    recorded(checkout, stage)
    code, output = apply_check(checkout, lifecycle_plan(list(RETENTION_OPTIONS), [name for name in RETENTION_OPTIONS if name != rule]), capsys)
    named = {option for option in RETENTION_OPTIONS.values() if option in output}
    check(code == 2 and rule in output and named == {RETENTION_OPTIONS[rule]}, f"the plan without {rule}: exit {code}: {output}")


def test_a_storage_plan_that_adds_or_keeps_the_retention_rules_passes(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    rules = list(RETENTION_OPTIONS)
    for name, plan in {
        "adds": lifecycle_plan([], rules),
        "adds the second": lifecycle_plan(rules[:1], rules[:2]),
        "changes nothing": document({LIFECYCLE: ["no-op"]}),
    }.items():
        code, output = apply_check(checkout, plan, capsys)
        check(code == 0, f"a plan that {name}: exit {code}: {output}")


def test_retention_rules_that_a_plan_does_not_know_count_as_removed(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "key")
    code, output = apply_check(checkout, lifecycle_plan(["expire_prometheus_blocks"], None), capsys)
    check(code == 2 and "--prometheus-history-retention" in output, f"rules known only after the apply: exit {code}: {output}")


def test_the_enforcement_plan_without_the_retention_options_names_them(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    recorded(checkout, "services-named")
    plan = enforcing()
    plan["resource_changes"] += lifecycle_plan(list(RETENTION_OPTIONS), [])["resource_changes"]
    code, output = apply_check(checkout, plan, capsys)
    check(code == 2 and all(option in output for option in RETENTION_OPTIONS.values()), f"the last step without the options: exit {code}: {output}")


def test_the_guide_gives_the_retention_options_on_every_full_storage_plan_and_apply() -> None:
    """A full storage plan without them removes the rules, and its apply is refused. A targeted plan of the key takes none: its inputs are the defaults.
    The plan of the owner order runs on a bucket with no retention rule yet, so its step names the options for a bucket that has one."""
    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    options = sorted(set(RETENTION_OPTIONS.values()))
    first = next(line for line in text.splitlines() if "--before-data-key plan -out" in line)
    check(all(f"`{option}`" in first for option in options) and "to its apply" in first, f"the owner order names {options}: {first}")
    cutover_steps = text[text.index("## Data key cutover") : text.index("## Service encryption")]
    commands = re.findall(r"`(bash scripts/infrastructure/terraform\.sh [^`]*?(?:plan (?:-target=\S+ )*-out <[^>]+>|apply <the saved plan>))`", cutover_steps)
    storage = [command for command in commands if not re.search(r"--(?:iam|platform|jobs|services|alerts)\b", command)]
    full = [command for command in storage if "-target=" not in command]
    check(len(full) == 6, f"the log target, the requirement and the way back each plan and apply: {full}")
    check([command for command in full if not all(option in command for option in options)] == [], f"each names {options}: {full}")
    check([command for command in storage if "-target=" in command and "retention" in command] == [], "a targeted key plan takes no retention option")


def test_the_guard_knows_the_option_of_each_retention_rule() -> None:
    """The storage stack's own tests name exactly the rules that each retention input adds. The guard names the same rules, each with its option."""
    from scripts.infrastructure import data_key_cutover

    check(dict(data_key_cutover.RETENTION_RULES) == RETENTION_OPTIONS, f"the rules of the guard: {data_key_cutover.RETENTION_RULES}")


# --- a pending logging record: the retry renders the reader that the stopped apply recorded ---


def logging_record(root: Path, status: str, reader: str = READER) -> None:
    path = root / "plans/access_logging/access_logging.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"access_logging_reader_principals": [reader], "deployment": deployment_digest(BUCKET, ACCOUNT), "status": status}))


@pytest.mark.parametrize("status", ["pending", "verified"])
def test_a_render_carries_the_recorded_reader(checkout: Path, capsys: pytest.CaptureFixture[str], status: str) -> None:
    logging_record(checkout, status)
    code = access_logging.main(["--root", str(checkout), "resolve"])
    check(code == 0 and capsys.readouterr().out == f"{READER}\n", f"the reader of a {status} record is rendered")


def test_a_pending_reader_is_no_approval(checkout: Path, capsys: pytest.CaptureFixture[str]) -> None:
    logging_record(checkout, "pending")
    code = access_logging.main(["--root", str(checkout), "resolve", "--access-logging", "role/another_admin"])
    check(code == 0 and capsys.readouterr().out == "role/another_admin\n", "a given reader is compared with a verified record only")
    recorded(checkout, "key")
    code, output = apply_check(checkout, document(MOVE), capsys)
    check(code == 2 and "--access-logging role/NAME" in output, f"the logging apply still needs the option: exit {code}: {output}")


@pytest.mark.parametrize("review", ["check-key-plan", "check-key-policy-plan"])
def test_a_key_review_accepts_the_pending_reader_that_the_render_carries(checkout: Path, capsys: pytest.CaptureFixture[str], review: str) -> None:
    """The reviews compare the inputs of the plan with the wrapper's render, so both read a pending record the same way."""
    if review == "check-key-plan":
        recorded(checkout, "pre-key")
        approved_state(checkout)
        plan = key_document([key_create(), alias_create()], terraform_state_enabled=True, terraform_state_admin_principals=[READER])
    else:
        recorded(checkout, "key")
        terraform_with_states(checkout, FIRST_POLICY, [*KEY_ROLES, ADMIN_ROLE])
        plan = key_policy_update()
    logging_record(checkout, "pending")
    without, output = cutover(checkout, [review, saved(checkout, plan)], capsys)
    check(without == 2, f"a plan without the recorded reader is not the plan of this render: exit {without}: {output}")
    plan["variables"].update(access_logging_enabled={"value": True}, access_logging_reader_principals={"value": [READER]})
    code, output = cutover(checkout, [review, saved(checkout, plan)], capsys)
    check(code == 0, f"the plan of the wrapper's render passes: exit {code}: {output}")
