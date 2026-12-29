"""Every IAM policy of the IAM stack is read by the data bucket key check, and the Terraform-only writers name the data key.

The IAM stack grants kms:Decrypt and kms:GenerateDataKey on the data bucket key to each role whose policies read or write the bucket (infra/iam/data_key.tf).
That file lists every ``aws_iam_role_policy`` and ``aws_iam_policy`` resource of the stack once. A policy resource that is not listed there is a role the check
never sees, so it would reach the bucket without a key grant. Each case plants a defect in a copy of the text and expects the check to name it. These cases
read Terraform files, so they stay outside the key path of tests/test_data_key_coverage.py, whose scan refuses any Terraform file name.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts.infrastructure.secret_metadata_structure import string_end
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
IAM_STACK = ROOT / "infra" / "iam"
DATA_KEY_FILE = "data_key.tf"
POLICY_RESOURCE = re.compile(r'^resource "(aws_iam_role_policy|aws_iam_policy)" "(\w+)"', re.MULTILINE)
ATTACHMENT_RESOURCE = re.compile(
    r'^resource "(aws_iam_role_policy_attachments?(?:_exclusive)?|aws_iam_role_policies_exclusive|aws_iam_policy_attachment)" "(\w+)"', re.MULTILINE
)
LISTED_ATTACHMENTS = ("aws_iam_role_policy_attachment.airflow_launch_lineage_read", "aws_iam_role_policy_attachment.bronze_writer")
INLINE_POLICY_BLOCK = re.compile(r"^\s+inline_policy\s*\{", re.MULTILINE)


def found(match: re.Match[str] | None, message: str) -> re.Match[str]:
    """The match, or a test failure that says what the file lacks."""
    if match is None:
        raise AssertionError(message)
    return match


def stack_texts(directory: Path = IAM_STACK) -> dict[str, str]:
    """The text of every Terraform file of the stack folder, by file name (no test file, no nested folder)."""
    return {path.name: path.read_text(encoding="utf-8") for path in sorted(directory.glob("*.tf"))}


def code_of(text: str) -> str:
    """The Terraform text without its comments (``#``, ``//`` and ``/* */``), so a commented-out resource or listing counts as absent. A string stays whole."""
    code, position = [], 0
    while position < len(text):
        if text[position] == '"':
            end = string_end(text, position)
            code.append(text[position:end])
        elif text.startswith("/*", position):
            close = text.find("*/", position + 2)
            end = len(text) if close < 0 else close + 2
        elif text[position] == "#" or text.startswith("//", position):
            line_end = text.find("\n", position)
            end = len(text) if line_end < 0 else line_end
        else:
            end = position + 1
            code.append(text[position])
        position = end
    return "".join(code)


def unlisted_policy_resources(texts: dict[str, str]) -> list[str]:
    """Policy resources of the stack that data_key.tf does not list, as ``type.name``. A listed resource must exist too. Comments count as absent."""
    texts = {file: code_of(text) for file, text in texts.items()}
    listing = texts[DATA_KEY_FILE]
    defined = {f"{kind}.{name}" for file, text in texts.items() if file != DATA_KEY_FILE for kind, name in POLICY_RESOURCE.findall(text)}
    unlisted = sorted(resource for resource in defined if not re.search(rf"{re.escape(resource)}(?!\w)", listing))
    unknown = sorted(
        f"{item} (listed, not defined)"
        for item in set(re.findall(r"\b(aws_iam_role_policy\.\w+|aws_iam_policy\.\w+)", listing)) - defined
        if not item.startswith("aws_iam_role_policy.data_key")
    )
    return unlisted + unknown


def unseen_attachments(texts: dict[str, str]) -> list[str]:
    """A policy attached to a role in a way the listing does not read.

    Two managed policies attach, each through its own ``aws_iam_role_policy_attachment``: the bronze policies (``bronze_writer``) and the lineage reads of the
    launch role (``airflow_launch_lineage_read``).
    """
    found = []
    for file, text in {file: code_of(text) for file, text in texts.items()}.items():
        if file == DATA_KEY_FILE:
            continue
        found += [f"{file}: {kind}.{name}" for kind, name in ATTACHMENT_RESOURCE.findall(text) if f"{kind}.{name}" not in LISTED_ATTACHMENTS]
        found += [f"{file}: inline_policy block" for _ in INLINE_POLICY_BLOCK.findall(text)]
    return found


def test_every_policy_resource_of_the_iam_stack_is_listed() -> None:
    texts = stack_texts()
    check(not unlisted_policy_resources(texts), f"data_key.tf misses policy resources: {unlisted_policy_resources(texts)}")
    check(not unseen_attachments(texts), f"a policy reaches a role by a way data_key.tf does not read: {unseen_attachments(texts)}")


def test_a_planted_role_policy_without_a_listing_is_found() -> None:
    texts = stack_texts()
    texts["planted_role.tf"] = 'resource "aws_iam_role_policy" "planted_reader" {\n  role = aws_iam_role.planted.name\n  policy = "{}"\n}\n'
    check(
        unlisted_policy_resources(texts) == ["aws_iam_role_policy.planted_reader"], f"the planted role policy was not named: {unlisted_policy_resources(texts)}"
    )


def test_a_planted_managed_policy_without_a_listing_is_found() -> None:
    texts = stack_texts()
    texts["planted_managed.tf"] = 'resource "aws_iam_policy" "planted_managed" {\n  policy = "{}"\n}\n'
    check(
        unlisted_policy_resources(texts) == ["aws_iam_policy.planted_managed"], f"the planted managed policy was not named: {unlisted_policy_resources(texts)}"
    )


def test_a_listing_of_a_policy_that_does_not_exist_is_found() -> None:
    texts = stack_texts()
    texts[DATA_KEY_FILE] += "\nlocals {\n  renamed_away = aws_iam_role_policy.renamed_away.policy\n}\n"
    check(
        unlisted_policy_resources(texts) == ["aws_iam_role_policy.renamed_away (listed, not defined)"],
        f"the stale listing was not named: {unlisted_policy_resources(texts)}",
    )


@pytest.mark.parametrize("comment", ["# ", "// ", "/* ", "#"])
def test_a_commented_out_listing_counts_as_missing(comment: str) -> None:
    texts = stack_texts()
    line = next(item for item in texts[DATA_KEY_FILE].splitlines() if '"polaris_task" = { role =' in item)
    closing = " */" if comment == "/* " else ""
    texts[DATA_KEY_FILE] = texts[DATA_KEY_FILE].replace(line, f"    {comment}{line.strip()}{closing}", 1)
    check(
        unlisted_policy_resources(texts) == ["aws_iam_role_policy.polaris_task"], f"the commented-out listing was counted: {unlisted_policy_resources(texts)}"
    )


def test_a_commented_out_policy_resource_is_not_a_definition() -> None:
    texts = stack_texts()
    texts["planted_comment.tf"] = '# resource "aws_iam_role_policy" "planted_reader" {\n'
    check(not unlisted_policy_resources(texts), f"a commented-out resource was counted as defined: {unlisted_policy_resources(texts)}")


@pytest.mark.parametrize("kept", ['"${root == "" ? "*" : "manifests/*"}"', '"${root == "" ? "#" : "a//b"}"'])
def test_a_comment_sign_in_a_string_of_an_expression_starts_no_comment(kept: str) -> None:
    text = f'locals {{\n  arn = {kept}\n}}\nresource "aws_iam_policy" "after" {{\n}}\n'
    check(code_of(text) == text, f"text after a string was taken for a comment: {code_of(text)!r}")


@pytest.mark.parametrize("marker", ["$${", "%%{", "a$${b"])
def test_an_escaped_expression_sign_in_a_string_hides_no_commented_out_listing(marker: str) -> None:
    texts = stack_texts()
    line = next(item for item in texts[DATA_KEY_FILE].splitlines() if '"polaris_task" = { role =' in item)
    texts[DATA_KEY_FILE] = f'locals {{\n  marker = "{marker}"\n}}\n' + texts[DATA_KEY_FILE].replace(line, f"    # {line.strip()}", 1)
    check(
        unlisted_policy_resources(texts) == ["aws_iam_role_policy.polaris_task"], f"the commented-out listing was counted: {unlisted_policy_resources(texts)}"
    )


def test_the_grant_check_message_names_no_role() -> None:
    text = (IAM_STACK / DATA_KEY_FILE).read_text(encoding="utf-8")
    block = found(re.search(r'output "data_key_gaps" \{(.*?)\n\}', text, re.DOTALL), "data_key.tf holds no data_key_gaps output").group(1)
    message = found(re.search(r'error_message\s*=\s*"([^"]*)"', block), "the data_key_gaps check has no message").group(1)
    check("${" not in message and "%{" not in message, "the precondition message interpolates live values; it must point to the output instead")


def test_a_planted_attachment_and_an_inline_block_are_found() -> None:
    texts = stack_texts()
    texts["planted_attachment.tf"] = (
        'resource "aws_iam_role_policy_attachment" "planted" {\n  role = "x"\n}\nresource "aws_iam_role" "r" {\n  inline_policy {\n  }\n}\n'
    )
    check(
        unseen_attachments(texts) == ["planted_attachment.tf: aws_iam_role_policy_attachment.planted", "planted_attachment.tf: inline_policy block"],
        f"{unseen_attachments(texts)}",
    )


@pytest.mark.parametrize("name", ["airflow_launch_records_read", "airflow_launch_lineage", "bronze_writer_extra"])
def test_an_attachment_of_another_policy_beside_the_listed_ones_is_found(name: str) -> None:
    texts = stack_texts()
    texts["airflow_launch.tf"] += f'\nresource "aws_iam_role_policy_attachment" "{name}" {{\n  role = aws_iam_role.airflow_launch_task[0].name\n}}\n'
    check(unseen_attachments(texts) == [f"airflow_launch.tf: aws_iam_role_policy_attachment.{name}"], f"{unseen_attachments(texts)}")


def test_the_mlflow_server_names_the_data_key() -> None:
    """The MLflow server has no write call in this repository: its task definition hands the key to the server's S3 uploads."""
    check("MLFLOW_S3_UPLOAD_EXTRA_ARGS" in (ROOT / "infra" / "services" / "mlflow.tf").read_text(encoding="utf-8"), "the MLflow server names the key")
