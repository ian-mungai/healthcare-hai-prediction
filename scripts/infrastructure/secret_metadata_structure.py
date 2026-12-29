"""The exact structure that the source check accepts for the secret metadata module and its root.

The module is the one place that declares a Parameter Store parameter, so the check does not look for forbidden words in it: it compares the tokens of each
reviewed file (comments and white space ignored) with the reviewed text below. In the module folder and the root folder (``infra/secrets``) the set of files is
exact, in both formats (``.tf`` and ``.tf.json``), and so is the set of declarations: the module files and the root's provider, versions and outputs match the
reviewed text token for token, the root's call of the module and its import block match, its locals are the one map of variable references, and its
variable file holds variable blocks only. Any other token, block, file or call of the module is an offender, however it is written. A change of the module
or of its call is therefore a change of this file, which goes through review. The ordinary check (no secret or parameter declaration in any Terraform file)
stays active for every other file.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

WORD = re.compile(r"[A-Za-z0-9_.\-]+")
MODULE_FOLDER = "infra/modules/secret_metadata"
ROOT_FOLDER = "infra/secrets"
ROOT_FILES = ("main.tf", "variables.tf", "versions.tf", "outputs.tf")
VARIABLE_REFERENCE = re.compile(r"var\.[a-z0-9_]+")
MODULE_MAIN = f"{MODULE_FOLDER}/main.tf"

REVIEWED_MAIN = (
    'locals { first_write = { key_id = "alias/aws/ssm" , value_wo_version = 1 } } ephemeral "aws_ssm_parameter" "secret" { '
    'for_each = var.secret_names arn = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${each.value}" '
    'with_decryption = true } resource "aws_ssm_parameter" "secret" { for_each = var.secret_names name = each.value type = '
    '"SecureString" value_wo = ephemeral.aws_ssm_parameter.secret [ each.key ] .value value_wo_version = lookup ( '
    "var.writes , each.key , local.first_write ) .value_wo_version key_id = lookup ( var.writes , each.key , "
    "local.first_write ) .key_id lifecycle { prevent_destroy = true precondition { condition = startswith ( each.value , "
    '"/${var.project_name}/" ) & & ! startswith ( lower ( each.value ) , "/aws" ) & & ! startswith ( lower ( each.value ) '
    ', "/ssm" ) error_message = "A secret name must be under the project prefix and outside /aws and /ssm." } precondition '
    '{ condition = length ( var.writes ) = = 0 | | contains ( keys ( var.writes ) , each.key ) error_message = "The writes '
    "name some secrets and miss this one, so it would lose its key. Run the root with "
    'scripts/infrastructure/secret_metadata_apply.py." } } }'
)

REVIEWED_VARIABLES = (
    'variable "secret_names" { description = "Parameter Store names by key; the module owns the metadata of each parameter '
    'and never its value." type = map ( string ) } variable "project_name" { description = "Underscore project identifier; '
    'every name must be under /<project_name>/." type = string } variable "writes" { description = "KMS key and '
    "value_wo_version of each parameter, by the keys of secret_names. Empty: the AWS managed key of Parameter Store and "
    'version 1." type = map ( object ( { key_id = string , value_wo_version = number } ) ) default = { } nullable = false '
    '} variable "aws_region" { description = "Region of the parameters." type = string } variable "expected_account_id" { '
    'description = "Account of the parameters, for the ARN that the ephemeral read uses." type = string }'
)

REVIEWED_VERSIONS = 'terraform { required_version = "~> 1.16.1" required_providers { aws = { source = "hashicorp/aws" version = "~> 6.0" } } }'

REVIEWED_ROOT_MODULE = (
    'module "secret_metadata" { source = "../modules/secret_metadata" secret_names = local.secret_names project_name = '
    "var.project_name aws_region = var.aws_region expected_account_id = var.expected_account_id writes = var.writes }"
)

REVIEWED_ROOT_IMPORT = "import { for_each = local.secret_names to = module.secret_metadata.aws_ssm_parameter.secret [ each.key ] id = each.value }"


def string_end(text: str, start: int) -> int:
    """The index after the string literal that starts at ``start``, with its ``${...}`` and ``%{...}`` expressions (which hold
    strings of their own). ``$${`` and ``%%{`` are plain text."""
    index = start + 1
    while index < len(text):
        char = text[index]
        if char == "\\":
            index += 2
        elif char == '"':
            return index + 1
        elif text.startswith(("$${", "%%{"), index):
            index += 3
        elif text.startswith(("${", "%{"), index):
            depth, index = 1, index + 2
            while index < len(text) and depth:
                if text[index] == '"':
                    index = string_end(text, index)
                    continue
                depth += (text[index] == "{") - (text[index] == "}")
                index += 1
        else:
            index += 1
    return len(text)


def tokens(text: str) -> list[str]:
    """The tokens of a Terraform file without comments and white space: string literals whole, words, numbers and each other character alone."""
    found: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char.isspace():
            index += 1
        elif char == "#" or text.startswith("//", index):
            index = text.find("\n", index) if "\n" in text[index:] else len(text)
        elif text.startswith("/*", index):
            end = text.find("*/", index + 2)
            index = len(text) if end < 0 else end + 2
        elif char == '"':
            end = string_end(text, index)
            found.append(text[index:end])
            index = end
        elif word := WORD.match(text, index):
            found.append(word.group(0))
            index = word.end()
        else:
            found.append(char)
            index += 1
    return found


def blocks(found: list[str], head: str) -> list[str]:
    """Every block that starts with the word ``head``, as its tokens joined by one space."""
    result = []
    for start, word in enumerate(found):
        if word != head or "{" not in found[start:]:
            continue
        depth = 0
        for end in range(start + found[start:].index("{"), len(found)):
            depth += (found[end] == "{") - (found[end] == "}")
            if depth == 0:
                result.append(" ".join(found[start : end + 1]))
                break
    return result


REVIEWED_ROOT_PROVIDER = (
    'provider "aws" { profile = var.aws_profile region = var.aws_region allowed_account_ids = [ var.expected_account_id ] '
    "default_tags { tags = { Project = var.project_name Environment = var.environment } } }"
)

REVIEWED_ROOT_VERSIONS = 'terraform { required_version = "~> 1.16.1" required_providers { aws = { source = "hashicorp/aws" version = "~> 6.0" } } }'

REVIEWED_ROOT_OUTPUTS = (
    'output "secret_parameter_names" { description = "The names of the parameters this root owns the metadata of, sorted. No '
    'value." value = sort ( values ( local.secret_names ) ) }'
)


REVIEWED_MODULE_FILES = {
    f"{MODULE_FOLDER}/main.tf": REVIEWED_MAIN,
    f"{MODULE_FOLDER}/variables.tf": REVIEWED_VARIABLES,
    f"{MODULE_FOLDER}/versions.tf": REVIEWED_VERSIONS,
}
REVIEWED_ROOT_FILES = {f"{ROOT_FOLDER}/versions.tf": REVIEWED_ROOT_VERSIONS, f"{ROOT_FOLDER}/outputs.tf": REVIEWED_ROOT_OUTPUTS}


def calls_module(found: list[str]) -> bool:
    """True when the tokens hold ``source = "<path that names the module>"``."""
    return any(found[index] == "source" and found[index + 1] == "=" and "secret_metadata" in found[index + 2] for index in range(len(found) - 2))


def top_level(found: list[str]) -> list[tuple[str, list[str], str]] | None:
    """Split the tokens of a file into its top-level blocks as (head, body tokens, whole block); ``None`` when a token stands outside a block or the braces do
    not balance."""
    blocks_found: list[tuple[str, list[str], str]] = []
    index = 0
    while index < len(found):
        opening = index
        while opening < len(found) and found[opening] != "{":
            if found[opening] in ("}", "="):
                return None
            opening += 1
        if opening >= len(found) or opening == index:
            return None
        depth, closing = 0, opening
        while closing < len(found):
            depth += (found[closing] == "{") - (found[closing] == "}")
            if depth == 0:
                break
            closing += 1
        else:
            return None
        blocks_found.append((" ".join(found[index:opening]), found[opening + 1 : closing], " ".join(found[index : closing + 1])))
        index = closing + 1
    return blocks_found


def locals_are_variable_references(body: list[str]) -> bool:
    """True when the body is exactly ``secret_names = { <key> = var.<name> ... }``."""
    if body[:3] != ["secret_names", "=", "{"] or body[-1:] != ["}"]:
        return False
    inner = body[3:-1]
    return len(inner) % 3 == 0 and all(
        WORD.fullmatch(inner[position]) and inner[position + 1] == "=" and VARIABLE_REFERENCE.fullmatch(inner[position + 2])
        for position in range(0, len(inner), 3)
    )


def root_main_is_reviewed(found: list[str]) -> bool:
    """The root's main file holds exactly its provider, one local map of variable references, the one call of the module and the one import block."""
    parts = top_level(found)
    if parts is None:
        return False
    heads = [head for head, _, _ in parts]
    wanted = {'provider "aws"': REVIEWED_ROOT_PROVIDER, 'module "secret_metadata"': REVIEWED_ROOT_MODULE, "import": REVIEWED_ROOT_IMPORT}
    return (
        sorted(heads) == sorted([*wanted, "locals"])
        and all(whole == wanted[head] for head, _, whole in parts if head in wanted)
        and all(locals_are_variable_references(body) for head, body, _ in parts if head == "locals")
    )


def root_variables_are_variables(found: list[str]) -> bool:
    """The root's variable file holds variable blocks and nothing else."""
    parts = top_level(found)
    return parts is not None and all(head.startswith('variable "') for head, _, _ in parts)


def reject_repeats(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Build an object from its members, refusing a repeated name: readers disagree on which of two members counts."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"the member {key!r} is repeated")
        result[key] = value
    return result


def loads_unique(text: str) -> Any:
    """Parse JSON, refusing a document in which any object repeats a member name, at any depth."""
    return json.loads(text, object_pairs_hook=reject_repeats)


def json_offends(text: str) -> bool:
    """True for a Terraform JSON file that could declare a secret or parameter or call the module: any mention of the kinds or of the module in the decoded
    document (a JSON escape such as ``\\u005f`` is decoded first), or a file that does not parse."""
    try:
        decoded = json.dumps(loads_unique(text))
    except ValueError:
        return True
    return any(word in decoded for word in ("aws_ssm_parameter", "aws_secretsmanager", "secret_metadata"))


def reviewed_structure(root: Path, partial: bool) -> tuple[set[str], set[str]]:
    """The files that match the reviewed structure and need no word check (the module's main file), and the offenders against it, by path from ``root``.

    A folder that is a link, along the reviewed paths or anywhere under ``infra``, is an offender, and so is a ``.tf.json`` file or state with a
    repeated member.
    Both formats are read: a ``.tf.json`` file in the module folder or the root folder is an offender whatever it holds, and one anywhere else is an offender
    when its decoded text mentions a secret or parameter kind or the module. A link or a pipe named like a Terraform file in either format is an offender.
    Every reviewed file must be there as a regular file. ``partial`` is for a fixture tree that holds neither the module nor the root and asks only about its
    other files.
    """
    exact: set[str] = set()
    offenders: set[str] = set()
    if (root / "infra").is_symlink():
        return exact, {"infra"}  # nothing behind a linked infra folder is listed or opened
    linked = [relative for relative in ("infra", ROOT_FOLDER, "infra/modules", MODULE_FOLDER) if (root / relative).is_symlink()]
    for current, names, _ in os.walk(root / "infra", followlinks=False):
        names[:] = [name for name in names if name != ".terraform"]  # Terraform's own provider cache holds links by design and is no reviewed input
        linked += [(Path(current) / name).relative_to(root).as_posix() for name in names if (Path(current) / name).is_symlink()]
    offenders.update(linked)  # Terraform follows a linked folder into files that this check never lists
    for path in sorted((root / "infra").rglob("*")):
        relative = path.relative_to(root).as_posix()
        is_json = relative.endswith(".tf.json")
        if ".terraform" in path.parts or not (relative.endswith(".tf") or is_json) or path.is_dir() and not path.is_symlink():
            continue
        if path.is_symlink() or not path.is_file():
            if is_json:
                offenders.add(relative)  # Terraform follows a link and opens a pipe: neither is a reviewed input (the ordinary check reports a .tf one)
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        in_module = relative.startswith(MODULE_FOLDER + "/")
        in_root = relative.startswith(ROOT_FOLDER + "/") and "/" not in relative.removeprefix(ROOT_FOLDER + "/")
        if is_json:
            if in_module or in_root or json_offends(text):
                offenders.add(relative)
            continue
        found = tokens(text)
        if in_module:
            if " ".join(found) == REVIEWED_MODULE_FILES.get(relative):
                if relative == MODULE_MAIN:
                    exact.add(relative)
            else:
                offenders.add(relative)
        elif in_root:
            name = relative.removeprefix(ROOT_FOLDER + "/")
            if name not in ROOT_FILES:
                offenders.add(relative)
            elif relative in REVIEWED_ROOT_FILES:
                if " ".join(found) != REVIEWED_ROOT_FILES[relative]:
                    offenders.add(relative)
            elif name == "main.tf":
                if not root_main_is_reviewed(found):
                    offenders.add(relative)
            elif not root_variables_are_variables(found):
                offenders.add(relative)
        elif calls_module(found):
            offenders.add(relative)
    required = [*REVIEWED_MODULE_FILES, *(f"{ROOT_FOLDER}/{name}" for name in ROOT_FILES)]
    if not partial:
        offenders.update(name for name in required if not (root / name).is_file() or (root / name).is_symlink())
    return exact, offenders
