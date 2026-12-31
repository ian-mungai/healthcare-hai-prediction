"""The key policy of the data bucket key has one renderer, and the key path reads no Terraform file. Every write to the data bucket names the data key.

The storage stack's key policy names the roles of the project role table (infra/kms_key_roles.json): the renderer of the key policy writes the golden files
that the Terraform tests of both stacks compare with, and a case here checks that they are current. No key-path module or case, this file included, names a
Terraform file: the cases that read Terraform files are in tests/test_data_key_terraform.py.
"""

from __future__ import annotations

import ast
import hashlib
import itertools
import json
import re
from pathlib import Path

import pytest

from tests.support import check

ROOT = Path(__file__).resolve().parents[1]


# Design 4: the key policy has one renderer (scripts/infrastructure/data_key_policy.py) over two JSON tables, and Terraform compares its own result with the
# golden files that the renderer writes. No key-path module or case reads a Terraform file or a Terraform test with a pattern.
KEY_PATH = (
    "scripts/infrastructure/data_key_policy.py",
    "scripts/infrastructure/data_key_cutover.py",
    "scripts/infrastructure/iam_preflight.py",
    "scripts/infrastructure/iam_preflight_stand_in.py",
    "tests/test_data_key_cutover.py",
    "tests/test_data_key_coverage.py",
)
TERRAFORM_FILE = re.compile(r"[\w./*-]*\.tf(test\.hcl)?")


def terraform_file_names(source: str) -> list[str]:
    """The string constants of ``source`` that name a Terraform file or a Terraform test (a path, a name or a glob), docstrings left out."""
    tree = ast.parse(source)
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings and TERRAFORM_FILE.fullmatch(node.value)
    ]


def test_no_key_path_module_or_case_names_a_terraform_file() -> None:
    found = {name: terraform_file_names((ROOT / name).read_text(encoding="utf-8")) for name in KEY_PATH}
    check(not any(found.values()), f"the key path names Terraform files: {found}")


def test_a_planted_terraform_file_read_is_found() -> None:
    planted = 'from pathlib import Path\nTEXT = (Path("infra") / "kms.tf").read_text()\n'
    planted += 'TESTS = sorted(Path("infra/tests").glob("*.tftest.hcl"))\nLATER = f"{TEXT}.tf"\n'
    # The expected names are written with underscores, so that this file, which the scan reads too, names no Terraform file.
    expected = sorted(name.replace("_", ".") for name in ("*_tftest_hcl", "_tf", "kms_tf"))
    check(sorted(terraform_file_names(planted)) == expected, f"{terraform_file_names(planted)}")
    check(terraform_file_names('"""Reads infra/kms.tf."""\n') == [], "a docstring names no file that is read")


def test_the_golden_key_policies_and_role_map_are_current(capsys: pytest.CaptureFixture[str]) -> None:
    from scripts.infrastructure import data_key_policy

    files = data_key_policy.golden(ROOT)
    check(set(files) == {Path(name) for name in data_key_policy.GOLDEN_FILES}, f"the five golden files: {sorted(map(str, files))}")
    stale = sorted(str(name) for name, data in files.items() if not (ROOT / name).is_file() or (ROOT / name).read_bytes() != data)
    check(not stale, f"golden files that the renderer writes otherwise: {stale}. Run .venv/bin/python -m scripts.infrastructure.data_key_policy golden --write")
    code = data_key_policy.main(["--root", str(ROOT), "golden"])
    check(code == 0, f"the generator's check passes on the committed files: {code} {capsys.readouterr()}")


def test_a_table_edited_without_its_golden_files_is_found(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from scripts.infrastructure import data_key_policy

    for name in ("infra/kms_key_policy.json", "infra/kms_key_roles.json", *data_key_policy.GOLDEN_FILES):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes((ROOT / name).read_bytes())
    table = json.loads((tmp_path / "infra/kms_key_roles.json").read_text(encoding="utf-8"))
    table["delivery_switch"]["github_oidc_plan_role_enabled"] = True
    (tmp_path / "infra/kms_key_roles.json").write_text(json.dumps(table), encoding="utf-8")
    code = data_key_policy.main(["--root", str(tmp_path), "golden"])
    output = capsys.readouterr().out
    stale = ("infra/tests/data_key_policy_roles_named.golden.json", "infra/iam/tests/data_key_roles.golden.json")
    check(code == 1 and all(name in output for name in stale), f"the stale golden files are named: {code} {output}")
    check("data_key_policy_key.golden.json" not in output, f"the first key policy names no role, so its golden file stays current: {output}")


def test_the_account_root_only_administers_the_key() -> None:
    # The account root is named in one statement of the key policy table, alone, and that statement only administers the key. The
    # protections of the key and the bucket (prevent_destroy, the SSE-S3 default and the denies of writes that name no key) are runs of
    # infra/tests/storage.tftest.hcl.
    table = json.loads((ROOT / "infra" / "kms_key_policy.json").read_text(encoding="utf-8"))
    root_statements = [statement for statement in table if "account_root" in statement["principal"]]
    check(len(root_statements) == 1 and root_statements[0]["principal"] == ["account_root"], "the account root is named outside its own statement")
    check(
        not any(re.fullmatch(r"kms:(\*|Decrypt|Encrypt|GenerateDataKey.*|ReEncrypt.*|CreateGrant)", action) for action in root_statements[0]["action"]),
        "the account root may use the key for data",
    )


KEY_USE = ("kms:GenerateDataKey", "kms:Decrypt")
# Every boundary that carries the data key statement: the two delivery boundaries and the five family boundaries of the project roles. The deploy boundary
# carries none: the deploy role registers serving releases and never touches the bucket's objects.
KEY_BOUNDARIES = (
    "code_staging_boundary",
    "delivery_boundary",
    "role_boundary",
    "host_boundary",
    "launch_boundary",
    "catalog_boundary",
    "ingest_boundary",
)
FAMILY_BOUNDARY_FILES = ("role", "host", "launch", "catalog", "ingest")

PARAMETER_BOUNDARIES = ("role_boundary", "launch_boundary", "catalog_boundary")


@pytest.mark.parametrize("boundary", KEY_BOUNDARIES)
def test_the_boundaries_let_their_roles_use_only_the_data_key_through_s3(boundary: str) -> None:
    from scripts.infrastructure import policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    document = run_policy_e2e.load_all()[boundary]
    through_s3 = {"kms:ViaService": f"s3.{policy_cases.R}.amazonaws.com"}
    other_key = policy_cases.DATA_KEY[:-1] + "1"
    for action in KEY_USE:
        check(
            decide([document], build_request(action, policy_cases.DATA_KEY, extra=through_s3)).allowed,
            f"{boundary} refuses {action} on the data key through S3",
        )
        check(not decide([document], build_request(action, other_key, extra=through_s3)).allowed, f"{boundary} allows {action} on another key")
        check(not decide([document], build_request(action, policy_cases.DATA_KEY)).allowed, f"{boundary} allows {action} on the data key outside S3")
        for service in ("secretsmanager", "athena", *(() if boundary in PARAMETER_BOUNDARIES else ("ssm",))):
            via = {"kms:ViaService": f"{service}.{policy_cases.R}.amazonaws.com"}
            check(not decide([document], build_request(action, policy_cases.DATA_KEY, extra=via)).allowed, f"{boundary} allows {action} through {service}")
        elsewhere = {"kms:ViaService": "s3.us-east-1.amazonaws.com"}
        check(
            not decide([document], build_request(action, policy_cases.DATA_KEY, extra=elsewhere)).allowed,
            f"{boundary} allows {action} through S3 of another region",
        )
    for action in ("kms:Encrypt", "kms:CreateGrant", "kms:ReEncryptFrom", "kms:ReEncryptTo", "kms:DescribeKey", "kms:PutKeyPolicy", "kms:ScheduleKeyDeletion"):
        check(not decide([document], build_request(action, policy_cases.DATA_KEY, extra=through_s3)).allowed, f"{boundary} allows {action}")


def test_the_deploy_boundary_and_no_other_boundary_allows_any_key_use() -> None:
    from scripts.infrastructure import policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    documents = run_policy_e2e.load_all()
    through_s3 = {"kms:ViaService": f"s3.{policy_cases.R}.amazonaws.com"}
    others = sorted(name for name in documents if name.endswith("_boundary") and name not in KEY_BOUNDARIES)
    check(others == ["deploy_boundary"], f"a boundary is neither a key boundary nor the deploy boundary: {others}")
    for action in ("kms:Decrypt", "kms:GenerateDataKey", "kms:Encrypt", "kms:CreateGrant"):
        check(
            not decide([documents["deploy_boundary"]], build_request(action, policy_cases.DATA_KEY, extra=through_s3)).allowed,
            f"deploy boundary allows {action}",
        )


# The store's writes whose readback checks the stored version's encryption against the client's data key (``approved_encryption``). ``upload_snapshot``
# runs the key preflight itself; the others need a client that the module's own preflight gave the key.
KEY_CHECKED_WRITES = ("store_file", "verify_version", "approved_encryption", "upload_snapshot")
STORE_MODULE = ROOT / "scripts" / "acquisition" / "s3_store.py"
STORE_PACKAGE = "scripts.acquisition.s3_store"


def bound_names(tree: ast.Module, module: str) -> dict[str, set[str]]:
    """Every dotted name that each name stands for anywhere in the file, in every scope at once: ``import a.b`` binds ``a``, ``import a.b as c`` binds
    ``c`` to ``a.b``, ``from m import f as g`` binds ``g`` to ``m.f`` (a relative import resolved from ``module``) and each top-level function binds its own
    name. A name bound twice keeps both bindings, so a binding in one function cannot hide another one in a different scope."""
    package = module.split(".")[:-1]
    names: dict[str, set[str]] = {}
    for statement in tree.body:
        if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef):
            names.setdefault(statement.name, set()).add(f"{module}.{statement.name}")
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                names.setdefault(alias.asname or alias.name.split(".")[0], set()).add(alias.name if alias.asname else alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            base = ".".join([*package[: len(package) - node.level + 1], *([node.module] if node.module else [])]) if node.level else node.module or ""
            for alias in node.names:
                names.setdefault(alias.asname or alias.name, set()).add(f"{base}.{alias.name}")
    return names


def dotted(node: ast.expr, names: dict[str, set[str]]) -> set[str]:
    """Every dotted name that a name or attribute chain can stand for, its first part resolved through ``names``; a chain on any other expression keeps only
    its attributes."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.insert(0, node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return {".".join(parts)}
    return {".".join([first, *parts]) for first in names.get(node.id, {node.id})}


def module_name(path: Path, root: Path) -> str:
    return ".".join(path.relative_to(root).with_suffix("").parts)


def named_writes(node: ast.AST, names: dict[str, set[str]]) -> set[str]:
    """The key-checked writes that ``node`` names, by every name a reference can stand for: each call by the last part of its name and each other
    reference that names something in the store."""
    found: set[str] = set()
    for item in ast.walk(node):
        if isinstance(item, ast.Call):
            found.update(name.rsplit(".", 1)[-1] for name in dotted(item.func, names))
        elif isinstance(item, ast.Name | ast.Attribute):
            found.update(name.rsplit(".", 1)[-1] for name in dotted(item, names) if name.startswith(f"{STORE_PACKAGE}."))
    return found & set(KEY_CHECKED_WRITES)


def calls_store_preflight(node: ast.AST, names: dict[str, set[str]]) -> bool:
    """True when ``node`` calls the store's own preflight, whatever name the file gives it, through a name that stands for nothing else in the file."""
    return any(isinstance(item, ast.Call) and dotted(item.func, names) == {f"{STORE_PACKAGE}.preflight"} for item in ast.walk(node))


def data_bucket_put_paths() -> dict[str, set[str]]:
    """Every module of scripts/ outside its test folders that names a key-checked write, with the writes it names (the store module itself excluded)."""
    paths: dict[str, set[str]] = {}
    for path in sorted((ROOT / "scripts").rglob("*.py")):
        if "tests" in path.relative_to(ROOT).parts or path == STORE_MODULE:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        writes = named_writes(tree, bound_names(tree, module_name(path, ROOT)))
        if writes:
            paths[path.relative_to(ROOT).as_posix()] = writes
    return paths


def key_source(module: str, writes: set[str]) -> str | None:
    """How the client of a put path gets the data key, or ``None`` when it gets none: the store's preflight called in the module (the storage output
    data_key_arn), the preflight inside ``upload_snapshot`` or, for a synthetic E2E runner, a fake client that names the key."""
    text = (ROOT / module).read_text(encoding="utf-8")
    tree = ast.parse(text)
    if calls_store_preflight(tree, bound_names(tree, module_name(ROOT / module, ROOT))):
        return "store preflight"
    if writes == {"upload_snapshot"}:
        return "upload_snapshot preflight"
    if Path(module).name.startswith("run_") and module.endswith("_e2e.py") and ("FakeS3" in text or '"data_key_arn"' in text):
        return "synthetic client with the data key"
    return None


def test_every_put_path_to_the_data_bucket_takes_the_data_key() -> None:
    store = ast.parse(STORE_MODULE.read_text(encoding="utf-8"))
    upload = next(node for node in store.body if isinstance(node, ast.FunctionDef) and node.name == "upload_snapshot")
    check(calls_store_preflight(upload, bound_names(store, STORE_PACKAGE)), "upload_snapshot no longer runs the key preflight before its writes")
    verify = next(node for node in store.body if isinstance(node, ast.FunctionDef) and node.name == "approved_encryption")
    check(
        "data_key_arn" in {node.value for node in ast.walk(verify) if isinstance(node, ast.Constant)},
        "the readback no longer checks the key from the client's data_key_arn setting",
    )
    paths = data_bucket_put_paths()
    check(len(paths) >= 20 and "scripts/acquisition/correct_manifest_roles.py" in paths, f"the enumeration lost put paths: {sorted(paths)}")
    missing = sorted(module for module, writes in paths.items() if key_source(module, writes) is None)
    check(not missing, f"put paths to the data bucket whose client never gets the data key: {missing}")


PLANTED_PUT_PATHS = {
    "function alias": ("from scripts.acquisition.s3_store import store_file as save\n\n\ndef run(client):\n    save(client)\n", None),
    "module alias": ("from scripts.acquisition import s3_store as store\n\n\ndef run(client):\n    store.store_file(client)\n", None),
    "dotted module alias": ("import scripts.acquisition.s3_store as store\n\n\ndef run(client):\n    store.store_file(client)\n", None),
    "relative function alias": ("from .s3_store import store_file as save\n\n\ndef run(client):\n    save(client)\n", None),
    "relative module alias": ("from .. import acquisition as package\n\n\ndef run(client):\n    package.s3_store.store_file(client)\n", None),
    "reference passed on": ("from scripts.acquisition.s3_store import store_file as save\n\n\ndef run(client, call):\n    call(save, client)\n", None),
    "preflight of another object": (
        "from scripts.acquisition.s3_store import preflight, store_file\n\n\ndef run(client, harness):\n    harness.preflight()\n    store_file(client)\n",
        None,
    ),
    "aliased preflight and write": (
        "from scripts.acquisition.s3_store import preflight as check, store_file as save\n\n\ndef run(client, outputs):\n    check(client, outputs)\n"
        "    save(client)\n",
        "store preflight",
    ),
    "relative aliased preflight and write": (
        "from .s3_store import preflight as check, store_file as save\n\n\ndef run(client, outputs):\n    check(client, outputs)\n    save(client)\n",
        "store preflight",
    ),
    "relative module alias preflight and write": (
        "from .. import acquisition as package\n\n\ndef run(client, outputs):\n    package.s3_store.preflight(client, outputs)\n"
        "    package.s3_store.store_file(client)\n",
        "store preflight",
    ),
    "module alias preflight and write": (
        "import scripts.acquisition.s3_store as store\n\n\ndef run(client, outputs):\n    store.preflight(client, outputs)\n    store.store_file(client)\n",
        "store preflight",
    ),
    "write alias bound again in another function": (
        "from scripts.acquisition.s3_store import store_file as save\n\n\ndef run(client):\n    save(client)\n\n\ndef keep(source, destination):\n"
        "    from shutil import copy2 as save\n\n    save(source, destination)\n",
        None,
    ),
    "write alias bound in a function, another binding at the top": (
        "from shutil import copy2 as save\n\n\ndef run(client):\n    from scripts.acquisition.s3_store import store_file as save\n\n    save(client)\n",
        None,
    ),
    "preflight alias bound only in an uncalled function": (
        "from scripts.acquisition.s3_store import store_file\n\n\ndef run(client):\n    from os.path import exists as check\n\n    check(client)\n"
        "    store_file(client)\n\n\ndef unused():\n    from scripts.acquisition.s3_store import preflight as check\n",
        None,
    ),
}


@pytest.mark.parametrize(("text", "source"), PLANTED_PUT_PATHS.values(), ids=PLANTED_PUT_PATHS.keys())
def test_a_planted_put_path_is_found_whatever_its_import_alias(text: str, source: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    planted = tmp_path / "scripts" / "acquisition" / "planted.py"
    planted.parent.mkdir(parents=True)
    planted.write_text(text, encoding="utf-8")
    monkeypatch.setattr(sys.modules[__name__], "ROOT", tmp_path)
    writes = data_bucket_put_paths().get("scripts/acquisition/planted.py")
    check(writes == {"store_file"}, f"the planted store_file is not in the inventory: {writes}")
    check(key_source("scripts/acquisition/planted.py", writes or set()) == source, f"the planted module's key source is not {source}")


def test_the_manifest_correction_cli_stores_with_the_data_key_from_the_storage_output(tmp_path: Path) -> None:
    from unittest.mock import patch

    from scripts.acquisition import correct_manifest_roles as correction
    from scripts.acquisition.run_manifest_correction_e2e import original, specification
    from scripts.acquisition.tests.test_s3_store import DATA_KEY, OUTPUTS, FakeS3

    client = FakeS3()
    # The configuration that .env alone gives: no data key until the preflight reads the storage output.
    client.configuration.pop("data_key_arn")
    manifest, data = original(client)
    spec = specification(tmp_path / "correction_spec.json", manifest, data)
    result = tmp_path / "correction_result"
    argv = [
        "correct_manifest_roles",
        "--specification",
        str(spec),
        "--output",
        str(result),
        "--store",
        "--specification-sha256",
        correction.fingerprint(spec)[0],
    ]
    with (
        patch.object(correction, "load_configuration", return_value=(dict(client.configuration), {})),
        patch.object(correction, "verify_project_identity"),
        patch.object(correction, "AwsCli", return_value=client),
        patch.object(correction, "storage_outputs", return_value=OUTPUTS, create=True),
        patch("sys.argv", argv),
        patch("sys.stdout"),
    ):
        for attempt in ("first", "repeat"):
            code: object
            try:
                code = correction.main()
            except SystemExit as stop:
                code = stop.code
            check(code == 0, f"the {attempt} correction run must store and read back under the data key: exit {code}")
    puts = [arguments for operation, arguments in client.calls if operation == "put-object"]
    check(len(puts) == 1, f"one put across both runs: {len(puts)}")
    check(client.configuration.get("data_key_arn") == DATA_KEY, "the client's key is the storage output's data_key_arn")
    check(len(list(result.glob("correction_record_*.json"))) == 1, "the run wrote its completion record")


# --- every S3 write of the repository names the data key ---
#
# The bucket policy denies a write that does not name the key, so one missed writer is an outage of that writer. The scan reads each tracked Python file that is
# not a test, a case file, a stand-in or a fake, and finds each place that writes an S3 object: a call of a boto3 write method, and a call that passes a write
# operation's name to an adapter (the AWS CLI adapters and the catalog setup's bounded client). Each site must name the key in the call, or be listed below with
# where it gets the key. Shell scripts and workflows are scanned for the CLI's write commands.

WRITE_METHODS = frozenset({"put_object", "upload_file", "upload_fileobj", "copy_object", "create_multipart_upload"})
WRITE_OPERATIONS = WRITE_METHODS | {"put-object", "copy-object", "create-multipart-upload"}
ADAPTER_CALLS = frozenset({"call", "call_bounded", "_call"})
NAMING_EXPRESSIONS = ("put_arguments(", "upload_extra_args(", "key_arguments(", "data_key_arguments(")
THROUGH_THE_CLIENT = "the storage client it is given adds the key (AwsCli._call, or TaskStorage._put in a task)"
THROUGH_AWS_CLI = "the session's call goes through AwsCli._call, which adds the key"
NAMED_ELSEWHERE = {
    ("scripts/acquisition/capture_mode.py", "create_new"): THROUGH_THE_CLIENT,
    ("scripts/acquisition/capture_mode.py", "put_object"): "a journal around the storage client: it forwards the arguments it is given",
    ("scripts/acquisition/collector_state.py", "put"): THROUGH_THE_CLIENT,
    ("scripts/acquisition/manual_units.py", "create_once"): THROUGH_THE_CLIENT,
    ("scripts/acquisition/redownload.py", "create_once"): THROUGH_THE_CLIENT,
    ("scripts/acquisition/s3_store.py", "store_file"): THROUGH_THE_CLIENT,
    ("scripts/infrastructure/host_launch_settle.py", "put_object"): "the owner's CLI adapter: it forwards the caller's key arguments as CLI options",
    ("scripts/infrastructure/host_session.py", "write_state"): THROUGH_AWS_CLI,
    ("scripts/orchestration/aws_http_bridge.py", "do_PUT"): "a loopback bridge of the real-image DAG checks: it forwards the request's own arguments",
    ("scripts/acquisition/task_role.py", "_put"): "spreads the key arguments it builds from DATA_KEY_ARN and refuses without them",
    (
        "scripts/infrastructure/state_migration.py",
        "create",
    ): "spreads the key arguments of its settings; a migration that runs before the key exists writes SSE-S3",
}
NOT_PRODUCTION = {
    "scripts/infrastructure/new_account_case.py": "the cases of the first storage apply of a new account: they write to a stand-in",
    "scripts/orchestration/real_image_dags.py": "probes of the real-image DAG checks against a stand-in, which must be refused",
    "scripts/infrastructure/postgres_backup_legacy_uploader_41033e5.py": "a frozen copy of the uploader of commit 41033e5, run only against fakes",
}
TEST_FILE = re.compile(
    r"(^|/)tests/|(^|/)test_[^/]+\.py$|_e2e[^/]*\.py$|(^|/)run_[^/]*e2e[^/]*\.py$|_cases\.py$|_stand_ins?\.py$|_fakes?\.py$|_fake_cloud\.py$|_real_blocks\.py$"
)


def names_the_key(call: ast.Call) -> bool:
    keywords = {keyword.arg: keyword.value for keyword in call.keywords}
    if {"ServerSideEncryption", "SSEKMSKeyId"} <= set(keywords):
        return True
    spread = [keyword.value for keyword in call.keywords if keyword.arg is None] + ([keywords["ExtraArgs"]] if "ExtraArgs" in keywords else [])
    return any(word in ast.unparse(value) for value in spread for word in NAMING_EXPRESSIONS)


def write_sites(source: str) -> list[tuple[str, int, bool]]:
    """Each S3 write call of a Python source, as (name of the enclosing function, line, whether the call itself names the key)."""
    found: list[tuple[str, int, bool]] = []

    def visit(node: ast.AST, function: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else function
            if isinstance(child, ast.Call):
                name = child.func.attr if isinstance(child.func, ast.Attribute) else getattr(child.func, "id", "")
                words = {argument.value for argument in child.args if isinstance(argument, ast.Constant) and isinstance(argument.value, str)}
                if (isinstance(child.func, ast.Attribute) and name in WRITE_METHODS) or (name in ADAPTER_CALLS and words & WRITE_OPERATIONS):
                    found.append((function, child.lineno, names_the_key(child)))
            visit(child, inner)

    visit(ast.parse(source), "<module>")
    return found


def tracked(*patterns: str) -> list[str]:
    """The files of the working tree under the repository that Git tracks or would add, by pattern."""
    from scripts.process import run_command

    listed = run_command("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *patterns], cwd=ROOT, timeout=60, check=True)
    return sorted(path for path in listed.stdout.split("\0") if path and (ROOT / path).is_file())


def production_sites() -> list[tuple[str, str, int, bool]]:
    found = []
    for path in tracked("*.py"):
        if TEST_FILE.search(path) or path in NOT_PRODUCTION or path == "scripts/data_key.py":
            continue
        found += [(path, function, line, keyed) for function, line, keyed in write_sites((ROOT / path).read_text(encoding="utf-8"))]
    return found


def test_every_s3_write_of_the_repository_names_the_data_key() -> None:
    missed = [f"{path}:{line} in {function}" for path, function, line, keyed in production_sites() if not keyed and (path, function) not in NAMED_ELSEWHERE]
    check(not missed, "these S3 writes name no data key, so the bucket policy denies them:\n" + "\n".join(missed))


def test_every_listed_exception_still_names_a_write() -> None:
    unkeyed = {(path, function) for path, function, _, keyed in production_sites() if not keyed}
    stale = sorted(f"{path} {function}" for path, function in set(NAMED_ELSEWHERE) - unkeyed)
    check(not stale, "these entries of NAMED_ELSEWHERE match no write any more; remove them:\n" + "\n".join(stale))


@pytest.mark.parametrize(
    "source",
    [
        'def save(client):\n    client.put_object(Bucket="b", Key="k", Body=b"")\n',
        'def save(client):\n    client.put_object(Bucket="b", Key="k", Body=b"", **options)\n',
        'def save(client, path):\n    client.upload_file(path, "b", "k")\n',
        'def save(client):\n    client.copy_object(Bucket="b", Key="k", CopySource="b/j")\n',
        'def save(client):\n    client.call("s3api", "put-object", ["--key", "k"])\n',
        'def save(self):\n    self.state.call("put_object", Key="k", Body=b"")\n',
        'class Store:\n    def save(self):\n        return self._call("put-object", [], 5)\n',
    ],
    ids=["boto3", "another-spread", "transfer", "copy", "cli-adapter", "bounded-client", "method"],
)
def test_a_planted_write_without_the_key_is_found(source: str) -> None:
    check(write_sites(source) and not write_sites(source)[0][2], f"the write is not found as unkeyed: {write_sites(source)}")


@pytest.mark.parametrize(
    "source",
    [
        'def save(client):\n    client.put_object(Bucket="b", Key="k", Body=b"", **data_key.put_arguments())\n',
        'def save(client, path):\n    client.upload_file(path, "b", "k", ExtraArgs=data_key.upload_extra_args())\n',
        'def save(client):\n    client.put_object(Bucket="b", Key="k", ServerSideEncryption="aws:kms", SSEKMSKeyId=key)\n',
    ],
    ids=["put-arguments", "upload-arguments", "explicit"],
)
def test_a_planted_write_with_the_key_passes(source: str) -> None:
    check(write_sites(source) and write_sites(source)[0][2], f"the write is not found as keyed: {write_sites(source)}")


# A SecureString that is written without a key goes to the AWS managed key, also one that was on the data key. So each place that writes a parameter names the
# key in the call or writes a String, which has none.
UNKEYED_PARAMETERS = {
    (
        "scripts/infrastructure/secret_metadata_proof.py",
        "create_throwaway",
    ): "a synthetic value that the proof deletes; its import takes the parameter over on the AWS managed key",
}


PARAMETER_WRITE = re.compile(r"put[_-]parameter")
KEY_HELPERS = {"key_arguments", "parameter_arguments"}


def parameter_sites(source: str) -> list[tuple[str, int, bool]]:
    """Each place of a Python source that can write a parameter, as (name of the enclosing function, line, whether it names the key or writes a String there).

    A place is the method ``put_parameter`` or a text with that word or the AWS CLI's ``put-parameter``, docstrings apart. The scan follows no variable: the
    call or the list that holds the word must itself spread a call of a helper of ``KEY_HELPERS``, hold ``--key-id`` or write the type String. A key that
    comes from anywhere else counts as missing."""
    found: list[tuple[str, int, bool]] = []

    def follows(parts: list[ast.expr], option: str) -> ast.expr | None:
        """The item after the option in an argument list."""
        return next((after for part, after in itertools.pairwise(parts) if isinstance(part, ast.Constant) and part.value == option), None)

    def named(place: ast.AST | None) -> bool:
        if isinstance(place, ast.List | ast.Tuple):
            kind, key = follows(place.elts, "--type"), follows(place.elts, "--key-id")
            return (isinstance(kind, ast.Constant) and kind.value == "String") or (key is not None and not isinstance(key, ast.Constant))
        if not isinstance(place, ast.Call):
            return False
        for keyword in place.keywords:
            if keyword.arg == "Type" and isinstance(keyword.value, ast.Constant) and keyword.value.value == "String":
                return True
            if keyword.arg is None and isinstance(keyword.value, ast.Call) and ast.unparse(keyword.value.func).split(".")[-1] in KEY_HELPERS:
                return True
        return any(named(argument) for argument in place.args if isinstance(argument, ast.List | ast.Tuple))

    def visit(node: ast.AST, function: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.Expr) and isinstance(child.value, ast.Constant):
                continue
            method = isinstance(child, ast.Attribute) and child.attr == "put_parameter"
            text = isinstance(child, ast.Constant) and isinstance(child.value, str) and PARAMETER_WRITE.search(child.value)
            if isinstance(child, ast.expr) and (method or text):
                called = not method or (isinstance(node, ast.Call) and node.func is child)
                found.append((function, child.lineno, called and named(node)))
            visit(child, child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else function)

    visit(ast.parse(source), "<module>")
    return found


def test_every_secret_write_of_the_repository_names_the_data_key() -> None:
    sites = [
        (path, function, line, named)
        for path in tracked("*.py")
        if not TEST_FILE.search(path) and path not in NOT_PRODUCTION
        for function, line, named in parameter_sites((ROOT / path).read_text(encoding="utf-8"))
    ]
    unkeyed = {(path, function): line for path, function, line, named in sites if not named}
    missed = [f"{path}:{line} in {function}" for (path, function), line in unkeyed.items() if (path, function) not in UNKEYED_PARAMETERS]
    check(not missed, "these writes of a secret name no data key, so the secret goes to the AWS managed key:\n" + "\n".join(missed))
    check(set(UNKEYED_PARAMETERS) <= set(unkeyed), "an entry of UNKEYED_PARAMETERS matches no write any more; remove it")
    scripts = [path for path in tracked("*.sh", ".github/workflows/*.yml") for text in [(ROOT / path).read_text(encoding="utf-8")] if "SecureString" in text]
    check(not scripts, f"a shell script or workflow writes a SecureString: {scripts}")


@pytest.mark.parametrize(
    "call,named",
    [
        ('client.put_parameter(Name="n", Value=v, Type="SecureString")', False),
        ('client.put_parameter(Name="n", Value=v, Type=kind, **tags)', False),
        ('self.call("ssm", "put_parameter", Name="n", Value=v, Type="SecureString")', False),
        ('cli.call("ssm", "put-parameter", ["--type", "SecureString", "--value", v])', False),
        ('client.put_parameter(Name="n", Value=v, Type="SecureString", **data_key.parameter_arguments())', True),
        ('client.put_parameter(Name="n", Value=v, Type="String")', True),
        ('call("put-parameter", ["--type", "String", "--value", v])', True),
    ],
    ids=["boto3", "another-spread", "bounded-client", "cli-adapter", "keyed", "string", "cli-string"],
)
def test_a_planted_parameter_write_is_judged_by_its_key(call: str, named: bool) -> None:
    check([site[2] for site in parameter_sites(f"def save(client, v):\n    {call}\n")] == [named], f"{call}: {parameter_sites(call)}")


@pytest.mark.parametrize(
    "source,named",
    [
        ('def save(client, v):\n    key = key_arguments("n")\n    client.put_parameter(Name="n", Value=v, **key)\n', False),
        ('def outer():\n    key = key_arguments("n")\n\n    def save(client, key):\n        client.put_parameter(Name="n", **key)\n\n    save(c, {})\n', False),
        (
            'def outer():\n    key = key_arguments("n")\n\n    def save(client, v):\n        key: dict = {}\n        client.put_parameter(Name="n", **key)\n',
            False,
        ),
        ('def save(client, v):\n    write = client.put_parameter\n    write(Name="n", Value=v)\n', False),
        ('def save(client, v):\n    getattr(client, "put_parameter")(Name="n", Value=v)\n', False),
        ('def save(v):\n    args = ["aws", "ssm", "put-parameter", "--type", "SecureString", "--value", v]\n    subprocess.run(args)\n', False),
        (
            'def save(v):\n    prefix = ["aws", "ssm"]\n    args = [*prefix, "put-parameter", "--type", "SecureString"]\n    subprocess.run(args)\n',
            False,
        ),
        ('def save(v):\n    subprocess.run("aws ssm put-parameter --type SecureString".split())\n', False),
        ('def save(v):\n    subprocess.run([*prefix, "put-parameter", "--type", "SecureString", "--key-id", arn])\n', True),
        ('def save(v):\n    subprocess.run([*prefix, "put-parameter", "--type", "SecureString", "--key-id", ""])\n', False),
    ],
    ids=[
        "a-key-in-a-variable",
        "a-key-argument",
        "an-annotated-key",
        "a-renamed-method",
        "a-method-by-name",
        "a-list-before-the-call",
        "a-shared-prefix",
        "a-command-text",
        "a-keyed-list",
        "an-empty-key",
    ],
)
def test_a_parameter_write_names_the_key_in_the_call_itself(source: str, named: bool) -> None:
    check([site[2] for site in parameter_sites(source)] == [named], f"{source}: {parameter_sites(source)}")


CLI_WRITE = re.compile(r"\baws\b.*?(\bs3api\s+(put-object|copy-object|create-multipart-upload)\b|\bs3\s+(cp|mv|sync)\b.*\"s3://[^\"]*\"\s+--)")


def shell_writes(text: str) -> list[tuple[int, bool]]:
    """Each AWS CLI write of a shell script or workflow, as (line of its first physical line, whether the command names the key)."""
    found: list[tuple[int, bool]] = []
    lines = text.splitlines()
    index = 0
    while index < len(lines):
        start, command = index, lines[index]
        while command.rstrip().endswith("\\") and index + 1 < len(lines):
            index += 1
            command = command.rstrip()[:-1] + " " + lines[index]
        if not command.lstrip().startswith("#") and CLI_WRITE.search(command):
            found.append((start + 1, "--ssekms-key-id" in command or "--sse-kms-key-id" in command))
        index += 1
    return found


def test_every_cli_write_of_the_shell_scripts_and_workflows_names_the_data_key() -> None:
    sites = [
        (path, line, keyed)
        for path in tracked("*.sh", ".github/workflows/*.yml")
        if not path.endswith("_cases.sh")
        for line, keyed in shell_writes((ROOT / path).read_text(encoding="utf-8"))
    ]
    check(len(sites) >= 3, f"the scan finds the code staging put and the two owner copies: {sites}")
    missed = [f"{path}:{line}" for path, line, keyed in sites if not keyed]
    check(not missed, "these AWS CLI writes name no data key:\n" + "\n".join(missed))


def test_the_writers_that_are_configured_and_not_called_name_the_data_key() -> None:
    """Writers with no write call in this repository: the Spark catalog, the pyiceberg catalogs, the DVC remotes, the state backend. The MLflow server is a
    case of tests/test_data_key_terraform.py. Polaris writes metadata with its own client and is an open question of the review; it is not asserted here."""

    def text(path: str) -> str:
        return (ROOT / path).read_text(encoding="utf-8")

    check("data_key.iceberg_spark_properties()" in text("scripts/lakehouse/session.py"), "the Spark catalog names the key")
    loaders = {path: text(path).count("load_catalog(") for path in tracked("*.py") if not TEST_FILE.search(path) and not path.startswith("scripts/quality/")}
    check(
        {path: count for path, count in loaders.items() if count} == {"scripts/serving/iceberg_sink.py": 2},
        f"a pyiceberg catalog is loaded elsewhere: {loaders}",
    )
    check(text("scripts/serving/iceberg_sink.py").count("data_key.fsspec_properties(environ)") == 2, "both pyiceberg catalogs name the key")
    adders = {
        path: text(path).count('"remote", "add"')
        for path in tracked("*.py")
        if not TEST_FILE.search(path) and not path.startswith("scripts/quality/") and '"remote", "add"' in text(path)
    }
    check(adders == {"scripts/training/dvc_baseline.py": 1}, f"a DVC remote is added outside dvc_baseline.configure_remote: {adders}")
    check("encrypt              = true" in text("scripts/infrastructure/state_migration.py"), "the state backend names an encryption")


def test_an_image_that_copies_a_writer_also_copies_the_shared_helper() -> None:
    """An image copies its Python files by name, so a copied module that imports ``scripts.data_key`` needs the helper in the image as well."""
    missing = []
    for dockerfile in tracked("*Dockerfile"):
        lines = (ROOT / dockerfile).read_text(encoding="utf-8").splitlines()
        copied = {word for line in lines if line.startswith("COPY") for word in line.split() if word.endswith(".py") and (ROOT / word).is_file()}
        importers = sorted(path for path in copied if "from scripts import data_key" in (ROOT / path).read_text(encoding="utf-8"))
        if importers and "scripts/data_key.py" not in copied:
            missing.append(f"{dockerfile} copies {', '.join(importers)} without scripts/data_key.py")
    check(not missing, "; ".join(missing))


@pytest.mark.parametrize(
    "digest,stage",
    [
        ("eb83bd1ad275b66d01fc28f51d702df2a21a9a56caa0af8ef70b1ed8cf2bb0a7", "key"),
        ("9b76d6029d8cef05ef5c0bea876910388e1caf572a2cb8cd68ac4c1436fa4e99", "roles_named"),
        ("ba65f008cc8746803ef9b5f5e7c88974e88bde3d50afd1ddd1890609880ec0a1", "services_named"),
    ],
)
def test_service_prefix(digest: str, stage: str) -> None:
    check(hashlib.sha256((ROOT / f"infra/tests/data_key_policy_{stage}.golden.json").read_bytes()).hexdigest() == digest, stage)


@pytest.mark.parametrize(
    "family,service",
    [("host", "ec2"), ("role", "logs"), ("role", "sns"), ("launch", "logs"), ("catalog", "sns"), ("role", "ssm"), ("launch", "ssm"), ("catalog", "ssm")],
)
def test_service_boundary(family: str, service: str) -> None:
    from scripts.infrastructure import policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    document = run_policy_e2e.load_all()[family + "_boundary"]
    actions = {
        "ec2": ["Decrypt", "DescribeKey", "GenerateDataKeyWithoutPlaintext", "ReEncryptFrom", "ReEncryptTo", "CreateGrant"],
        "logs": ["Encrypt", "Decrypt", "ReEncryptTo", "GenerateDataKey", "DescribeKey"],
        "sns": ["GenerateDataKey", "Decrypt"],
        "ssm": ["Decrypt"] if family == "role" else ["Encrypt", "Decrypt"],
    }
    via = {"kms:ViaService": f"{service}.{policy_cases.R}.amazonaws.com"}
    for action in actions[service]:
        if action == "CreateGrant":
            check(not decide([document], build_request("kms:CreateGrant", policy_cases.DATA_KEY, extra=via)).allowed, "unconditional grant")
            via["kms:GrantIsForAWSResource"] = "true"
        check(decide([document], build_request("kms:" + action, policy_cases.DATA_KEY, extra=via)).allowed, action)


def test_each_parameter_role_uses_the_key_through_parameter_store_inside_its_boundary() -> None:
    """A role of the two parameter lists has the key only for a parameter in the project's folder: the key policy allows the action and the role's own family
    boundary holds it. The host and the ingest family have no such role, and their boundaries hold no use through Parameter Store."""
    from scripts.infrastructure import data_key_policy, policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    documents = run_policy_e2e.load_all()
    families = json.loads((ROOT / "tests/fixtures/iam_role_families.json").read_text(encoding="utf-8"))
    facts = data_key_policy.Facts(policy_cases.A, policy_cases.R, policy_cases.P, policy_cases.E, "example_project_dev", ())
    tables = data_key_policy.load(ROOT)
    rows = data_key_policy.render(tables, facts, data_key_policy.PARAMETERS_NAMED)["Statement"]
    through = {
        "kms:ViaService": f"ssm.{facts.region}.amazonaws.com",
        "kms:CallerAccount": facts.account,
        "kms:EncryptionContext:PARAMETER_ARN": policy_cases.arn("ssm", f"parameter/{facts.project}/redis_password"),
    }
    refused = {
        "another folder": {**through, "kms:EncryptionContext:PARAMETER_ARN": policy_cases.arn("ssm", "parameter/another_project/redis_password")},
        "another service": {**through, "kms:ViaService": f"secretsmanager.{facts.region}.amazonaws.com"},
        "another region": {**through, "kms:ViaService": "ssm.us-east-1.amazonaws.com"},
        "another account": {**through, "kms:CallerAccount": "2" * 12},
        "no parameter": {name: value for name, value in through.items() if name != "kms:EncryptionContext:PARAMETER_ARN"},
    }
    uses = {"parameter_reader_role": {"kms:Decrypt"}, "parameter_writer_role": {"kms:Decrypt", "kms:Encrypt"}}
    seen = set()
    for kind, allowed in uses.items():
        for suffix in tables.services[kind]:
            role = f"arn:aws:iam::{facts.account}:role/{facts.project}_{suffix}_{facts.environment}"
            named = {"Statement": [{field: row[field] for field in row if field != "Principal"} for row in rows if role in row["Principal"].get("AWS", [])]}
            boundary = documents[families.get(suffix, "role") + "_boundary"]
            seen.add(families.get(suffix, "role"))
            for action in ("kms:Decrypt", "kms:Encrypt"):
                call = build_request(action, policy_cases.DATA_KEY, extra=through)
                both = decide([named], call).allowed and decide([boundary], call).allowed
                check(both is (action in allowed), f"{suffix}: {action} through Parameter Store")
                for name, context in refused.items():
                    check(not decide([named], build_request(action, policy_cases.DATA_KEY, extra=context)).allowed, f"{suffix}: {action} with {name}")
    check(seen == {"role", "launch", "catalog"}, f"the families of the parameter roles: {seen}")
    for family in ("host", "ingest"):
        call = build_request("kms:Decrypt", policy_cases.DATA_KEY, extra=through)
        check(not decide([documents[f"{family}_boundary"]], call).allowed, f"the {family} boundary holds a use that no role of it needs")


def test_service_user_key() -> None:
    from scripts.infrastructure import policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    policies = list(run_policy_e2e.load_all().values())
    for key, allowed in [(policy_cases.DATA_KEY, True), (policy_cases.DATA_KEY + "1", False)]:
        check(decide(policies, build_request("kms:RetireGrant", key)).allowed is allowed, "RetireGrant must name only the project key")


def test_the_project_user_publishes_to_the_alert_topics_with_the_key_only_through_sns() -> None:
    """The project user holds sns:* on both alert topics, so a publish to a topic that the key encrypts needs the key too: through SNS of the project region
    and account, from the stage services-named on, and through nothing else."""
    from scripts.infrastructure import data_key_policy, policy_cases, run_policy_e2e
    from scripts.infrastructure.policy_evaluator import build_request, decide

    facts = data_key_policy.Facts(**data_key_policy.GOLDEN_STORAGE, administrators=("role/example_admin",))
    user, key = (
        f"arn:aws:iam::{facts.account}:user/{facts.project_user}",
        f"arn:aws:kms:{facts.region}:{facts.account}:key/00000000-0000-0000-0000-000000000000",
    )
    tables = data_key_policy.load(ROOT)

    def user_statements(stage: str) -> dict[str, object]:
        rows = data_key_policy.render(tables, facts, stage)["Statement"]
        return {"Statement": [{field: row[field] for field in row if field != "Principal"} for row in rows if user in row["Principal"].get("AWS", [])]}

    services, roles = user_statements(data_key_policy.SERVICES_NAMED), user_statements(data_key_policy.ROLES_NAMED)
    through_sns = {"kms:ViaService": f"sns.{facts.region}.amazonaws.com", "kms:CallerAccount": facts.account}
    refused = {
        "another service": {**through_sns, "kms:ViaService": f"sqs.{facts.region}.amazonaws.com"},
        "another region": {**through_sns, "kms:ViaService": "sns.us-east-1.amazonaws.com"},
        "another account": {**through_sns, "kms:CallerAccount": "2" * 12},
        "a direct call": {"kms:CallerAccount": facts.account},
    }
    for action in ("kms:GenerateDataKey", "kms:Decrypt"):
        decision = decide([services], build_request(action, key, extra=through_sns))
        check(decision.allowed and decision.statements == ("AlertPublishersUseTheKeyThroughSns",), f"{action} through SNS: {decision}")
        for name, context in refused.items():
            check(not decide([services], build_request(action, key, extra=context)).allowed, f"the project user may call {action} from {name}")
        check(not decide([roles], build_request(action, key, extra=through_sns)).allowed, f"{action} through SNS before the services are named")
    sns = run_policy_e2e.load_all()["healthcare_hai_prediction_sns_policy"]
    for topic in (policy_cases.TOPIC, policy_cases.BUDGET_TOPIC):
        check(decide([sns], build_request("sns:Publish", topic)).allowed, f"the project user publishes to {topic}")


def test_service_user_needs_key() -> None:
    from infra.iam.scripts import render_policy
    from scripts.infrastructure import policy_cases

    values = {name: value for name, value in policy_cases.VALUES.items() if name != "DATA_KEY_ARN"}
    with pytest.raises(render_policy.PolicyRenderError, match="DATA_KEY_ARN"):
        render_policy.load_documents(values, {"kms"})


@pytest.mark.parametrize("source", ["jobs", "preflight"])
def test_service_offline_render(source: str) -> None:
    from infra.iam.scripts import render_policy
    from scripts.infrastructure import iam_preflight_policies, run_jobs_iam_e2e

    values = run_jobs_iam_e2e.VALUES if source == "jobs" else iam_preflight_policies.OFFLINE_VALUES
    with pytest.raises(render_policy.PolicyRenderError, match="DATA_KEY_ARN"):
        render_policy.load_documents({k: v for k, v in values.items() if k != "DATA_KEY_ARN"}, {"kms"})
    docs = render_policy.load_documents(values, {"kms"})
    check(values["DATA_KEY_ARN"] in json.dumps(docs), "the offline policy names the synthetic key")
