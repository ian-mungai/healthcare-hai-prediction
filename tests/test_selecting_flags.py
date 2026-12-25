"""A command that selects work with a flag drops no value of it: a repeated flag is refused by its name before any work, or every value counts.

The syntax check reads every tracked Python module and names each option that breaks the rule; the rows of ``REFUSED`` run real command lines."""

from __future__ import annotations

import argparse
import ast
import itertools
import json
import re
import sys
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from scripts.command_flags import Once
from scripts.process import CompletedProcess, run_command
from scripts.quality.source_reads import source_tree
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
# The names of the options that select work: what runs, on what part, for which model, table, period or revision. A path, a digest, a limit, a credential, a run
# ID and the name of an output are not on the list. An option with ``choices`` or with several values (``nargs``) selects whatever its name is.
SELECTING = re.compile(
    "--(batch-id|cases?|check-journals|class|condition|confirm|dag|dataset-ids|day|deploy-mode|domain|feature-set|from|group|hai-types?|head|hook|installed|job"
    "|kind|layer|layer-phase|live-type|measure-id|mode|model|model-version|name|namespace|newest-window-year|only|package|page|part|population"
    "|qualification-tables|release-model|repair-tables|replacements|resume-source|retirements|revision|rollback|roots|run-kind|runtime|scenario|scope|shard"
    "|sources?|stack|start-from|suites?|tables?|target|to|unsourced-tables|vintage|years?)"
)
# The actions that drop no value: argparse's own that keep every value or take none, and the one that refuses a repeat.
KEEPING = frozenset({"append", "append_const", "count", "extend", "help", "store_const", "store_false", "store_true", "version"})
# Options in the recorded code of a collector. A change to such a module needs a new entry in the collector's code version list, so these wait for one.
RECORDED = frozenset(
    {
        ("scripts/acquisition/collect_bls_api.py", "--batch-id"),
        ("scripts/acquisition/collect_census_acs_api.py", "--batch-id"),
        ("scripts/acquisition/collect_mmd_api.py", "--measure-id"),
        ("scripts/acquisition/collect_mmd_api.py", "--year"),
        ("scripts/acquisition/compare_mmd_api.py", "--years"),
        ("scripts/acquisition/history_routes.py", "--workers"),
        ("scripts/acquisition/source_metadata.py", "--dataset-ids"),
        ("scripts/infrastructure/render_project_config.py", "--stack"),
        ("scripts/infrastructure/stack_settings.py", "--stack"),
        ("scripts/infrastructure/state_migration.py", "--phase"),
        ("scripts/infrastructure/state_migration.py", "--stack"),
    }
)
# Flags that refuse a repeat, each tried with a real command line: the words before it, the flag and two uses of it, each with its values separated by spaces.
REFUSED: tuple[tuple[str, tuple[str, ...], str, tuple[str, str]], ...] = (
    ("monitoring.aws_run", ("check",), "--live-type", ("HAI_1", "HAI_2")),
    ("scripts.acquisition.shards", ("seal",), "--shard", ("1/2", "2/2")),
    ("scripts.acquisition.single_copy_index", (), "--retirements", ("first.json", "second.json")),
    ("scripts.features.feast_cases", (), "--part", ("local", "image")),
    ("scripts.features.feature_validation", (), "--suites", ("first", "second")),
    ("scripts.features.feast_materialize", (), "--release", ("m1 first", "m2 second")),
    ("scripts.features.online_cases", (), "--part", ("fake", "redis")),
    ("scripts.features.run_feature_store_e2e", (), "--mode", ("static", "build_local")),
    ("scripts.infrastructure.create_serving_secrets", (), "--hai-types", ("HAI_1", "HAI_2")),
    ("scripts.infrastructure.iam_preflight", (), "--scope", ("silver", "features")),
    ("scripts.infrastructure.policy_script_defects", ("run",), "--shard", ("1/2", "2/2")),
    ("scripts.infrastructure.role_boundary_shards", ("run",), "--suite", ("role_boundary_checks", "role_boundary_defects")),
    ("scripts.infrastructure.role_boundary_shards", ("run",), "--shard", ("1/2", "2/2")),
    ("scripts.infrastructure.role_boundary_shards", ("item",), "--name", ("first", "second")),
    ("scripts.infrastructure.run_owner_scripts_e2e", (), "--part", ("scripts", "disk_move")),
    ("scripts.infrastructure.run_secret_metadata_e2e", (), "--shard", ("1/2", "2/2")),
    ("scripts.infrastructure.run_services_apply_e2e", (), "--case", ("lock_is_created_once_with_a_unique_token", "the_hold_name_is_the_terraform_default")),
    ("scripts.infrastructure.run_state_migration_e2e", (), "--cases", ("refusals", "iam_state_keys")),
    ("scripts.lakehouse.aws_bronze", (), "--tables", ("first", "second")),
    ("scripts.lakehouse.bronze", (), "--group", ("first", "second")),
    ("scripts.lakehouse.bronze", (), "--tables", ("first", "second")),
    ("scripts.lakehouse.bronze", (), "--repair-tables", ("first", "second")),
    ("scripts.lakehouse.bronze", (), "--qualification-tables", ("first", "second")),
    ("scripts.lakehouse.bronze", (), "--unsourced-tables", ("first", "second")),
    ("scripts.lakehouse.bronze_run", ("load",), "--tables", ("first", "second")),
    ("scripts.lakehouse.checksums", (), "--tables", ("first", "second")),
    ("scripts.lakehouse.dictionary", (), "--tables", ("first", "second")),
    ("scripts.lakehouse.feature_shards", ("plan",), "--suite", ("sources", "columns")),
    ("scripts.lakehouse.glue_mirror", ("check",), "--layer", ("silver", "gold")),
    ("scripts.lakehouse.gold_reconcile", (), "--suites", ("first", "second")),
    ("scripts.lakehouse.layer_run", (), "--layer", ("silver", "gold")),
    ("scripts.lakehouse.pipeline_build", (), "--layer", ("silver", "gold")),
    ("scripts.lakehouse.pipeline_quality", (), "--kind", ("silver", "gold")),
    ("scripts.lakehouse.publish_plan", (), "--layer", ("silver", "gold")),
    ("scripts.lakehouse.run_feature_columns_e2e", (), "--shard", ("1/2", "2/2")),
    ("scripts.lakehouse.run_feature_sources_e2e", (), "--shard", ("1/2", "2/2")),
    ("scripts.lakehouse.run_gold_publish_e2e", (), "--mode", ("launcher", "contract")),
    ("scripts.lakehouse.run_launcher_e2e", (), "--shard", ("1/2", "2/2")),
    ("scripts.lakehouse.silver", ("validate",), "--suites", ("first", "second")),
    ("scripts.lakehouse.silver_quality", (), "--suites", ("first", "second")),
    ("scripts.orchestration.real_image_dags", (), "--case", ("first", "second")),
    ("scripts.orchestration.run_airflow_mode_e2e", (), "--case", ("first", "second")),
    ("scripts.orchestration.run_dbt_artifacts_e2e", (), "--case", ("first", "second")),
    ("scripts.orchestration.run_ecs_lineage_e2e", (), "--case", ("first", "second")),
    ("scripts.orchestration.traffic_probe", (), "--case", ("traffic", "catalog")),
    ("scripts.orchestration.traffic_probe", (), "--class", ("offline", "offline")),
    ("scripts.orchestration.trigger_dag", (), "--hai-types", ("HAI_1", "HAI_2")),
    ("scripts.orchestration.trigger_dag", (), "--dag", ("silver_transform_dag", "gold_transform_dag")),
    ("scripts.orchestration.trigger_dag", (), "--start-from", ("silver", "gold")),
    ("scripts.orchestration.trigger_dag", (), "--population", ("primary", "sensitivity")),
    ("scripts.orchestration.trigger_dag", (), "--model", ("m1", "m2")),
    ("scripts.orchestration.trigger_dag", (), "--hai-type", ("HAI_1", "HAI_2")),
    ("scripts.quality.case_shards", ("select",), "--suite", ("first", "second")),
    ("scripts.quality.case_shards", ("select",), "--shard", ("1/2", "2/2")),
    ("scripts.quality.ci_changed_files", (), "--from", ("first", "second")),
    ("scripts.quality.ci_changed_files", (), "--to", ("first", "second")),
    ("scripts.quality.ci_groups", ("plan",), "--scope", ("full", "staged")),
    ("scripts.quality.ci_groups", ("plan",), "--part", ("core", "all")),
    ("scripts.quality.ci_groups", ("plan",), "--from", ("first", "second")),
    ("scripts.quality.ci_groups", ("plan",), "--to", ("first", "second")),
    ("scripts.quality.ci_hooks", (), "--group", ("first", "second")),
    ("scripts.quality.ci_hooks", (), "--shard", ("1/2", "2/2")),
    ("scripts.quality.ci_hooks", (), "--from", ("first", "second")),
    ("scripts.quality.ci_hooks", (), "--to", ("first", "second")),
    ("scripts.quality.pre_push", (), "--base", ("first", "second")),
    ("scripts.quality.pre_push", (), "--head", ("first", "second")),
    ("scripts.quality.python_version", (), "--installed", ("first", "second")),
    ("scripts.quality.python_version", (), "--check-journals", ("first", "second")),
    ("scripts.quality.python_version", (), "--rollback", ("first", "second")),
    ("scripts.quality.python_version", (), "--confirm", ("first", "second")),
    ("scripts.quality.run_checks_e2e", (), "--hook", ("first", "second")),
    ("scripts.quality.run_checks_e2e", (), "--shard", ("1/2", "2/2")),
    ("scripts.quality.typecheck", (), "--runtime", ("host", "review")),
    ("scripts.review.inspect_members", (), "--sources", ("ACS", "NY")),
    ("scripts.review.profile_sources", (), "--source", ("mmd", "bls")),
    ("scripts.training.capstone_replication_defects", (), "--scope", ("all", "dataset")),
    ("scripts.training.run_capstone_replication_cases", (), "--scope", ("all", "dataset")),
    ("scripts.training.run_capstone_replication_cases", (), "--case", ("all", "inner_join")),
    ("scripts.training.run_job_action_checks", (), "--case", ("first", "second")),
    ("scripts.training.run_model_checks", (), "--case", ("first", "second")),
)


def command(module: str, *words: str, stop: str = "whole_command") -> CompletedProcess[str]:
    """Run the module's command through tests/flag_entry.py. With ``parse_only`` an accepted command line ends there, so a missing refusal starts no work."""
    return run_command(sys.executable, ["-m", "tests.flag_entry", stop, module, *words], cwd=ROOT, timeout=120)


def words_of(node: ast.expr, loops: Mapping[str, tuple[str, ...]]) -> tuple[str, ...] | None:
    """Every text that ``node`` can be, where ``loops`` holds the texts of each loop name, or None when the code does not say."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return (node.value,)
    if isinstance(node, ast.Name):
        return loops.get(node.id)
    if isinstance(node, ast.FormattedValue):
        return words_of(node.value, loops) if node.conversion == -1 and node.format_spec is None else None
    if isinstance(node, ast.IfExp):
        parts = [words_of(node.body, loops), words_of(node.orelse, loops)]
        return None if None in parts else tuple(word for part in parts if part for word in part)
    if isinstance(node, ast.JoinedStr):
        pieces = [words_of(part, loops) for part in node.values]
        return None if None in pieces else tuple("".join(choice) for choice in itertools.product(*(piece for piece in pieces if piece is not None)))
    return None


def set_by(tree: ast.Module, name: str) -> list[ast.AST]:
    """Every node of the module, in any function or class, that can give ``name`` a value. A wildcard import can give any name a value."""
    found: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.alias):
            found += [node] if (node.asname or node.name.partition(".")[0]) in {name, "*"} else []
        elif isinstance(node, ast.Name):
            found += [node] if node.id == name and not isinstance(node.ctx, ast.Load) else []
        elif name in (getattr(node, "name", None), getattr(node, "arg", None) if isinstance(node, ast.arg) else None, getattr(node, "rest", None)):
            found.append(node)
    return found


def refusal_is_imported(tree: ast.Module) -> bool:
    """True when ``Once`` can mean only the action of ``scripts/command_flags.py`` in the module: only its import from there can set the name."""
    ours = [
        alias
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and (node.module, node.level) == ("scripts.command_flags", 0)
        for alias in node.names
        if alias.name == "Once"
    ]
    return bool(ours) and all(node in ours for node in set_by(tree, "Once"))


def loop_texts(tree: ast.Module) -> dict[str, tuple[str, ...]]:
    """The texts of each name that only loops over written texts set, anywhere in the module. No scope is worked out: a name that anything else sets as well
    (an assignment, a parameter, another kind of loop) is left out, and the check then names the option that uses it."""
    loops: dict[str, list[ast.For]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.For) and isinstance(node.target, ast.Name):
            loops.setdefault(node.target.id, []).append(node)
    texts: dict[str, tuple[str, ...]] = {}
    for name, found in loops.items():
        words = [words_of(item, {}) for loop in found if isinstance(loop.iter, ast.Tuple | ast.List) for item in loop.iter.elts]
        written = all(isinstance(loop.iter, ast.Tuple | ast.List) for loop in found) and None not in words
        if written and len(set_by(tree, name)) == len(found):
            texts[name] = tuple(word for group in words if group for word in group)
    return texts


def drops_a_value(call: ast.Call, loops: Mapping[str, tuple[str, ...]], refuses: bool) -> str | None:
    """The selecting option that ``call`` of ``add_argument`` adds and that keeps only its last value, or None. An option whose name, action or keywords the
    code does not say is one too. ``refuses`` says that ``Once`` is the action that refuses a repeat."""
    names = [words_of(argument, loops) for argument in call.args]
    known = [word for words in names if words is not None for word in words]
    if known and None not in names and not any(word.startswith("-") for word in known):
        return None
    given = {keyword.arg: keyword.value for keyword in call.keywords}
    action = given.get("action")
    if isinstance(action, ast.Constant) and action.value in KEEPING or refuses and isinstance(action, ast.Name) and action.id == "Once":
        return None
    if None in names or None in given:
        return next((word for word in known if word.startswith("-")), f"an option named by {ast.unparse(call)}")
    selecting = [word for word in known if SELECTING.fullmatch(word)] or (known[-1:] if given.keys() & {"choices", "nargs"} else [])
    return selecting[0] if selecting else None


def dropped_values(tree: ast.Module) -> Iterator[tuple[int, str]]:
    """The line and the name of each selecting option of a module that keeps only its last value, on any parser, group or subparser."""

    def visit(node: ast.AST) -> Iterator[tuple[int, str]]:
        called = isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "add_argument"
        if isinstance(node, ast.Call) and called and (name := drops_a_value(node, loops, refuses)):
            yield node.lineno, name
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.Attribute) and child.attr == "add_argument" and not (called and isinstance(node, ast.Call) and child is node.func):
                yield child.lineno, "add_argument used by reference"
            yield from visit(child)

    refuses, loops = refusal_is_imported(tree), loop_texts(tree)
    yield from visit(tree)


IMPORTED = "from scripts.command_flags import Once\n"
PLANTED = {
    "a selecting name with no action": ('parser.add_argument("--table")', ["--table"]),
    "a selecting name with a plain store": ('parser.add_argument("--table", action="store")', ["--table"]),
    "a list that a repeat replaces": ('parser.add_argument("--tables", nargs="+")', ["--tables"]),
    "choices under any name": ('parser.add_argument("--colour", choices=("red", "blue"))', ["--colour"]),
    "a pair of values under any name": ('parser.add_argument("--release", nargs=2)', ["--release"]),
    "an option of a group": ('parser.add_mutually_exclusive_group().add_argument("--suite")', ["--suite"]),
    "an option of a subparser": ('commands = parser.add_subparsers()\ncommands.add_parser("run").add_argument("--shard")', ["--shard"]),
    "a short name before a selecting one": ('parser.add_argument("-t", "--table")', ["--table"]),
    "a name from a loop": ('for name in ("bucket", "table"):\n    parser.add_argument(f"--{name}")', ["--table"]),
    "a name the code does not say": ("parser.add_argument(OPTIONS[0])", ["an option named by parser.add_argument(OPTIONS[0])"]),
    "keywords the code does not say": ('parser.add_argument("--bucket", **settings)', ["--bucket"]),
    "an unknown action": ('parser.add_argument("--table", action=Last)', ["--table"]),
    "a method kept under another name": ('add = parser.add_argument\nadd("--table")', ["add_argument used by reference"]),
    "a refusal": (f'{IMPORTED}parser.add_argument("--table", action=Once)', []),
    "a refusal that a function imports": (f'def cli():\n    {IMPORTED}    parser.add_argument("--table", action=Once)', []),
    "another action whose name ends alike": ('from argparse import _StoreAction as StoreOnce\nparser.add_argument("--table", action=StoreOnce)', ["--table"]),
    "another action under the same name": ('from argparse import _StoreAction as Once\nparser.add_argument("--table", action=Once)', ["--table"]),
    "a name that the module does not import": ('parser.add_argument("--table", action=Once)', ["--table"]),
    "a refusal that the module replaces": (f'{IMPORTED}Once = "store"\nparser.add_argument("--table", action=Once)', ["--table"]),
    "a refusal that a wildcard import can replace": (f'{IMPORTED}from other import *\nparser.add_argument("--table", action=Once)', ["--table"]),
    "a loop name that the loop changes": (
        'for name in ("output",):\n    name = "table"\n    parser.add_argument(f"--{name}")',
        ["an option named by parser.add_argument(f'--{name}')"],
    ),
    "a loop name that a condition changes": (
        'for name in ("output",):\n    if (name := "table"):\n        parser.add_argument(f"--{name}")',
        ["an option named by parser.add_argument(f'--{name}')"],
    ),
    "a loop name that a helper takes as its parameter": (
        'for name in ("output",):\n    def add(name):\n        parser.add_argument(f"--{name}")\n    add("table")',
        ["an option named by parser.add_argument(f'--{name}')"],
    ),
    "a loop name that the end of the loop changes": (
        'for name in ("output",):\n    pass\nelse:\n    name = "table"\n    parser.add_argument(f"--{name}")',
        ["an option named by parser.add_argument(f'--{name}')"],
    ),
    "a loop name that another loop uses": ('for name in ("output",):\n    pass\nfor name in ("table",):\n    parser.add_argument(f"--{name}")', ["--table"]),
    "a refusal that a pattern replaces": (f'{IMPORTED}match action:\n    case {{**Once}}:\n        parser.add_argument("--table", action=Once)', ["--table"]),
    "a class that hides the refusal": (f'{IMPORTED}class Once(Last): ...\nparser.add_argument("--table", action=Once)', ["--table"]),
    "the name in another module": ('from other import flags\nparser.add_argument("--table", action=flags.Once)', ["--table"]),
    "every value": ('parser.add_argument("--table", action="append")', []),
    "a switch": ('parser.add_argument("--only", action="store_true")', []),
    "a path": ('parser.add_argument("--output", type=Path)', []),
    "a positional with choices": ('parser.add_argument("command", choices=("plan", "run"))', []),
}


@pytest.mark.parametrize("form", sorted(PLANTED))
def test_the_syntax_check_names_an_option_that_drops_a_value(form: str) -> None:
    source, expected = PLANTED[form]
    check([name for _, name in dropped_values(ast.parse(source))] == expected, f"{list(dropped_values(ast.parse(source)))}")


def test_no_tracked_module_has_a_selecting_option_that_keeps_only_its_last_value() -> None:
    """The recorded code of the collectors is the one exception, and an exception that is no longer needed fails too."""
    listed = run_command("git", ["ls-files", "-z", "--", "*.py"], cwd=ROOT, timeout=60, check=True).stdout
    found = [(path, line, name) for path in listed.split("\0") if path for line, name in dropped_values(source_tree((ROOT / path).read_bytes(), path))]
    new = [f"{path}:{line}: {name}" for path, line, name in found if (path, name) not in RECORDED]
    check(not new, "give each option action=Once (scripts/command_flags.py) or let it take every value:\n" + "\n".join(new))
    check({(path, name) for path, _, name in found} == RECORDED, f"no longer needed: {sorted(RECORDED - {(path, name) for path, _, name in found})}")


def test_an_exception_stands_only_for_a_module_of_a_collectors_recorded_code() -> None:
    lists = [json.loads(path.read_text(encoding="utf-8")) for path in sorted((ROOT / "config/acquisition").glob("*_code_versions.json"))]
    recorded = {row["file"] for versions in lists for row in versions["versions"][-1]["code_sha256"]}
    check({path for path, _ in RECORDED} <= recorded, f"not recorded: {sorted({path for path, _ in RECORDED} - recorded)}")


@pytest.mark.parametrize(("module", "before", "flag", "values"), REFUSED, ids=[f"{module}{flag}" for module, _, flag, _ in REFUSED])
def test_a_repeated_selecting_flag_is_refused_by_its_name(module: str, before: tuple[str, ...], flag: str, values: tuple[str, str]) -> None:
    result = command(module, *before, flag, *values[0].split(), flag, *values[1].split(), stop="parse_only")
    check(result.returncode == 2 and f"argument {flag}: given more than once" in result.stderr, f"{result.returncode}: {result.stderr[-600:]}")


@pytest.mark.parametrize(
    ("module", "suites", "known"),
    [
        ("scripts.orchestration.run_ecs_launch_e2e", ("core", "operator"), ("host_stop_settles_a_saved_task_that_ecs_forgot", "operator_success")),
        (
            "scripts.orchestration.run_job_catalog_e2e",
            ("chain", "overrides"),
            ("bronze_dag_runs_only_the_bronze_jobs_in_order", "the_generator_fills_every_variable_of_every_job"),
        ),
    ],
)
def test_the_job_runners_select_every_value_of_a_repeated_flag(module: str, suites: tuple[str, str], known: tuple[str, str]) -> None:
    """Each suite holds its case, so the refusal names only the two unknown cases: a dropped suite adds its case and a dropped case leaves its name out."""
    words = [word for suite in suites for word in ("--only", suite)]
    words += [word for case in (*known, "no_such_case", "other_missing_case") for word in ("--case", case)]
    result = command(module, *words)
    check(
        result.returncode == 2 and "no selected suite has the case: no_such_case, other_missing_case\n" in result.stderr,
        f"{result.returncode}: {result.stderr[-600:]}",
    )


def test_one_use_of_a_flag_is_accepted_whatever_its_default_and_each_time_the_parser_reads() -> None:
    """A value equal to the default counts as given, and a parser that reads a second command line starts again."""
    parser = argparse.ArgumentParser(exit_on_error=False)
    parser.add_argument("--scope", action=Once, default="all")
    check([parser.parse_args(words).scope for words in ([], ["--scope", "one"], ["--scope", "two"])] == ["all", "one", "two"], "a single use is stored")
    with pytest.raises(argparse.ArgumentError, match="--scope: given more than once"):
        parser.parse_args(["--scope", "all", "--scope", "one"])


@pytest.mark.parametrize(
    ("module", "words", "flag"),
    [
        ("scripts.lakehouse.layer_acceptance", ("task", "--describe", "missing.json", "--layer", "silver", "--layer", "gold"), "--layer"),
        ("scripts.lakehouse.aws_catalog_setup", ("--seconds", "0", "principal", "--identity", "reader", "--identity", "features"), "--identity"),
    ],
)
def test_a_module_that_may_not_load_the_flag_module_refuses_the_repeat_itself(module: str, words: tuple[str, ...], flag: str) -> None:
    """The words end the command in an error before any work when the refusal is missing."""
    result = command(module, *words)
    check(result.returncode == 2 and f"argument {flag}: given more than once" in result.stderr, f"{result.returncode}: {result.stderr[-600:]}")


def test_the_job_bootstrap_refuses_a_second_job_before_it_reads_one() -> None:
    """The bootstrap runs isolated from the repository, so it refuses the repeat itself."""
    words = ["--job-sha256", "0", "--inputs", "in", "--workspace", "out", "--run-id", "r", "--generation", "1", "--attempt-id", "a", "--try-id", "t"]
    words += ["--template", "t", "--job", "first.json", "--job", "second.json"]
    result = run_command(sys.executable, ["-I", "services/hai/bootstrap/run.py", *words], cwd=ROOT, timeout=60)
    check(result.returncode == 2 and "error: one job file" in result.stderr, f"{result.returncode}: {result.stderr[-300:]}")


def test_the_airflow_image_check_loads_the_dag_runs_without_the_repository_on_its_path() -> None:
    """The check container loads real_image_dags.py by its path before the repository folder is on ``sys.path``, so the file imports no repository module at
    its top level."""
    load = "import runpy; runpy.run_path('scripts/orchestration/real_image_dags.py', run_name='real_image_dags')"
    result = run_command(sys.executable, ["-I", "-c", load], cwd=ROOT, timeout=60)
    check(result.returncode == 0, result.stderr[-600:])
