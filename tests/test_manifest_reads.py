"""The static check that a pinned silver path reads its run manifest and no declaration file, with a planted defect for each way a module could read one."""

from __future__ import annotations

import ast
import itertools
import os
import re
import symtable
import sys
import textwrap
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest

from scripts.quality import manifest_reads
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]

PLANTED = {
    "the bronze table map opened by path": 'def f():\n    return Path("config/lakehouse/bronze_tables.json").read_text()\n',
    "a publish contract opened by path": 'def f(root):\n    return open(root / "data_contracts/lakehouse/silver_publish.json")\n',
    "the silver sources opened by path": 'def f(root):\n    return (root / "dbt/models/silver/staging/_bronze__sources.yml").read_text()\n',
    "the pin code opened by path": 'def f(root):\n    return (root / "scripts/lakehouse/pins.py").read_text()\n',
    "an f-string that builds a contract path": 'def f(root, name):\n    return (root / f"data_contracts/lakehouse/{name}").read_text()\n',
    "the table map constant": "def f():\n    return TABLE_MAP.read_text()\n",
    "the table map constant of a module": "def f(pins):\n    return pins.TABLE_MAP.read_text()\n",
    "an imported path constant": "from scripts.lakehouse.manifest_source import BRONZE_MAP\n",
    "the file reader of the pin tables": "def f(pins, root):\n    return pins.mapped_tables(root)\n",
    "the checkout reader of the manifest": "def f(source, root):\n    return source.from_checkout(root, 'a' * 40)\n",
    "the archive reader of declarations": "def f(source, tar):\n    return source.from_tar(tar, 'a' * 40)\n",
}


@pytest.mark.parametrize("name", sorted(PLANTED))
def test_a_planted_declaration_read_in_a_whole_module_scope_is_found(name: str) -> None:
    found = manifest_reads.problems("orchestration/example.py", PLANTED[name], None)
    check(len(found) == 1 and found[0].startswith("orchestration/example.py:"), f"{name}: {found}")


@pytest.mark.parametrize("name", sorted(PLANTED))
def test_a_planted_declaration_read_in_a_scoped_function_is_found_and_one_outside_it_is_not(name: str) -> None:
    inside = PLANTED[name].replace("def f(", "def accept(", 1) if "def f(" in PLANTED[name] else PLANTED[name]
    if "def f(" not in PLANTED[name]:
        return  # a module-level import is only in scope for a whole-module scope
    check(len(manifest_reads.problems("orchestration/launcher.py", inside, ("accept",))) == 1, f"{name}: not found in its function")
    check(manifest_reads.problems("orchestration/launcher.py", PLANTED[name], ("accept", "other")) != [], "the missing scope function is itself a finding")
    outside = PLANTED[name] + "def accept():\n    return 1\n"
    check(manifest_reads.problems("orchestration/launcher.py", outside, ("accept",)) == [], f"{name}: a read in a function outside the scope is not a finding")


def test_the_one_allowed_read_is_the_launchers_submit_and_only_there() -> None:
    call = "    return source.from_checkout(root, 'a' * 40)\n"
    source = f"def freeze_manifest(source, root):\n{call}\ndef record_pins(source, root):\n{call}"
    found = manifest_reads.problems("orchestration/launcher.py", source, ("freeze_manifest", "record_pins"))
    check(len(found) == 1 and found[0].startswith("orchestration/launcher.py:5:"), f"only the call outside the submit is found: {found}")


def test_a_docstring_or_a_comment_that_names_a_declaration_file_is_not_a_read() -> None:
    source = 'def f():\n    """Reads no bronze_tables.json and no data_contracts/lakehouse file."""\n    # config/lakehouse/bronze_tables.json\n    return 1\n'
    check(manifest_reads.problems("orchestration/example.py", source, None) == [], "prose is not a read")


def test_a_scope_that_names_a_function_the_module_lacks_is_a_finding() -> None:
    found = manifest_reads.problems("orchestration/launcher.py", "def other():\n    return 1\n", ("record_pins",))
    check(len(found) == 1 and "record_pins" in found[0], f"{found}")


def test_a_scoped_module_that_cannot_be_read_is_a_finding(tmp_path: Path) -> None:
    found = manifest_reads.findings(tmp_path, {"orchestration/missing.py": None})
    check(len(found) == 1 and "cannot be read" in found[0], f"{found}")


def test_the_tree_is_clean_and_the_defect_the_design_replaced_is_found_in_the_launcher() -> None:
    check(manifest_reads.findings() == [], f"{manifest_reads.findings()}")
    source = (ROOT / "orchestration/launcher.py").read_text()
    names = manifest_reads.SCOPES["orchestration/launcher.py"]
    marker = '            tables = set(self.run_manifest_of(run["run_id"], run).publish_contracts[source])\n'
    check(marker in source, "the acceptance reads the publication tables from the manifest")
    planted = source.replace(
        marker,
        '            tables = set(json.loads((Path(attempt["checkout"]) / "data_contracts/lakehouse/silver_publish.json").read_text())["publish"]["tables"])\n',
    )
    found = manifest_reads.problems("orchestration/launcher.py", planted, names)
    check(len(found) == 1 and "data_contracts/lakehouse" in found[0], f"the checkout read that pin acceptance made before the manifest is found: {found}")


def test_a_planted_declaration_read_in_the_dictionary_acceptance_is_found() -> None:
    """The metadata job judges a silver run's dictionaries by the declaration its caller read from the run's staged manifest: a checkout read
    planted back in ``publish_problem`` is a finding, and one in ``run``, which reads the bronze and gold declarations, is not."""
    path = "scripts/infrastructure/openmetadata_dictionary_edges.py"
    source = (ROOT / path).read_text()
    marker = '    if (refused := failed_rebuilds(record)) != "":\n        return refused\n    published = '
    check(source.count(marker) == 1, "publish_problem reads the rebuild failures, then the published tables")
    read = "    ecs_lineage.declared_lineage(layer)\n"
    planted = source.replace(marker, marker.replace("    published = ", read + "    published = "), 1)
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(len(found) == 1 and "declared_lineage" in found[0], f"the checkout read planted in publish_problem is not found: {found}")
    outside = source.replace("    features_run = environment.get(", read.replace("layer", '"silver"') + "    features_run = environment.get(", 1)
    check(outside != source and manifest_reads.problems(path, outside, manifest_reads.SCOPES[path]) == [], "run, outside the scope, is not judged")


# --- the check covers the real aliases, the entry points and their helpers ---


def test_a_planted_read_in_the_silver_build_entry_point_is_found() -> None:
    path = "scripts/lakehouse/layer_run.py"
    source = (ROOT / path).read_text()
    planted = source.replace("def build(job: Job) -> None:\n", 'def build(job: Job) -> None:\n    Path("config/lakehouse/bronze_tables.json").read_text()\n', 1)
    check(planted != source, "the silver build entry point is where the plant goes")
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(len(found) == 1 and "bronze_tables.json" in found[0], f"the read planted in layer_run.build is not found: {found}")


def test_a_planted_read_in_a_helper_of_a_scoped_function_is_found() -> None:
    path = "scripts/lakehouse/layer_run.py"
    source = (ROOT / path).read_text()
    helper = 'def declared_map() -> str:\n    return Path("config/lakehouse/bronze_tables.json").read_text()\n\n\n'
    planted = source.replace("def pin(job: Job) -> None:\n", helper + "def pin(job: Job) -> None:\n    declared_map()\n", 1)
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(len(found) == 1 and "bronze_tables.json" in found[0], f"the read in a helper that the pin calls is not found: {found}")


def test_a_planted_read_through_an_imported_alias_in_service_construction_is_found() -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    marker = '    values = {name: os.environ.get(name, "") for name in SETTINGS}\n'
    check(marker in source, "the service construction is where the plant goes")
    planted = "from orchestration.ecs_preflight import TABLE_MAP_FILE\n" + source.replace(
        marker, marker + "    collections = (ROOT / TABLE_MAP_FILE).read_text()\n", 1
    )
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(any("TABLE_MAP_FILE" in item for item in found), f"the table map read through the preflight's alias is not found: {found}")
    attribute = source.replace(marker, marker + "    collections = (ROOT / ecs_preflight.TABLE_MAP_FILE).read_text()\n", 1)
    found = manifest_reads.problems(path, "from orchestration import ecs_preflight\n" + attribute, manifest_reads.SCOPES[path])
    check(any("TABLE_MAP_FILE" in item for item in found), f"the alias used as a module attribute is not found: {found}")


def test_an_alias_of_an_alias_in_another_module_is_resolved() -> None:
    aliases = manifest_reads.path_aliases(
        {
            "orchestration/one.py": 'MAP = Path("config/lakehouse/bronze_tables.json")\n',
            "orchestration/two.py": "from orchestration.one import MAP\nAGAIN = MAP\n",
        }
    )
    check({"MAP", "AGAIN"} <= set(aliases.get("orchestration.two", {})) and "MAP" in aliases.get("orchestration.one", {}), f"{aliases}")


# --- a read through a helper of another module, in every call form, is found ---

EVIDENCE_STEP = "def evidence_step(request: SubmissionRequest, context: Mapping[str, Any], selections: Mapping[str, str]) -> dict[str, Any]:\n"
HELPER_FORMS = {
    "a function-level import of the helper, called by its local name": (
        "    from orchestration.local_declarations import declared_lineage as declared\n    declared('bronze')\n"
    ),
    "the helper called as an attribute of its module imported in the function": (
        "    from orchestration import local_declarations\n    local_declarations.declared_lineage('bronze')\n"
    ),
    "the helper's module imported by its dotted name under another name": (
        "    import orchestration.local_declarations as found\n    found.declared_lineage('bronze')\n"
    ),
    "the helper's module imported by a dynamic import": "    importlib.import_module('orchestration.local_declarations').declared_lineage('bronze')\n",
    "the helper fetched by name from a module": "    from orchestration import ecs_lineage\n    getattr(ecs_lineage, 'declared_lineage')('bronze')\n",
    "the helper passed on without a call": "    from orchestration import ecs_lineage\n    partial(ecs_lineage.declared_lineage, 'bronze')\n",
    "the manifest maker of a checkout reached through its module": (
        "    from scripts.lakehouse import manifest_source as made\n    made.from_checkout(ROOT, 'a' * 40)\n"
    ),
}


@pytest.mark.parametrize("form", sorted(HELPER_FORMS))
def test_a_declaration_read_through_a_helper_of_another_module_is_found_in_every_call_form(form: str) -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    check(EVIDENCE_STEP in source, "the evidence step is where the plant goes")
    planted = source.replace(EVIDENCE_STEP, EVIDENCE_STEP + HELPER_FORMS[form], 1)
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(found != [] and all("evidence_step" in item or ":" in item for item in found), f"{form}: the read through the helper is not found: {found}")
    check(manifest_reads.problems(path, source, manifest_reads.SCOPES[path]) == [], "the module as committed has no finding")


def test_a_helper_that_reads_a_declaration_two_modules_away_is_a_reader() -> None:
    sources = {
        "orchestration/one.py": 'def tables():\n    return Path("config/lakehouse/bronze_tables.json").read_text()\n',
        "orchestration/two.py": "from orchestration.one import tables\n\n\ndef wrapped():\n    return tables()\n",
        "orchestration/three.py": "from orchestration import two\n\n\ndef accept():\n    return two.wrapped()\n",
    }
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    check({("orchestration.one", "tables"), ("orchestration.two", "wrapped")} <= readers, f"the readers: {readers}")
    found = manifest_reads.problems("orchestration/three.py", sources["orchestration/three.py"], ("accept",), readers=readers, aliases={})
    check(len(found) == 1 and "wrapped" in found[0], f"the call of a reader two modules away is found: {found}")


# --- every import form (absolute, relative, dynamic) is resolved to its module ---

IMPORT_FORMS = {
    "a relative import of the reader": "    from .ecs_lineage import declared_lineage as reader\n    reader('bronze')\n",
    "a relative import of the reader's module": "    from . import ecs_lineage\n    ecs_lineage.declared_lineage('bronze')\n",
    "a relative import two levels up": "    from ..orchestration.ecs_lineage import declared_lineage\n    declared_lineage('bronze')\n",
    "a relative import of a declaration module": "    from . import local_declarations\n    local_declarations\n",
    "a dynamic import called on the spot": "    importlib.import_module('orchestration.ecs_lineage').declared_lineage('bronze')\n",
    "a dynamic import kept in a name": "    found = importlib.import_module('orchestration.ecs_lineage')\n    found.declared_lineage('bronze')\n",
    "a relative dynamic import with its package": "    import_module('.ecs_lineage', 'orchestration').declared_lineage('bronze')\n",
    "a relative dynamic import with its package by keyword": (
        "    importlib.import_module('.ecs_lineage', package='orchestration').declared_lineage('bronze')\n"
    ),
    "a dynamic import fetched by name": "    getattr(importlib.import_module('orchestration.ecs_lineage'), 'declared_lineage')('bronze')\n",
    "a built-in import with a from list": "    __import__('orchestration.ecs_lineage', fromlist=['declared_lineage']).declared_lineage('bronze')\n",
    "a dynamic import of a module whose name is not a constant": "    importlib.import_module(name).declared_lineage('bronze')\n",
    # one name-binding pass resolves every statement that binds a name and every alias of an import function
    "a fully qualified import": "    import scripts.lakehouse.bronze\n    scripts.lakehouse.bronze.load_table_map()\n",
    "a fully qualified import of a declaration module": "    import orchestration.local_declarations\n    orchestration.local_declarations\n",
    "a dynamic import kept in an annotated name": (
        "    found: object = importlib.import_module('orchestration.ecs_lineage')\n    found.declared_lineage('bronze')\n"
    ),
    "a dynamic import kept by an augmented assignment": (
        "    found = None\n    found += importlib.import_module('orchestration.ecs_lineage')\n    found.declared_lineage('bronze')\n"
    ),
    "a dynamic import kept by an assignment expression": (
        "    if (found := importlib.import_module('orchestration.ecs_lineage')) is not None:\n        found.declared_lineage('bronze')\n"
    ),
    "a dynamic import kept by tuple unpacking": (
        "    found, _ = importlib.import_module('orchestration.ecs_lineage'), 0\n    found.declared_lineage('bronze')\n"
    ),
    "a module kept in a second name": "    from orchestration import ecs_lineage\n    again = ecs_lineage\n    again.declared_lineage('bronze')\n",
    "a reader kept in a second name": "    from orchestration.ecs_lineage import declared_lineage\n    again: object = declared_lineage\n    again('bronze')\n",
    "an alias of the built-in import": (
        "    from builtins import __import__ as load\n    load('orchestration.ecs_lineage', fromlist=['declared_lineage']).declared_lineage('bronze')\n"
    ),
    "the built-in import as an attribute of builtins": (
        "    import builtins\n    builtins.__import__('orchestration.ecs_lineage', fromlist=['x']).declared_lineage('bronze')\n"
    ),
    "an alias of builtins kept in a name": (
        "    import builtins as b\n    load = b.__import__\n    load('orchestration.ecs_lineage', fromlist=['x']).declared_lineage('bronze')\n"
    ),
    "an alias of import_module kept in a name": "    load = importlib.import_module\n    load('orchestration.ecs_lineage').declared_lineage('bronze')\n",
    "importlib kept in another name": "    import importlib as loader\n    loader.import_module('orchestration.ecs_lineage').declared_lineage('bronze')\n",
}


@pytest.mark.parametrize("form", sorted(IMPORT_FORMS))
def test_a_declaration_read_through_any_import_form_is_found(form: str) -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    check(EVIDENCE_STEP in source, "the evidence step is where the plant goes")
    planted = source.replace(EVIDENCE_STEP, EVIDENCE_STEP + IMPORT_FORMS[form], 1)
    found = manifest_reads.problems(path, planted, manifest_reads.SCOPES[path])
    check(found != [], f"{form}: the read is not found")


def test_a_reader_reached_through_relative_and_dynamic_imports_two_modules_away_is_a_reader() -> None:
    sources = {
        "orchestration/one.py": 'def tables():\n    return Path("config/lakehouse/bronze_tables.json").read_text()\n',
        "orchestration/two.py": "from .one import tables\n\n\ndef wrapped():\n    return tables()\n",
        "orchestration/three.py": "import importlib\n\n\ndef again():\n    return importlib.import_module('.two', 'orchestration').wrapped()\n",
        "orchestration/four.py": "from . import three\n\n\ndef accept():\n    return three.again()\n",
    }
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    expected = {("orchestration.one", "tables"), ("orchestration.two", "wrapped"), ("orchestration.three", "again")}
    check(expected <= readers, f"the readers: {readers}")
    found = manifest_reads.problems("orchestration/four.py", sources["orchestration/four.py"], ("accept",), readers=readers, aliases={})
    check(len(found) == 1 and "again" in found[0], f"the call of a reader through relative and dynamic imports is found: {found}")


def test_a_relative_import_of_a_path_constant_is_an_alias() -> None:
    aliases = manifest_reads.path_aliases(
        {
            "orchestration/one.py": 'MAP = Path("config/lakehouse/bronze_tables.json")\n',
            "orchestration/two.py": "from .one import MAP\nAGAIN = MAP\n",
        }
    )
    check({"MAP", "AGAIN"} <= set(aliases.get("orchestration.two", {})), f"{aliases}")


def test_dynamic_imports_of_constant_names_outside_the_declarations_are_not_findings() -> None:
    source = "def accept():\n    return importlib.import_module('yaml').safe_load('a: 1')\n"
    check(manifest_reads.problems("orchestration/launcher.py", source, ("accept",)) == [], "a dynamic import of an unrelated module is no finding")


# --- a name is resolved in its own scope (function, class, module), as Python resolves it ---

SCOPE_FORMS = {
    "a later function binds the same local alias to another module": (
        "def review_first():\n    import orchestration.ecs_lineage as lineage\n    return lineage.declared_lineage('bronze')\n\n\n"
        "def review_second():\n    import orchestration.job_lineage as lineage\n    return lineage\n"
    ),
    "an earlier function binds the same local alias to another module": (
        "def review_second():\n    import orchestration.job_lineage as lineage\n    return lineage\n\n\n"
        "def review_first():\n    import orchestration.ecs_lineage as lineage\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a class body binds the module's alias to another module": (
        "import orchestration.ecs_lineage as review_lineage\n\n\nclass ReviewHolder:\n    import orchestration.job_lineage as review_lineage\n\n"
        "    def read(self):\n        return review_lineage.declared_lineage('bronze')\n"
    ),
    "a nested function binds the alias to another module": (
        "def review_outer():\n    import orchestration.ecs_lineage as lineage\n\n    def review_inner():\n        import orchestration.job_lineage as lineage\n"
        "        return lineage\n\n    review_inner()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a function binds a module name through a global statement": (
        "def review_bind():\n    global review_lineage\n    import orchestration.ecs_lineage as review_lineage\n\n\n"
        "def review_read():\n    return review_lineage.declared_lineage('bronze')\n"
    ),
    "a function binds an enclosing name through a nonlocal statement": (
        "def review_outer():\n    lineage = None\n\n    def review_bind():\n        nonlocal lineage\n        import orchestration.ecs_lineage as lineage\n\n"
        "    review_bind()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a nonlocal statement binds the name of a function two levels out": (
        "def review_outer():\n    lineage = None\n\n    def review_middle():\n        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as lineage\n\n        review_bind()\n\n"
        "    review_middle()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a nonlocal statement binds the name of a function three levels out": (
        "def review_outer():\n    lineage = None\n\n    def review_upper():\n        def review_lower():\n            def review_bind():\n"
        "                nonlocal lineage\n                import orchestration.ecs_lineage as lineage\n\n            review_bind()\n\n"
        "        review_lower()\n\n    review_upper()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a nonlocal statement in a method binds the name of the function around its class": (
        "def review_outer():\n    lineage = None\n\n    class ReviewHolder:\n        lineage = None\n\n        def bind(self):\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as lineage\n\n    ReviewHolder().bind()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a nonlocal statement binds the name of the nearest function that binds it": (
        "def review_outer():\n    lineage = None\n\n    def review_middle():\n        lineage = None\n\n"
        "        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as lineage\n\n        review_bind()\n        return lineage.declared_lineage('bronze')\n\n"
        "    return review_middle()\n"
    ),
    "a nonlocal statement binds a parameter of an enclosing function": (
        "def review_outer(lineage):\n    def review_middle():\n        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as lineage\n\n        review_bind()\n\n"
        "    review_middle()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a nonlocal name two levels out takes a module from an alias the inner function imports": (
        "def review_outer():\n    lineage = None\n\n    def review_middle():\n        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as imported\n            lineage = imported\n\n        review_bind()\n\n"
        "    review_middle()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "one assignment binds two nonlocal names whose functions differ": (
        "def review_outer():\n    binding = None\n\n    def review_middle():\n        marker = ''\n\n        def review_bind():\n"
        "            nonlocal binding, marker\n            import orchestration.ecs_lineage\n"
        "            binding = marker = orchestration.ecs_lineage\n\n        review_bind()\n        return marker.declared_lineage('bronze')\n\n"
        "    return review_middle()\n"
    ),
    "a function reads a global name that the function around it binds to another module": (
        "import orchestration.ecs_lineage as review_global\n\n\ndef review_outer():\n    import orchestration.job_lineage as review_global\n\n"
        "    def review_inner():\n        global review_global\n        return review_global.declared_lineage('bronze')\n\n"
        "    return review_inner, review_global\n"
    ),
    "one function binds the alias again after the read": (
        "def review_rebound():\n    import orchestration.ecs_lineage as lineage\n    lineage.declared_lineage('bronze')\n"
        "    import orchestration.job_lineage as lineage\n    return lineage\n"
    ),
    "a module binds the alias inside a try statement": (
        "try:\n    import orchestration.ecs_lineage as review_lineage\nexcept ImportError:\n    review_lineage = None\n\n\n"
        "def review_read():\n    return review_lineage.declared_lineage('bronze')\n"
    ),
}


@pytest.mark.parametrize("form", sorted(SCOPE_FORMS))
def test_the_same_alias_bound_to_different_modules_in_different_scopes_is_resolved_per_scope(form: str) -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    found = manifest_reads.problems(path, source + "\n\n" + SCOPE_FORMS[form], manifest_reads.SCOPES[path])
    check(any("declared_lineage" in item for item in found), f"{form}: the read through the alias is not found: {found}")


UNBOUND_NONLOCAL = {
    "no enclosing function binds the name": (
        "def review_alone():\n    def review_bind():\n        nonlocal lineage\n        import orchestration.ecs_lineage as lineage\n\n    review_bind()\n"
    ),
    "the function between declares the name global": (
        "def review_outer():\n    lineage = None\n\n    def review_middle():\n        global lineage\n\n"
        "        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.job_lineage as lineage\n\n        review_bind()\n\n    review_middle()\n    return lineage\n"
    ),
    "a nonlocal statement at module level": "nonlocal lineage\n",
    "a nonlocal statement names a parameter of its own function": (
        "def review_outer():\n    lineage = None\n\n    def review_bind(lineage):\n        nonlocal lineage\n\n    return review_bind\n"
    ),
}


@pytest.mark.parametrize("form", sorted(UNBOUND_NONLOCAL))
def test_a_nonlocal_name_that_no_enclosing_function_binds_is_a_finding(form: str) -> None:
    # Python refuses both forms at compile time (no binding for nonlocal), so the check cannot tell which scope the binding reaches: it refuses.
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    found = manifest_reads.problems(path, source + "\n\n" + UNBOUND_NONLOCAL[form], manifest_reads.SCOPES[path])
    check(any("nonlocal" in item and "cannot tell which binding" in item for item in found), f"{form}: the nonlocal statement is not refused: {found}")


def test_aliases_of_other_modules_in_other_scopes_are_no_finding() -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    planted = (
        "\n\ndef review_one():\n    import orchestration.job_lineage as lineage\n    return lineage\n\n\n"
        "def review_two():\n    import json as lineage\n    return lineage.dumps({})\n"
    )
    check(manifest_reads.problems(path, source + planted, manifest_reads.SCOPES[path]) == [], "aliases of modules that read nothing are no finding")


def test_a_reader_whose_nested_function_binds_its_alias_to_another_module_is_a_reader() -> None:
    sources = {
        "orchestration/one.py": 'def tables():\n    return Path("config/lakehouse/bronze_tables.json").read_text()\n',
        "orchestration/zero.py": "def tables():\n    return 0\n",
        "orchestration/two.py": (
            "def wrapped():\n    import orchestration.one as helper\n\n    def inner():\n        import orchestration.zero as helper\n        return helper\n\n"
            "    inner()\n    return helper.tables()\n"
        ),
    }
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    check(("orchestration.two", "wrapped") in readers, f"the readers: {readers}")


# --- each name binds in the scope CPython's symbol table gives it, its value read in the scope that assigns it ---

NONLOCAL_READS = {
    "a module from an alias the inner function imports": (
        "def review_outer():\n    lineage = None\n\n    def review_middle():\n        def review_bind():\n            nonlocal lineage\n"
        "            import orchestration.ecs_lineage as imported\n            lineage = imported\n\n        review_bind()\n\n"
        "    review_middle()\n    return lineage.declared_lineage('bronze')\n"
    ),
    "a function the inner function imports": (
        "def review_outer():\n    reader = None\n\n    def review_middle():\n        def review_bind():\n            nonlocal reader\n"
        "            from orchestration.ecs_lineage import declared_lineage\n            reader = declared_lineage\n\n        review_bind()\n\n"
        "    review_middle()\n    return reader('bronze')\n"
    ),
}


@pytest.mark.parametrize("form", sorted(NONLOCAL_READS))
def test_a_read_through_a_nonlocal_name_bound_two_levels_in_is_found_at_the_read(form: str) -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text() + "\n\n"
    planted = NONLOCAL_READS[form]
    line = source.count("\n") + planted[: planted.index("('bronze')")].count("\n") + 1
    found = manifest_reads.problems(path, source + planted, manifest_reads.SCOPES[path])
    check(any(item.startswith(f"{path}:{line}: ") and "declared_lineage" in item for item in found), f"{form}: no finding at line {line}: {found}")


def test_one_assignment_that_binds_a_nonlocal_name_and_a_local_name_binds_each_in_its_own_scope() -> None:
    path = "orchestration/airflow_steps.py"
    source = (ROOT / path).read_text()
    planted = (
        "\n\ndef review_scopes_distinct_assignments():\n    from types import SimpleNamespace\n    from importlib import import_module\n    saved = None\n"
        "    lineage = SimpleNamespace(declared_lineage=len)\n\n    def review_middle():\n        def review_inner():\n            nonlocal saved\n"
        "            saved, lineage = 'ready', import_module('orchestration.ecs_lineage')\n            return lineage\n\n        return review_inner()\n\n"
        "    review_middle()\n    return lineage.declared_lineage('safe'), saved\n"
    )
    check(manifest_reads.problems(path, source + planted, manifest_reads.SCOPES[path]) == [], "the inner local alias is not the outer function's name")


# --- scopes pair with symbol tables by structure, names compare as CPython mangles them ---

HEADER = "import importlib as import_api\n\n\n"
TARGET = "(lambda: ((loader := import_api.import_module), loader(name))[1])()"  # a lambda with a local alias that makes a dynamic import of a name
DECOY = "(lambda spare: spare)"  # a lambda whose symbols differ from the target's, so a wrong pairing of tables shows
SAME_LINE = {
    "a lambda default": "def scope(name):\n    return (lambda argument=(lambda spare: spare): ((loader := import_api.import_module), loader(name))[1])()\n",
    "a dictionary key and value": f"def scope(name):\n    return {{{DECOY}('a'): {TARGET}, {DECOY}('b'): {DECOY}}}\n",
    "a comprehension result and iterator": f"def scope(name):\n    return [{TARGET} for item in {DECOY}(())]\n",
    "a comprehension condition and a second iterator": (
        f"def scope(name):\n    return [{TARGET} for item in {DECOY}(()) if {DECOY}(item) for other in {DECOY}(())]\n"
    ),
    "a dictionary comprehension": f"def scope(name):\n    return {{{DECOY}(item): {TARGET} for item in {DECOY}(())}}\n",
    "a generator expression": f"def scope(name):\n    return list({TARGET} for item in {DECOY}(()))\n",
    "call arguments and keywords": f"def scope(name):\n    return max({DECOY}(1), key={TARGET}, default={DECOY}(2))\n",
    "a conditional expression": f"def scope(name):\n    return {DECOY}(1) if {DECOY}(2) else {TARGET}\n",
    "defaults and annotations of every kind of parameter": (
        f"def scope(name, first: {DECOY} = {DECOY}, /, second: {DECOY} = {DECOY}, *rest: {DECOY}, third: {DECOY} = {DECOY}, **others: {DECOY}) -> {DECOY}:\n"
        f"    return {TARGET}\n"
    ),
    "bases and keywords of a class": f"class Scope({DECOY}, metaclass={DECOY}):\n    def method(self, name):\n        return {TARGET}\n",
    "a nested comprehension": f"def scope(name):\n    return [[{TARGET} for inner in {DECOY}(())] for outer in {DECOY}(())]\n",
    "a subscript and a slice": f"def scope(name):\n    return {DECOY}[{DECOY}(1) : {TARGET} : {DECOY}(2)]\n",
    "a formatted string": f"def scope(name):\n    return f'{{{DECOY}(1)}} {{{TARGET}}} {{{DECOY}(2)}}'\n",
}


def numbered(source: str) -> str:
    """``source`` with each decoy lambda given a parameter of its own, so a table of one is never the table of another."""
    counter = itertools.count()
    return re.sub(re.escape(DECOY), lambda _: f"(lambda p{(n := next(counter))}: p{n})", source)


def scope_mismatches(text: str) -> list[str]:
    """Each scope of ``text`` whose paired symbol table is another scope's: a function or lambda whose parameters are not the table's, a class or function of
    another name."""
    tree = ast.parse(text)
    tables = manifest_reads.pair_tables(tree, symtable.symtable(text, "<module>", "exec"))
    found = []
    for node in ast.walk(tree):
        if id(node) not in tables or not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            continue
        table = tables[id(node)]
        if isinstance(node, ast.ClassDef):
            same = table.get_name() == node.name
        else:
            arguments = node.args
            names = {item.arg for item in [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs, arguments.vararg, arguments.kwarg] if item}
            given = cast("symtable.Function", table).get_parameters()  # a private parameter is listed under its mangled name
            listed = all(name in given or (name.startswith("__") and any(item.endswith(name) for item in given)) for name in names)
            same = listed and len(given) == len(names) and table.get_lineno() == node.lineno
        if not same:
            found.append(f"line {node.lineno}")
    return found


@pytest.mark.parametrize("form", sorted(SAME_LINE))
def test_scopes_on_one_line_pair_with_their_own_symbol_tables(form: str) -> None:
    # CPython visits scopes in an order of its own (a default before its lambda, a dictionary value before its key), so a pairing by line number or by the
    # order of the syntax tree gives a scope another one's symbols: the alias of the target is lost and the dynamic import of a name is missed.
    found = manifest_reads.problems("orchestration/airflow_steps.py", HEADER + SAME_LINE[form], None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{form}: {found}")


@pytest.mark.parametrize("form", sorted(SAME_LINE))
def test_every_scope_of_a_one_line_form_is_paired_with_its_own_table(form: str) -> None:
    check(scope_mismatches(HEADER + numbered(SAME_LINE[form])) == [], f"{form}: scopes paired with the tables of others")


def test_one_lambda_alone_on_its_line_is_found() -> None:
    found = manifest_reads.problems("orchestration/airflow_steps.py", HEADER + f"def scope(name):\n    return {TARGET}\n", None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{found}")


def test_a_scope_the_symbol_table_does_not_give_the_syntax_tree_fails_closed() -> None:
    # The syntax tree of one module paired with the symbol table of another: every difference of structure is a finding, never a silent pairing.
    one, other = "def scope():\n    return (lambda: 1)\n", "def scope():\n    return 1\n"
    with pytest.raises(manifest_reads.ScopeError, match="symbol table has no scope"):
        manifest_reads.pair_tables(ast.parse(one), symtable.symtable(other, "<module>", "exec"))
    with pytest.raises(manifest_reads.ScopeError, match="syntax tree has no scope"):
        manifest_reads.pair_tables(ast.parse(other), symtable.symtable(one, "<module>", "exec"))
    swapped = "class scope:\n    return_value = (lambda: 1)\n"
    with pytest.raises(manifest_reads.ScopeError, match="symbol table has no scope|syntax tree has no scope|is not"):
        manifest_reads.pair_tables(ast.parse(one), symtable.symtable(swapped, "<module>", "exec"))


def test_two_scopes_of_one_name_and_line_are_each_paired_in_the_order_python_visits_them() -> None:
    source = "def f(a=(lambda x: 1), b=(lambda y: 2)): return (lambda z: 3)\n"
    tree = ast.parse(source)
    tables = manifest_reads.pair_tables(tree, symtable.symtable(source, "<module>", "exec"))
    pairs = {
        tuple(arg.arg for arg in node.args.args): tuple(cast("symtable.Function", tables[id(node)]).get_parameters())
        for node in ast.walk(tree)
        if isinstance(node, ast.Lambda)
    }
    check(pairs == {("x",): ("x",), ("y",): ("y",), ("z",): ("z",)}, f"{pairs}")


FUNCTIONS_NAMED_LIKE_COMPREHENSIONS = (
    "def genexpr():\n    return 0\n\n\ndef listcomp():\n    return [item for item in (lambda: [1])()]\n\n\nclass dictcomp:\n    pass\n"
)


def test_a_function_named_like_a_comprehension_is_paired_by_its_place_in_the_tree() -> None:
    path = "orchestration/airflow_steps.py"
    check(manifest_reads.problems(path, FUNCTIONS_NAMED_LIKE_COMPREHENSIONS, None, aliases={}, readers=set()) == [], "paired by structure, no finding")


GENERIC_FORMS = {
    "a generic function": "def scope[T: (lambda bound: 0)](name: T, other=(lambda spare: spare)) -> (lambda ret: 0):\n    return {t}\n",
    "a generic method": "class Scope:\n    def method[T](self, name: T):\n        return {t}\n",
    "a generic class": "class Scope[T: (lambda bound: 0)]((lambda base: 0)):\n    def method(self, name):\n        return {t}\n",
    "a type alias": "type Alias[T] = (lambda value: 0)\n\n\ndef scope(name):\n    return {t}\n",
    "a type alias without parameters": "type Alias = (lambda value: 0)\n\n\ndef scope(name):\n    return {t}\n",
}


@pytest.mark.parametrize("form", sorted(GENERIC_FORMS))
def test_type_parameters_are_paired_and_the_read_in_the_scope_is_found(form: str) -> None:
    source = HEADER + GENERIC_FORMS[form].format(t=TARGET)
    found = manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{form}: {found}")


ORDERED = {
    "a try statement": (
        "def scope(name):\n    try:\n        first = {d}\n    except ({d}, ValueError):\n        second = {d}\n    else:\n        third = {d}\n"
        "    finally:\n        fourth = {d}\n    return {t}\n"
    ),
    "decorators and defaults": "@{d}\n@{d}\ndef scope(name, a={d}, *, b={d}):\n    return {t}\n",
    "a with statement": "def scope(name):\n    with {d} as first, {d} as second:\n        return {t}\n",
    "a match statement": "def scope(name):\n    match {d}(1):\n        case 1 if {d}(2):\n            return {t}\n",
    "an annotated assignment": "def scope(name):\n    value: {d} = {d}(1)\n    return {t}\n",
}


@pytest.mark.parametrize("form", sorted(ORDERED))
def test_statements_pair_their_scopes_in_the_order_python_visits_them(form: str) -> None:
    source = HEADER + ORDERED[form].format(t=TARGET, d=DECOY)
    found = manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{form}: {found}")


@pytest.mark.parametrize("form", sorted(ORDERED))
def test_every_scope_of_a_statement_form_is_paired_with_its_own_table(form: str) -> None:
    check(scope_mismatches(HEADER + numbered(ORDERED[form].format(t=TARGET, d=DECOY))) == [], f"{form}: scopes paired with the tables of others")


@pytest.mark.parametrize("form", sorted(GENERIC_FORMS))
def test_every_scope_of_a_generic_form_is_paired_with_its_own_table(form: str) -> None:
    check(scope_mismatches(HEADER + numbered(GENERIC_FORMS[form].format(t=TARGET))) == [], f"{form}: scopes paired with the tables of others")


def test_a_lambda_in_an_annotation_that_is_never_evaluated_has_no_scope_and_the_read_after_it_is_found() -> None:
    # Under ``from __future__ import annotations`` the symbol table leaves annotations out, so their lambdas have no table.
    source = (
        "from __future__ import annotations\n"
        + HEADER
        + f"def scope(name, a: (lambda x: x) = 1) -> (lambda y: y):\n    value: (lambda z: z) = 1\n    return {TARGET}\n"
    )
    found = manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{found}")


def test_every_module_of_the_standard_library_and_the_repository_pairs_scope_for_scope() -> None:
    # A property of the pairing over real code: the syntax tree and the symbol table agree on every module Python itself ships (3.13; later
    # versions add annotation scopes, and then the check refuses the module, which this test does not cover) and on every module of this repository.
    if sys.version_info[:2] != (3, 13):
        pytest.skip("the visit order is replicated for Python 3.13")
    paths = sorted(Path(os.__file__).parent.glob("*.py")) + [path for folder in ("orchestration", "scripts") for path in sorted((ROOT / folder).rglob("*.py"))]
    failed = []
    for path in paths:
        try:
            text = path.read_text()
            tree, table = ast.parse(text), symtable.symtable(text, str(path), "exec")
        except (SyntaxError, ValueError, UnicodeDecodeError, OSError):
            continue
        try:
            paired = manifest_reads.pair_tables(tree, table)
        except manifest_reads.ScopeError as error:
            failed.append(f"{path}:{error.line}: {error.why}")
            continue
        scopes = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef))]
        failed += [f"{path}:{node.lineno}: no table" for node in scopes if id(node) not in paired]
        failed += [f"{path}:{line}: another scope's table" for line in scope_mismatches(text)]
    check(len(paths) > 300 and not failed, f"{len(paths)} modules, unpaired: {failed[:5]}")


PRIVATE = {
    "a local alias in a method": ("class Review:\n    def method(self, name):\n        __loader = import_api.import_module\n        return __loader(name)\n"),
    "a local alias in a method of a class with leading underscores": (
        "class __Review:\n    def method(self, name):\n        __loader = import_api.import_module\n        return __loader(name)\n"
    ),
    "the class body itself": ("class Review:\n    name = input()\n    __loader = import_api.import_module\n    loaded = __loader(name)\n"),
    "a dunder name, which is not mangled": (
        "class Review:\n    def method(self, name):\n        __loader__ = import_api.import_module\n        return __loader__(name)\n"
    ),
    "one variable spelled both ways": (
        "class Review:\n    def method(self, name):\n        __loader = import_api.import_module\n        return _Review__loader(name)\n"
    ),
    "a nonlocal statement of a private name": (
        "class Review:\n    def method(self, name):\n        __loader = None\n\n        def bind():\n            nonlocal __loader\n"
        "            __loader = import_api.import_module\n\n        bind()\n        return __loader(name)\n"
    ),
    "a global statement of a private name": (
        "class Review:\n    def method(self, name):\n        global __loader\n        __loader = import_api.import_module\n"
        "        return _Review__loader(name)\n"
    ),
    "a private import": (
        "class Review:\n    def method(self, name):\n        from importlib import import_module as __loader\n        return __loader(name)\n"
    ),
    "a private function name in a nested class": (
        "class Review:\n    class Inner:\n        def method(self, name):\n            __loader = import_api.import_module\n            return __loader(name)\n"
    ),
}


@pytest.mark.parametrize("form", sorted(PRIVATE))
def test_a_private_name_binds_and_reads_under_the_name_python_gives_it(form: str) -> None:
    # CPython mangles __name in a class to _Class__name before it binds or reads it, so the symbol table lists the mangled name: compared unmangled, the
    # alias is not the scope's own and the dynamic import of a name through it is missed.
    found = manifest_reads.problems("orchestration/airflow_steps.py", HEADER + PRIVATE[form], None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{form}: {found}")


def test_a_private_name_outside_a_class_is_not_mangled() -> None:
    source = HEADER + "def scope(name):\n    __loader = import_api.import_module\n    return __loader(name)\n"
    found = manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set())
    check(len(found) == 1 and "imports a module whose name is not a constant" in found[0], f"{found}")


def test_a_private_method_is_a_helper_of_its_class_under_its_mangled_name() -> None:
    sources = {
        "orchestration/one.py": (
            "class Reader:\n    def __tables(self):\n        return Path('config/lakehouse/bronze_tables.json').read_text()\n\n"
            "    def tables(self):\n        return self.__tables()\n"
        ),
    }
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    check(("orchestration.one", "tables") in readers, f"the readers: {readers}")


def test_a_private_import_of_a_dotted_module_cannot_be_named_and_fails_closed() -> None:
    source = "class Review:\n    def method(self):\n        import __package.module\n"
    found = manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set())
    check(len(found) == 1 and "cannot tell which binding" in found[0], f"{found}")


# --- every binding form CPython mangles in a class is mangled, as CPython does ---


def symbol_names(source: str) -> set[str] | None:
    """Every name that CPython's symbol tables of ``source`` list (the tables of every scope), or None when this Python refuses the source. The tables list
    each name as the compiler uses it, so a private name is listed under its mangled name."""
    try:
        table = symtable.symtable(source, "<form>", "exec")
    except SyntaxError:
        return None
    found: set[str] = set()
    pending = [table]
    while pending:
        current = pending.pop()
        found.update(current.get_identifiers())
        pending += current.get_children()
    return found


def tree_names(source: str) -> tuple[set[str], set[str]]:
    """The identifiers of ``source`` after ``mangle_names``, in two sets: the names a symbol table lists (a name that is read or bound, a parameter, a
    definition, the name an import binds, an exception, a pattern capture, a type parameter, a ``global`` or ``nonlocal`` name) and the others, which only
    the compiled code names (an attribute, the module of an import and the member it takes from it). A keyword of a call and a keyword pattern are no
    names of the compiled code."""
    tree = ast.parse(source)
    manifest_reads.mangle_names(tree)
    symbols: set[str] = set()
    others: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            symbols.add(node.id)
        elif isinstance(node, ast.Attribute):
            others.add(node.attr)
        elif isinstance(node, ast.arg):
            symbols.add(node.arg)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.TypeVar, ast.ParamSpec, ast.TypeVarTuple)):
            symbols.add(node.name)
        elif isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)):
            symbols.update([node.name] if node.name else [])
        elif isinstance(node, ast.MatchMapping) and node.rest is not None:
            symbols.add(node.rest)
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            symbols.update(node.names)
        elif isinstance(node, ast.Import):
            symbols.update(alias.asname or alias.name.split(".")[0] for alias in node.names)
            for alias in node.names:
                others.add(alias.name)
                if alias.asname:
                    others.update(alias.name.split(".")[1:])
        elif isinstance(node, ast.ImportFrom):
            symbols.update(alias.asname or alias.name for alias in node.names)
            others.update(alias.name for alias in node.names)
            if node.module is not None:
                others.add(node.module)
    return symbols, others


def private_part(names: set[str]) -> set[str]:
    return {name for name in names if "__z" in name}


PRIVATE_FORMS = {
    "an assignment and a read": "__zq = 1\nx = __zq",
    "an attribute target and an attribute read": "self.__zq = 1\nx = self.__zr",
    "an import": "import __zq",
    "an import with a private alias": "import __zq as __zr",
    "an import of a dotted module with a private alias": "import a.__zq as __zr",
    "an import of a dotted module with a plain alias": "import a.__zq as b",
    "an import of a module whose first name is private, with an alias": "import __zq.b as c",
    "an import of a dotted module with a private submodule": "import a.__zq",
    "a name imported from a module": "from a import __zq",
    "a name imported from a module under a private alias": "from a import __zq as __zr",
    "a private name imported from a module under a plain alias": "from a import __zq as b",
    "a plain name imported from a module under a private alias": "from a import b as __zq",
    "a name imported from a private module": "from __zq import b",
    "a name imported from a relative private module": "from .__zq import b",
    "a private name imported from the package of a relative import": "from . import __zq",
    "a name imported from a dotted module with a private part": "from a.__zq import b",
    "several imported names": "from a import (__zq, b as __zr, __zs as c)",
    "a function": "def __zq():\n    pass",
    "an asynchronous function": "async def __zq():\n    pass",
    "a class": "class __zq:\n    pass",
    "the parameters of every kind": "def f(__zq, /, __zr, *__zs, __zt=1, **__zu):\n    pass",
    "the parameters of a lambda": "f = lambda __zq, *__zr, __zs=1, **__zt: __zq",
    "a decorator, a default and annotations": "@__zq\ndef f(a: __zr = __zs) -> __zt:\n    pass",
    "the bases and keywords of a class": "class D(__zq, metaclass=__zr):\n    pass",
    "a keyword of a call, which is not a name": "f(__zq=1)",
    "an exception name": "try:\n    pass\nexcept E as __zq:\n    pass",
    "an exception group name": "try:\n    pass\nexcept* E as __zq:\n    pass",
    "a with and a for target": "with a as __zq:\n    pass\nfor __zr in b:\n    pass",
    "a starred and a tuple target": "a, *__zq = x\n(__zr, __zs) = y",
    "an annotated and an augmented assignment": "__zq: int = 1\n__zr += 1",
    "an assignment expression": "x = (__zq := 1)",
    "a global statement": "global __zq\n__zq = 1",
    "a nonlocal statement": "def outer():\n    __zq = 1\n\n    def inner():\n        nonlocal __zq\n        __zq = 2",
    "a deletion": "del __zq",
    "a comprehension": "x = [__zq for __zr in __zs if __zt]",
    "a formatted string": "x = f'{__zq} {self.__zr}'",
    "the patterns of a match statement": (
        "match x:\n    case K(__zk=__zq):\n        pass\n    case {'a': __zr, **__zs}:\n        pass\n    case [1, *__zt]:\n        pass\n"
        "    case [2] as __zu:\n        pass\n    case a.__zv:\n        pass"
    ),
    "a dunder name, which is not mangled": "__zq__ = 1\nx = self.__zr__",
    "a nested class": "class Inner:\n    def method(self):\n        __zq = 1\n        self.__zr = 2",
    "a generic function": "def f[__zq](a: __zq) -> __zr:\n    pass",
    "a generic function with a bound": "def f[T: __zq]():\n    pass",
    "a generic class": "class D[__zq](__zr):\n    pass",
    "a generic class with a bound and keywords": "class D[T: __zq](metaclass=__zr):\n    pass",
    "a generic class with a decorator and a body": "@__zq\nclass D[T](__zr):\n    x = __zs\n\n    def method(self):\n        return __zt",
    "a type alias": "type A[__zq] = __zr",
    "a type parameter with a default": "def f[T = __zq]():\n    pass",
    "a generic class whose base reads its private type parameter and another private name": "class D[__zq](G[__zq, __zr]):\n    pass",
    "a generic class whose keywords read its private type parameter and another private name": "class D[__zq](metaclass=__zq, other=__zr):\n    pass",
    "a generic class whose bounds read its private type parameter and another private name": "class D[__zq, U: __zq, V: (__zq, __zr)]:\n    pass",
    "a generic class whose default reads its private type parameter and another private name": "class D[__zq, V = __zq, W = __zr]:\n    pass",
    "a generic class whose lambdas read its private type parameter and others": "class D[__zq](f(lambda __zq: __zq, lambda __zr: __zs)):\n    pass",
    "a generic class whose attributes are its private type parameter and others": "class D[__zq](f(x.__zq, x.__zr)):\n    pass",
    "a generic class whose comprehension targets its private type parameter": "class D[__zq](f([__zq for __zr in __zs])):\n    pass",
    "a generic class with a private type parameter inside a generic class": "class D[__zq](G[__zq]):\n    class E[__zr](H[__zq, __zr, __zs]):\n        pass",
    "a generic class with a plain type parameter and private names in its bases": "class D[T](G[T, __zq], metaclass=__zr):\n    pass",
}
PLACES = {
    "the body of a class": "class C:\n{body}\n",
    "a method of a class": "class C:\n    def method(self):\n{method}\n",
    "a class of a class": "class C:\n    class D:\n{inner}\n",
    "a class with leading underscores": "class __C:\n    def method(self):\n{method}\n",
    "a class with one leading underscore": "class _C:\n    def method(self):\n{method}\n",
    "a class of underscores only": "class ___:\n    def method(self):\n{method}\n",
    "a function that is no method": "def function():\n{body}\n",
    "the module": "{module}\n",
}


def placed(form: str, place: str) -> str:
    body = PRIVATE_FORMS[form]
    return PLACES[place].format(
        body=textwrap.indent(body, "    "),
        method=textwrap.indent(body, "        "),
        inner=textwrap.indent(body, "        "),
        module=body,
    )


@pytest.mark.parametrize("place", sorted(PLACES))
@pytest.mark.parametrize("form", sorted(PRIVATE_FORMS))
def test_every_name_a_symbol_table_lists_is_the_name_cpython_gives_it_in_a_class(form: str, place: str) -> None:
    # CPython's symbol tables of the same source are the authority for the names of its scopes: they list a private name under its mangled name, whatever
    # the form that binds or reads it.
    source = placed(form, place)
    listed = symbol_names(source)
    if listed is None:
        pytest.skip("this Python refuses the form")
    ours, _ = tree_names(source)
    check(private_part(ours) == private_part(listed), f"{form} in {place}: {private_part(ours)} != {private_part(listed)}")


# What the compiled code of a form names beyond its symbol tables (attributes, the module of an import and the member it takes), recorded from CPython 3.12.16
# and 3.13.18 for a form in the body or a method of a class ``C``; a form not listed names nothing more. The build records the compiler runs that gave them.
COMPILED_ONLY = {
    "a dunder name, which is not mangled": {"__zr__"},
    "a formatted string": {"_C__zr"},
    "a generic class whose attributes are its private type parameter and others": {"__zr"},
    "a name imported from a dotted module with a private part": {"a.__zq"},
    "a name imported from a module under a private alias": {"_C__zq"},
    "a name imported from a private module": {"_C__zq"},
    "a name imported from a relative private module": {"_C__zq"},
    "a nested class": {"_Inner__zr"},
    "a private name imported from a module under a plain alias": {"_C__zq"},
    "an attribute target and an attribute read": {"_C__zq", "_C__zr"},
    "an import of a dotted module with a plain alias": {"__zq", "a.__zq"},
    "an import of a dotted module with a private alias": {"__zq", "a.__zq"},
    "an import of a dotted module with a private submodule": {"a.__zq"},
    "an import of a module whose first name is private, with an alias": {"__zq.b"},
    "an import with a private alias": {"_C__zq"},
    "several imported names": {"_C__zs"},
    "the patterns of a match statement": {"_C__zv"},
}


@pytest.mark.parametrize("place", ["the body of a class", "a method of a class"])
@pytest.mark.parametrize("form", sorted(PRIVATE_FORMS))
def test_the_attributes_and_imports_of_a_class_have_the_names_its_compiled_code_holds(form: str, place: str) -> None:
    source = placed(form, place)
    if symbol_names(source) is None:
        pytest.skip("this Python refuses the form")
    symbols, others = tree_names(source)
    check(private_part(others - symbols) == COMPILED_ONLY.get(form, set()), f"{form} in {place}: {private_part(others - symbols)}")


def test_a_keyword_of_a_call_and_a_keyword_pattern_stay_as_written() -> None:
    tree = ast.parse("class C:\n    def m(self, x):\n        f(__zq=1)\n        match x:\n            case K(__zk=1):\n                pass\n")
    manifest_reads.mangle_names(tree)
    keyword = next(node for node in ast.walk(tree) if isinstance(node, ast.keyword))
    pattern = next(node for node in ast.walk(tree) if isinstance(node, ast.MatchClass))
    check(keyword.arg == "__zq" and pattern.kwd_attrs == ["__zk"], f"{keyword.arg} {pattern.kwd_attrs}")


def test_the_names_of_every_module_of_the_standard_library_and_the_repository_include_those_cpython_lists() -> None:
    # CPython's own result for each module: every private name its symbol tables list (``_Class__name``) is a name of the syntax tree after ``mangle_names``.
    paths = sorted(Path(os.__file__).parent.rglob("*.py")) + [path for folder in ("orchestration", "scripts") for path in sorted((ROOT / folder).rglob("*.py"))]
    failed, compared = [], 0
    for path in paths:
        try:
            text = path.read_text()
            listed = symbol_names(text)
            ours, _ = tree_names(text)
        except (SyntaxError, ValueError, UnicodeDecodeError, OSError, manifest_reads.ScopeError):
            continue
        if listed is None:
            continue
        wanted = {name for name in listed if name.startswith("_") and "__" in name and not name.endswith("__")}
        compared += len(wanted)
        failed += [f"{path}: {name}" for name in sorted(wanted - ours)]
    check(compared > 100 and not failed, f"{compared} private names compared, missing: {failed[:5]}")


IMPORT_AS = "        from orchestration import __reader_module as helper_module\n        return helper_module.read_declaration()\n"
PRIVATE_READERS = {
    "a private function imported by name": (
        "class ReviewBinder:\n    def method(self):\n        from orchestration.review_target import __reader as call_reader\n        return call_reader()\n"
    ),
    "a private function imported by name and called under it": (
        "class ReviewBinder:\n    def method(self):\n        from orchestration.review_target import __reader\n        return __reader()\n"
    ),
    "a private module imported from its package": "class ReviewBinder:\n    def method(self):\n" + IMPORT_AS,
    "a private module imported from its package by a relative import": (
        "class ReviewBinder:\n    def method(self):\n        from . import __reader_module as helper_module\n        return helper_module.read_declaration()\n"
    ),
}
READ = 'return open("bronze_tables.json").read()\n'
PRIVATE_TARGETS = {
    "orchestration/review_target.py": f"def _ReviewBinder__reader():\n    {READ}\n\ndef nonprivate_reader():\n    {READ}",
    "orchestration/_ReviewBinder__reader_module.py": f"def read_declaration():\n    {READ}",
}


@pytest.mark.parametrize("form", sorted(PRIVATE_READERS))
def test_a_declaration_read_through_an_import_of_a_private_name_is_found_where_cpython_resolves_it(form: str) -> None:
    # CPython imports the member or the module under its mangled name: the reader is ``_ReviewBinder__reader``, never ``__reader``.
    sources = {**PRIVATE_TARGETS, "orchestration/review_binder.py": PRIVATE_READERS[form]}
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    found = manifest_reads.problems("orchestration/review_binder.py", PRIVATE_READERS[form], None, aliases={}, readers=readers)
    check(found != [], f"{form}: the read through the private import is not found: {readers}")


def test_a_dotted_module_name_is_not_mangled_so_it_names_the_module_as_written() -> None:
    # CPython leaves a name that holds a dot as it is: this import reaches ``orchestration/__reader_module.py``, a module of that very name.
    body = "class ReviewBinder:\n    def method(self):\n        from orchestration.__reader_module import read_declaration\n        return read_declaration()\n"
    sources = {"orchestration/__reader_module.py": f"def read_declaration():\n    {READ}", "orchestration/review_binder.py": body}
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    found = manifest_reads.problems("orchestration/review_binder.py", body, None, aliases={}, readers=readers)
    check(found != [], f"the module is a reader under the name as written: {readers}")


def test_a_nonprivate_reader_imported_in_a_class_is_found_under_its_own_name() -> None:
    sources = dict(PRIVATE_TARGETS)
    body = "class ReviewBinder:\n    def method(self):\n        from orchestration.review_target import nonprivate_reader as plain\n        return plain()\n"
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    found = manifest_reads.problems("orchestration/review_binder.py", body, None, aliases={}, readers=readers)
    check(found != [] and all("nonprivate_reader" in item for item in found), f"the nonprivate reader is found under its own name: {found}")


# --- a comprehension that Python inlines has no table, so a function of its name keeps its own ---

INLINED = {
    "a list comprehension": ("[x for x in y]", "listcomp"),
    "a set comprehension": ("{x for x in y}", "setcomp"),
    "a dictionary comprehension": ("{x: 1 for x in y}", "dictcomp"),
}


INLINED_PLACES = {
    "the module": "values = {comprehension}\n\n\ndef {name}():\n    return 0\n",
    "a class body": "class Holder:\n    values = {comprehension}\n\n    def {name}(self):\n        return 0\n",
    "a function body": "def scope(y):\n    values = {comprehension}\n\n    def {name}():\n        return 0\n\n    return values, {name}\n",
    "a class named like it": "values = {comprehension}\n\n\nclass {name}:\n    pass\n",
    "a comprehension within a comprehension": "values = [{comprehension} for z in w]\n\n\ndef {name}():\n    return 0\n",
}


@pytest.mark.parametrize("place", sorted(INLINED_PLACES))
@pytest.mark.parametrize("form", sorted(INLINED))
def test_a_scope_named_like_an_inlined_comprehension_has_its_own_table(form: str, place: str) -> None:
    # Python inlines a list, set or dictionary comprehension into the table around it: it has no table, so a scope of its name does not consume one.
    comprehension, name = INLINED[form]
    source = INLINED_PLACES[place].format(comprehension=comprehension, name=name)
    tree = ast.parse(source)
    tables = manifest_reads.pair_tables(tree, symtable.symtable(source, "<module>", "exec"))
    scopes = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.Lambda))]
    check(all(id(node) in tables and tables[id(node)].get_lineno() == node.lineno for node in scopes), f"{form} in {place}: a scope has another scope's table")
    check(manifest_reads.problems("orchestration/airflow_steps.py", source, None, aliases={}, readers=set()) == [], f"{form} in {place}: a finding")


def test_a_generator_expression_keeps_its_table_and_a_function_of_its_name_has_another() -> None:
    source = "def scope(y):\n    return list(x for x in y)\n\n\ndef genexpr():\n    return 0\n"
    tree = ast.parse(source)
    tables = manifest_reads.pair_tables(tree, symtable.symtable(source, "<module>", "exec"))
    named = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "genexpr")
    check(tables[id(named)].get_lineno() == named.lineno, "the function genexpr is paired with its own table, not the generator's")


@pytest.mark.parametrize("shape", ["a type alias", "the bound of a type parameter", "an annotation of a generic method"])
def test_a_comprehension_in_an_annotation_scope_of_a_class_keeps_its_table(shape: str) -> None:
    # Python 3.13 gives a comprehension of such a scope a table of its own: it is not inlined.
    inside = {
        "a type alias": "    type A = [x for x in y]\n",
        "the bound of a type parameter": "    def method[T: [x for x in y]](self):\n        return 0\n",
        "an annotation of a generic method": "    def method[T](self, a: [x for x in y]):\n        return 0\n",
    }[shape]
    source = f"class Holder:\n{inside}\n\ndef listcomp():\n    return 0\n"
    tree = ast.parse(source)
    tables = manifest_reads.pair_tables(tree, symtable.symtable(source, "<module>", "exec"))
    named = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "listcomp")
    check(tables[id(named)].get_lineno() == named.lineno, f"{shape}: listcomp paired with the comprehension's table")


# --- a private type parameter of a generic class is read under the name Python gives it ---

READER_TARGET = {"orchestration/review_target.py": f"def read_declaration():\n    {READ}"}
GENERIC_HEADERS = {
    "a base": "class Review[{p}](Base[{p}, {r}]):",
    "a keyword": "class Review[{p}](metaclass={p}, other={r}):",
    "a bound": "class Review[{p}, U: {p}, V: {r}](Base[U]):",
    "a constraint": "class Review[{p}, U: ({p}, {r})](Base[U]):",
    "a lambda": "class Review[{p}](Base[lambda: {p}, lambda: {r}]):",
    "an attribute": "class Review[{p}]({p}.name, {r}.name):",
    "a default": "class Review[{p}, U = {p}, V = {r}](Base[U]):",
}


def generic_module(header: str, alias: str) -> str:
    return f"from orchestration.review_target import read_declaration as {alias}\n\n\ndef new_attempt():\n    {header}\n        pass\n\n    return Review\n"


def generic_findings(header: str, alias: str) -> list[str] | None:
    """The findings of the real check for the guarded function ``new_attempt`` of a launcher module, which defines a generic class with ``header``, where the
    module imports a reader as ``alias``; None when this Python refuses the module."""
    source = generic_module(header, alias)
    if symbol_names(source) is None:
        return None
    sources = {**READER_TARGET, "orchestration/launcher.py": source}
    readers = manifest_reads.reader_functions(sources, manifest_reads.path_aliases(sources))
    return manifest_reads.problems("orchestration/launcher.py", source, ("new_attempt",), aliases={}, readers=readers)


@pytest.mark.parametrize("shape", sorted(GENERIC_HEADERS))
def test_a_private_type_parameter_of_a_generic_class_is_not_the_reader_an_outer_module_imports_under_its_name(shape: str) -> None:
    # CPython loads ``__T`` in a base, keyword, bound, default or lambda of ``class D[__T]`` as ``_D__T``, the type parameter: the module's own reader named
    # ``__T`` is not read there, and the check must not report it.
    found = generic_findings(GENERIC_HEADERS[shape].format(p="__T", r="__T"), "__T")
    if found is None:
        pytest.skip("this Python refuses the form")
    check(found == [], f"{shape}: the type parameter is reported as the outer reader: {found}")


@pytest.mark.parametrize("shape", sorted(GENERIC_HEADERS))
def test_a_private_name_in_a_generic_class_header_that_is_no_type_parameter_still_reads_the_outer_name(shape: str) -> None:
    # Python mangles only the type parameters of the class in that scope: ``__Outer`` stays as written and reaches the module's reader.
    found = generic_findings(GENERIC_HEADERS[shape].format(p="__T", r="__Outer"), "__Outer")
    if found is None:
        pytest.skip("this Python refuses the form")
    check(found != [] and all("read_declaration" in item for item in found), f"{shape}: the outer reader is not found: {found}")


@pytest.mark.parametrize("shape", sorted(GENERIC_HEADERS))
def test_a_generic_class_header_with_a_renamed_outer_reader_has_no_finding(shape: str) -> None:
    found = generic_findings(GENERIC_HEADERS[shape].format(p="__T", r="__T"), "OuterReader")
    if found is None:
        pytest.skip("this Python refuses the form")
    check(found == [], f"{shape}: {found}")


# --- a module is read with the encoding Python gives it, at every path the check reads one ---

HELPER_BODY = 'def reviews_checkout():\n    return open("bronze_tables.json").read()\n'
SCOPED_BODY = "def accept():\n    return Path('config/lakehouse/bronze_tables.json').read_text()\n"
BOM = b"\xef\xbb\xbf"


def cr_lines(text: str) -> str:
    return text.replace("\n", "\r")


VALID_ENCODINGS: dict[str, Callable[[str], bytes]] = {
    "plain UTF-8": lambda body: body.encode(),
    "UTF-8 with a byte order mark": lambda body: BOM + body.encode(),
    "a UTF-8 declaration and a non-ASCII comment": lambda body: ("# coding: utf-8\n# qwz\u00e9\n" + body).encode(),
    "a Latin-1 declaration and a Latin-1 comment": lambda body: ("# -*- coding: latin-1 -*-\n# qwz\u00e9\n" + body).encode("latin-1"),
    "a declaration on the second line after a shebang line": lambda body: (
        "#!/usr/bin/env python\n# vim: set fileencoding=latin-1 :\n# qwz\u00e9\n" + body
    ).encode("latin-1"),
    "a Windows 1252 declaration": lambda body: ("# coding=cp1252\n# \u20ac\n" + body).encode("cp1252"),
    "a byte order mark and a UTF-8 declaration": lambda body: BOM + ("# coding: utf-8\n# qwz\u00e9\n" + body).encode(),
    "a declaration of a UTF-16 text in a Latin-1 file name alias": lambda body: ("# coding: ISO-8859-1\n# qwz\u00e9\n" + body).encode("latin-1"),
    "a Latin-1 declaration with a non-ASCII comment on its line": lambda body: ("# -*- coding: latin-1 -*- qwz\u00e9\n" + body).encode("latin-1"),
    "a second line declaration with a non-ASCII comment on its line": lambda body: ("#!x\n# coding: latin-1 qwz\u00e9\n" + body).encode("latin-1"),
    "CR line ends and a declaration on the first line": lambda body: cr_lines("# coding: latin-1\n# qwz\u00e9\n" + body).encode("latin-1"),
    "CR line ends and a declaration after a shebang line": lambda body: cr_lines("#!x\n# coding: latin-1\n# qwz\u00e9\n" + body).encode("latin-1"),
    "CR line ends and a declaration after a blank line": lambda body: cr_lines("\n# coding: latin-1\n# qwz\u00e9\n" + body).encode("latin-1"),
    "CRLF line ends and a Latin-1 declaration": lambda body: ("# coding: latin-1\n# qwz\u00e9\n" + body).replace("\n", "\r\n").encode("latin-1"),
    "a byte order mark and CR line ends": lambda body: BOM + cr_lines("# qwz\u00e9\n" + body).encode(),
}
REFUSED_ENCODINGS: dict[str, Callable[[str], bytes]] = {
    "a byte order mark and a Latin-1 declaration": lambda body: BOM + ("# coding: latin-1\n" + body).encode(),
    "an encoding Python does not know": lambda body: ("# coding: no-such-encoding\n" + body).encode(),
    "bytes that are not UTF-8 and no declaration": lambda body: ("# qwz\u00e9\n" + body).encode("latin-1"),
    "CR line ends, bytes that are not UTF-8 and no declaration": lambda body: cr_lines("# qwz\u00e9\n" + body).encode("latin-1"),
    "a UTF-8 declaration and bytes that are not UTF-8": lambda body: ("# coding: utf-8\n# qwz\u00e9\n" + body).encode("latin-1"),
    "a byte order mark and bytes that are not UTF-8": lambda body: BOM + ("# qwz\u00e9\n" + body).encode("latin-1"),
    "a declaration on the third line, which Python ignores": lambda body: ("#!x\n#\n# coding: latin-1\n# qwz\u00e9\n" + body).encode("latin-1"),
    "a codec that fails on every input": lambda body: ("# coding: undefined\n" + body).encode(),
    "a codec that is no text encoding": lambda body: ("# coding: rot13\n" + body).encode(),
}
UNPARSABLE: dict[str, tuple[bytes, str]] = {
    "a null byte": (b"X = 1\n\x00\n", "Python refuses"),
    "a syntax error": (b"def (:\n", "Python refuses"),
    "a UTF-16 declaration on single byte text": (b"# coding: utf-16\nX = 1\n", "cannot be read as Python source"),
}


def module_tree(root: Path, files: dict[str, bytes]) -> Path:
    for name, data in files.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    return root


@pytest.mark.parametrize("variant", sorted(VALID_ENCODINGS))
def test_every_module_python_can_read_is_discovered_with_the_same_readers_whatever_its_encoding(variant: str, tmp_path: Path) -> None:
    # The helper compiles as Python source in every variant; the readers of the module found through them equal those of the plain UTF-8 file.
    plain = module_tree(tmp_path / "plain", {"orchestration/review_target.py": VALID_ENCODINGS["plain UTF-8"](HELPER_BODY)})
    other = module_tree(tmp_path / "other", {"orchestration/review_target.py": VALID_ENCODINGS[variant](HELPER_BODY)})
    expected_sources, found_sources = manifest_reads.repository_sources(plain), manifest_reads.repository_sources(other)
    check(list(found_sources) == ["orchestration/review_target.py"], f"{variant}: the module is not discovered: {list(found_sources)}")
    expected = manifest_reads.reader_functions(expected_sources, manifest_reads.path_aliases(expected_sources))
    found = manifest_reads.reader_functions(found_sources, manifest_reads.path_aliases(found_sources))
    check(found == expected and expected != set(), f"{variant}: the readers {found} are not those of the plain file {expected}")


@pytest.mark.parametrize("variant", sorted(VALID_ENCODINGS))
def test_a_declaration_read_of_a_scoped_module_is_found_whatever_its_encoding(variant: str, tmp_path: Path) -> None:
    data = VALID_ENCODINGS[variant](SCOPED_BODY)
    ast.parse(data, "airflow_steps.py")
    root = module_tree(tmp_path, {"orchestration/airflow_steps.py": data})
    found = manifest_reads.findings(root, {"orchestration/airflow_steps.py": ("accept",)})
    check(len(found) == 1 and "names the declaration file" in found[0], f"{variant}: {found}")


@pytest.mark.parametrize("variant", sorted(REFUSED_ENCODINGS))
def test_a_module_python_refuses_to_read_is_a_finding_on_every_path_and_never_a_silent_skip(variant: str, tmp_path: Path) -> None:
    data = REFUSED_ENCODINGS[variant](SCOPED_BODY)
    root = module_tree(
        tmp_path, {"orchestration/airflow_steps.py": data, "orchestration/review_target.py": REFUSED_ENCODINGS[variant](HELPER_BODY), "dags/step.py": data}
    )
    direct = manifest_reads.findings(root, {"orchestration/airflow_steps.py": ("accept",), "dags/step.py": ("accept",)})
    check(
        any(item.startswith("dags/step.py:1:") and "cannot be read as Python source" in item for item in direct),
        f"{variant}: a scope outside the searched folders: {direct}",
    )
    check(any("cannot be read as Python source" in item and item.startswith("orchestration/airflow_steps.py:1:") for item in direct), f"{variant}: {direct}")
    check(
        any("cannot be read as Python source" in item and item.startswith("orchestration/review_target.py:1:") for item in direct),
        f"{variant}: discovery: {direct}",
    )
    check(all("qwz" not in item and "bronze_tables" not in item for item in direct), f"{variant}: a finding names a value of the module: {direct}")


@pytest.mark.parametrize("variant", sorted(VALID_ENCODINGS))
def test_a_module_without_a_declaration_read_has_no_finding_whatever_its_encoding(variant: str, tmp_path: Path) -> None:
    data = VALID_ENCODINGS[variant]("def accept():\n    return 1\n")
    root = module_tree(tmp_path, {"orchestration/airflow_steps.py": data, "orchestration/review_target.py": data})
    found = manifest_reads.findings(root, {"orchestration/airflow_steps.py": ("accept",)})
    check(found == [], f"{variant}: {found}")


@pytest.mark.parametrize("variant", sorted(UNPARSABLE))
def test_a_scoped_module_python_cannot_parse_is_a_finding(variant: str, tmp_path: Path) -> None:
    data, why = UNPARSABLE[variant]
    root = module_tree(tmp_path, {"orchestration/airflow_steps.py": data})
    found = manifest_reads.findings(root, {"orchestration/airflow_steps.py": None})
    check(len(found) == 1 and why in found[0], f"{variant}: {found}")
