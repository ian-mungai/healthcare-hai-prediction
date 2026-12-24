"""Fail when a module on a pinned silver path opens a declaration file instead of reading the run manifest.

A pinned silver run is judged only by its run manifest (``orchestration/run_manifest.py``): the job's pin writer, the dbt variables of a build, the launcher's
completion check and pin acceptance, the Airflow steps, the lineage replay and the run acceptance read the manifest and no declaration file of a checkout. A
reader of a checkout's declaration is a reader of current state, which is the defect that six rounds of the silver pin design found one reader at a time.

The scopes below name each module on those paths, whole or by function. In a scope no string names the bronze table map, the silver dbt sources, the publish
contracts or the pin code, no name of the constants that hold those paths is used, and no function that reads those files is used in any form: called,
passed on, imported (at module level or in a function), reached as an attribute of its module, fetched by name with ``getattr`` or through a dynamic import
of its module. Every import form resolves to its module: absolute (a dotted name at any depth), relative (``from .module import name``, against the package
of the file) and dynamic (``importlib.import_module`` with or without its package, ``__import__``, called on the spot, kept in a name or fetched with
``getattr``); a dynamic import whose module name is not a constant cannot be resolved, so in a scope it is a finding. Names are bound by one pass over
every statement that binds one (an import, an assignment, an annotated or augmented assignment, an assignment expression, tuple unpacking), so a module,
a function or an import function (``importlib.import_module``, ``builtins.__import__``) kept in another name resolves as the original does. A name is
resolved in its own scope, as Python resolves it, and which scope owns a name is CPython's own answer, from the standard library's ``symtable`` on the same
source: a function, lambda or class body binds its own names over those of the functions and the module around it (a class body's names are not seen by the
functions in it), a ``global`` name belongs to the module and a ``nonlocal`` name to the nearest enclosing function that binds it, and the value of such a
binding is read in the scope that assigns it. A name is the name CPython gives it: a private name ``__name`` in a class is ``_Class__name``. Scopes pair with
symbol tables by the structure of both trees, in the order CPython visits them, never by line. A name that one scope binds to more than one module or
function is checked as each of them. A module that
Python refuses (an unbound ``nonlocal`` statement, a nonlocal parameter, a nonlocal at module level) or whose scopes the symbol table cannot give is a
finding: the check fails closed. Each module is parsed from its bytes, as an import compiles it, on every path of the check; a module whose bytes do not
decode with the encoding they declare is a finding too. A function
reads the files when its body does or when it uses another function that does, in any module of the repository (``reader_functions``, resolved to a
fixed point), so a helper two modules away counts. The one module that reads them for a manifest is ``scripts/lakehouse/manifest_source.py`` (off these
paths), and the launcher calls it from one function at submit. The other uses are the reviewed declarations of the jobs that have no run manifest
(``ALLOWED``, each by module, function and name). A scope that names a function that is not in its module is a finding too, so a rename cannot drop a scope
silently.

    .venv/bin/python -m scripts.quality.repo_checks manifest-reads
"""

from __future__ import annotations

import ast
import codecs
import functools
import io
import symtable
import tokenize
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from pathlib import Path
from typing import NamedTuple

ROOT = Path(__file__).resolve().parents[2]
Source = str | bytes
# CPython's symtable takes bytes and applies their coding declaration, as compiling does; its type stub says str only.
SYMBOL_TABLE: Callable[..., symtable.SymbolTable] = symtable.symtable
SCOPES: dict[str, tuple[str, ...] | None] = {
    "orchestration/run_manifest.py": None,
    "orchestration/archive_reader.py": None,
    "orchestration/ecs_lineage.py": None,
    "orchestration/airflow_steps.py": None,
    "orchestration/job_lineage.py": None,
    "scripts/lakehouse/pins.py": None,
    "scripts/lakehouse/layer_acceptance.py": ("contract_from_source", "bronze_tables", "staged_contract"),
    # The silver phases of the layer driver (pin, build, verify) are its entry points on a pinned silver path; their helpers are in the scope too.
    "scripts/lakehouse/layer_run.py": ("staged_manifest", "staged_declared", "check_pin_tables", "pin", "build", "verify"),
    "scripts/lakehouse/pipeline_build.py": ("dbt_variables",),
    "scripts/lakehouse/provenance.py": ("recorded",),  # the provenance values of a dbt admission, bound to the manifest the launcher passes
    "scripts/lakehouse/silver_publish.py": ("frozen_plan",),  # the local silver producer's plan is the manifest's frozen settings
    # The metadata job's acceptance of the silver dictionaries judges a record by the declaration its caller read from the run's staged manifest; ``run`` and
    # ``declaration`` stay outside and read the bronze and gold declarations from files.
    "scripts/infrastructure/openmetadata_dictionary_edges.py": ("publish_problem", "evidence_problem", "layer_problem"),
    "orchestration/launcher.py": (
        "new_attempt",
        "freeze_manifest",
        "run_manifest_of",
        "record_pins",
        "pins_unchanged",
        "accept_source_pin",
        "accept_source_input",
        "m_pipeline_accept_pin",
        "m_pipeline_accept_gold_pin",
        "frozen_manifest",
        "provenance_vars",  # dbt admission: the run's revision, pins and snapshot are judged by its manifest
    ),
}
# The reads of the declarations that these scopes may make, by module and function ('' is module level) and by the name used: the launcher makes the run's
# manifest from its checkout once, at submit; the Airflow steps and the lineage replay declare the jobs that have no run manifest (bronze, gold, features and
# the model sets: orchestration/local_declarations.py), and refuse a silver job there.
ALLOWED: dict[tuple[str, str], frozenset[str]] = {
    ("orchestration/launcher.py", "freeze_manifest"): frozenset({"from_checkout"}),
    ("orchestration/airflow_steps.py", ""): frozenset({"declared_lineage"}),
    ("orchestration/airflow_steps.py", "send_job_table_events"): frozenset({"declared_lineage"}),
    ("orchestration/airflow_steps.py", "facets"): frozenset({"declared_lineage"}),
    ("orchestration/ecs_lineage.py", "declared_lineage"): frozenset({"local_declarations", "declared_lineage"}),
    ("orchestration/ecs_lineage.py", "replay"): frozenset({"declared_lineage"}),
    ("orchestration/job_lineage.py", "table_lines"): frozenset({"declared_lineage"}),
    # dbt admission reads the silver sources of the run's own snapshot copy (frozen at submit), never a checkout, and binds them to the manifest's bytes
    ("orchestration/launcher.py", "admitted_manifest"): frozenset({"SNAPSHOT_SOURCES"}),
}
# The modules whose purpose is to read the declarations: importing one in a scope, or naming it for a dynamic import, is a finding.
DECLARATION_MODULES = frozenset({"orchestration.local_declarations", "scripts.lakehouse.manifest_source"})
BANNED_TEXT = ("data_contracts/lakehouse", "bronze_tables.json", "_bronze__sources.yml", "scripts/lakehouse/pins.py")
BANNED_NAMES = frozenset(
    {
        "TABLE_MAP",
        "SOURCES",
        "SOURCES_PATH",
        "BRONZE_MAP",
        "BRONZE_TABLES",
        "BRONZE_TABLES_FILE",
        "SILVER_SOURCES_FILE",
        "PINS_FILE",
        "PINS_CODE",
    }
)
BANNED_CALLS = frozenset({"mapped_tables", "checkout_tables", "from_checkout", "from_tar", "from_texts"})
# The functions that import a module by name, as (module, function).
IMPORTERS = frozenset({("importlib", "import_module"), ("importlib", "__import__"), ("builtins", "__import__")})
# The names that hold a module or an import function without an import: the built-in ``__import__`` and, as the scopes use them, ``importlib`` and
# ``import_module``.
UNBOUND = {"importlib": "importlib", "builtins": "builtins"}
UNBOUND_FUNCTIONS = {"__import__": ("builtins", "__import__"), "import_module": ("importlib", "import_module")}


def module_of(path: str) -> str:
    """The dotted module name of a repository path."""
    return path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")


def package_of(path: str) -> str:
    """The package a relative import in the file at ``path`` is resolved against: its folder, dotted."""
    return path.rsplit("/", 1)[0].replace("/", ".") if "/" in path else ""


def relative_to(package: str, level: int, name: str) -> str | None:
    """The absolute module of ``name`` imported ``level`` levels up from ``package`` (level 1 is the package itself), or None above the top."""
    parts = package.split(".") if package else []
    if level - 1 > len(parts):
        return None
    joined = ".".join([*parts[: len(parts) - (level - 1)], *([name] if name else [])])
    return joined or None


def import_base(node: ast.ImportFrom, package: str) -> str | None:
    """The absolute module that a ``from ... import`` statement imports from, a relative one resolved against ``package``."""
    return relative_to(package, node.level, node.module or "") if node.level else node.module


def constant_text(node: ast.AST | None) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def argument(node: ast.Call, position: int, keyword: str) -> ast.AST | None:
    """The argument of a call given at ``position`` or by ``keyword``."""
    if len(node.args) > position:
        return node.args[position]
    return next((item.value for item in node.keywords if item.arg == keyword), None)


def module_value(node: ast.AST, names: Mapping[str, tuple[str, str]], modules: Mapping[str, str], package: str) -> str | None:
    """The module that the expression ``node`` gives: a name bound to a module, a dotted attribute of one at any depth, or a dynamic import ('' when its
    module name is not a constant); None for anything else."""
    if isinstance(node, ast.Name):
        return modules.get(node.id) or UNBOUND.get(node.id)
    if isinstance(node, ast.Attribute):
        base = module_value(node.value, names, modules, package)
        return f"{base}.{node.attr}" if base else None
    return dynamic_import(node, names, modules, package)


def function_value(node: ast.AST, names: Mapping[str, tuple[str, str]], modules: Mapping[str, str], package: str) -> tuple[str, str] | None:
    """The function that the expression ``node`` gives, as (module, function): a name bound to one or an attribute of a module."""
    if isinstance(node, ast.Name):
        return names.get(node.id) or (UNBOUND_FUNCTIONS.get(node.id) if node.id not in modules else None)
    if isinstance(node, ast.Attribute):
        base = module_value(node.value, names, modules, package)
        return (base, node.attr) if base else None
    return None


def dynamic_import(node: ast.AST, names: Mapping[str, tuple[str, str]], modules: Mapping[str, str], package: str) -> str | None:
    """The module that the dynamic import ``node`` gives (an import function of ``IMPORTERS`` under any name: ``import_module``, with a relative name
    resolved against its package argument, or ``__import__``, which gives the top package unless it has a from list); '' when its module name is not a
    constant; None when ``node`` is no such call."""
    if not isinstance(node, ast.Call):
        return None
    callee = function_value(node.func, names, modules, package)
    if callee not in IMPORTERS or callee is None:
        return None
    kind = callee[1]
    name = constant_text(argument(node, 0, "name"))
    if name is None:
        return ""
    if kind == "import_module":
        if not name.startswith("."):
            return name
        anchor = constant_text(argument(node, 1, "package"))
        level = len(name) - len(name.lstrip("."))
        return (relative_to(anchor, level, name.lstrip(".")) or "") if anchor else ""
    given = argument(node, 4, "level")
    depth = given.value if isinstance(given, ast.Constant) and isinstance(given.value, int) else 0
    resolved = relative_to(package, depth, name) if depth else name
    listed = argument(node, 3, "fromlist")
    whole = isinstance(listed, (ast.List, ast.Tuple, ast.Set)) and bool(listed.elts) or bool(getattr(listed, "value", None))
    return (resolved or "") if whole else (resolved or "").split(".")[0]


def banned_text(node: ast.AST) -> str | None:
    """The declaration file that a string constant under ``node`` names, or None."""
    for child in ast.walk(node):
        if isinstance(child, ast.Constant) and isinstance(child.value, str):
            hit = next((text for text in BANNED_TEXT if text in child.value), None)
            if hit:
                return hit
    return None


Bound = tuple[dict[str, tuple[str, str]], dict[str, str]]  # the names bound to a function (module, name) and the names bound to a module
Held = tuple[dict[str, set[tuple[str, str]]], dict[str, set[str]]]  # the functions and the modules that each name may hold
SCOPE_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)


class ScopeError(ValueError):
    """CPython's symbol table gives no scope for a name, or its scopes do not match the syntax tree of the module, so the check fails closed."""

    def __init__(self, why: str, line: int = 1, path: str = "") -> None:
        super().__init__(why)
        self.why, self.line, self.path = why, line, path

    def finding(self) -> str:
        return f"{self.path}:{self.line}: {self.why}, so the check cannot tell which binding a name reads"


def mangle(private: str | None, name: str, only: frozenset[str] | None = None) -> str:
    """The name CPython gives ``name`` in the body of the class ``private``: ``__name`` becomes ``_Class__name``, the class name without its leading
    underscores. A name that ends in two underscores, one that holds a dot and a class whose name is only underscores are not mangled. With ``only``, the
    names of the type parameters of a generic class, a name that is not one of them stays as written (the scope of a generic class mangles no other)."""
    if not private or not name.startswith("__") or name.endswith("__") or "." in name or (only is not None and name not in only):
        return name
    stripped = private.lstrip("_")
    return f"_{stripped}{name}" if stripped else name


def mangle_names(node: ast.AST, private: str | None = None, only: frozenset[str] | None = None) -> None:
    """Give every identifier under ``node`` the name CPython's compiler gives it (``mangle``), in place: the names and attributes that a class body and the
    functions in it use, and every name that a definition, a parameter, an import, an exception, a pattern, a type parameter or a ``global`` or ``nonlocal``
    statement binds. A keyword of a call and a keyword pattern are no names of the compiled code, so they stay. ``private`` is the class whose body ``node``
    is in: a class's decorators are in the scope around it, a function takes the class of its scope, and a name the symbol table lists is this one. A
    generic class evaluates its bases, keywords, bounds and defaults in a scope of its own, where Python mangles, with the name of the class, only the names
    of its type parameters (``only``, as written), in the lambdas and comprehensions below too: any other private name there stays as written."""
    generic = isinstance(node, ast.ClassDef) and bool(getattr(node, "type_params", None))
    written = frozenset(parameter.name for parameter in getattr(node, "type_params", ())) if generic else None
    for field, value in ast.iter_fields(node):
        if isinstance(node, ast.ClassDef) and generic and field == "type_params":
            for parameter in value:  # a type parameter of a class is named in the class, its bound and default are in the scope of its type parameters
                parameter.name = mangle(node.name, parameter.name)
                for part in ast.iter_child_nodes(parameter):
                    mangle_names(part, node.name, written)
            continue
        inner, restricted = private, only
        if isinstance(node, ast.ClassDef):
            inner, restricted = (
                (node.name, None) if field == "body" else (node.name, written) if generic and field in ("bases", "keywords") else (private, only)
            )
        for child in value if isinstance(value, list) else [value]:
            if isinstance(child, ast.AST):
                mangle_names(child, inner, restricted)
    if isinstance(node, ast.Name):
        node.id = mangle(private, node.id, only)
    elif isinstance(node, ast.Attribute):
        node.attr = mangle(private, node.attr, only)
    elif isinstance(node, ast.arg):
        node.arg = mangle(private, node.arg, only)
    elif isinstance(node, ast.ExceptHandler) and node.name is not None:
        node.name = mangle(private, node.name)
    elif isinstance(node, (ast.Global, ast.Nonlocal)):
        node.names = [mangle(private, name) for name in node.names]
    elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name is not None:
        node.name = mangle(private, node.name)
    elif isinstance(node, ast.MatchMapping) and node.rest is not None:
        node.rest = mangle(private, node.rest)
    elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.TypeVar, ast.ParamSpec, ast.TypeVarTuple)):
        node.name = mangle(private, node.name)
    elif isinstance(node, ast.Import):
        for alias in node.names:
            mangle_import(node, alias, private)
    elif isinstance(node, ast.ImportFrom):
        node.module = mangle(private, node.module) if node.module is not None else None
        for alias in node.names:
            alias.name = mangle(private, alias.name)
            alias.asname = None if alias.asname is None else mangle(private, alias.asname)


def mangle_import(node: ast.Import, alias: ast.alias, private: str | None) -> None:
    """The names an ``import`` statement gives CPython in a class: a module name without a dot is mangled (the module it imports and the name it binds), one
    with a dot is not. A dotted module without an alias binds its first part, which names the module itself: a private one cannot be given that name."""
    alias.name = mangle(private, alias.name)
    if alias.asname is not None:
        alias.asname = mangle(private, alias.asname)
    elif "." in alias.name and mangle(private, alias.name.split(".")[0]) != alias.name.split(".")[0]:
        raise ScopeError(f"the import of {alias.name} binds the private name {alias.name.split('.')[0]}, which it cannot give the module it names", node.lineno)


class Expected(NamedTuple):
    """A symbol table that the syntax tree gives rise to, with the tables below it: ``kind`` is ``function``, ``class``, ``type parameters``,
    ``type variable``, ``type alias`` or ``comprehension``; ``node`` is the scope it belongs to (None for a table that is no scope of the syntax tree)."""

    kind: str
    name: str
    line: int
    node: ast.AST | None
    inside: list[Expected]


COMPREHENSIONS: dict[type[ast.AST], str] = {ast.ListComp: "listcomp", ast.SetComp: "setcomp", ast.DictComp: "dictcomp", ast.GeneratorExp: "genexpr"}
TABLE_KINDS = {
    "function": "function",
    "class": "class",
    "type parameter": "type parameters",
    "type parameters": "type parameters",
    "typevar bound": "type variable",
    "type variable": "type variable",
    "type alias": "type alias",
}
# Where a table is made: in no class, in the body of a class, or in a scope that a class gives to its type parameters and aliases (an annotation scope).
OUTSIDE, CLASS_BODY, ANNOTATION = "outside a class", "a class body", "an annotation scope of a class"


def tables_in(parts: Iterable[ast.AST | None], future: bool, place: str = OUTSIDE) -> list[Expected]:
    """The tables that evaluating ``parts`` in order creates directly below the table they are in (``place``), in CPython's order of visit."""
    found: list[Expected] = []
    for part in parts:
        if part is not None:
            tables_of(part, future, found, place)
    return found


def type_variables(parameters: Iterable[ast.AST], future: bool, place: str) -> list[Expected]:
    """The tables of the bounds and the defaults of type parameters: one for each that has one, in the order of the parameters."""
    return [
        Expected("type variable", getattr(parameter, "name", ""), getattr(parameter, "lineno", 1), None, tables_in([part], future, place))
        for parameter in parameters
        for part in (getattr(parameter, "bound", None), getattr(parameter, "default_value", None))
        if part is not None
    ]


def tables_of(node: ast.AST, future: bool, found: list[Expected], place: str = OUTSIDE) -> None:
    """Append to ``found`` the tables that ``node`` creates directly below the table around it (``place``), in CPython's order: a definition evaluates its
    defaults, decorators and annotations (not under ``from __future__ import annotations``) in the scope around it, a class its decorators, bases and keywords,
    and a comprehension its first iterator; the tables of the rest of a comprehension are its own. The type parameters and the alias of a definition in a
    class are in an annotation scope that can see the class.

    A list, set or dictionary comprehension that Python inlines has no table (PEP 709): what it holds belongs to the table around it. Only a
    generator expression, and a comprehension in an annotation scope of a class, keep one."""
    line = getattr(node, "lineno", 1)
    inner = ANNOTATION if place in (CLASS_BODY, ANNOTATION) else OUTSIDE
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        arguments = node.args
        found += tables_in([*arguments.defaults, *arguments.kw_defaults, *node.decorator_list], future, place)
        parameters = [*arguments.posonlyargs, *arguments.args, arguments.vararg, arguments.kwarg, *arguments.kwonlyargs]
        annotations = [] if future else [*(item.annotation for item in parameters if item is not None), node.returns]
        scope = Expected("function", node.name, line, node, tables_in(node.body, future))
        if type_params := getattr(node, "type_params", []):
            found.append(
                Expected("type parameters", node.name, line, None, [*type_variables(type_params, future, inner), *tables_in(annotations, future, inner), scope])
            )
        else:
            found += [*tables_in(annotations, future, place), scope]
    elif isinstance(node, ast.Lambda):
        found += tables_in([*node.args.defaults, *node.args.kw_defaults], future, place)
        found.append(Expected("function", "lambda", line, node, tables_in([node.body], future)))
    elif isinstance(node, ast.ClassDef):
        found += tables_in(node.decorator_list, future, place)
        scope = Expected("class", node.name, line, node, tables_in(node.body, future, CLASS_BODY))
        if type_params := getattr(node, "type_params", []):
            header = tables_in([*node.bases, *(keyword.value for keyword in node.keywords)], future, inner)
            found.append(Expected("type parameters", node.name, line, None, [*type_variables(type_params, future, inner), *header, scope]))
        else:
            found += [*tables_in([*node.bases, *(keyword.value for keyword in node.keywords)], future, place), scope]
    elif isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
        first, *others = node.generators
        found += tables_in([first.iter], future, place)
        kept = isinstance(node, ast.GeneratorExp) or place == ANNOTATION
        inside: list[ast.AST | None] = [first.target, *first.ifs]
        for generator in others:
            inside += [generator.target, generator.iter, *generator.ifs]
        inside += [node.value, node.key] if isinstance(node, ast.DictComp) else [node.elt]
        if kept:
            found.append(Expected("comprehension", COMPREHENSIONS[type(node)], line, node, tables_in(inside, future)))
        else:
            found += tables_in(inside, future, place)
    elif isinstance(node, ast.TypeAlias):
        alias = Expected("type alias", node.name.id, line, None, tables_in([node.value], future, inner))
        variables = type_variables(node.type_params, future, inner)
        found.append(Expected("type parameters", node.name.id, line, None, [*variables, alias]) if node.type_params else alias)
    elif isinstance(node, ast.AnnAssign) and future:
        found += tables_in([node.target, node.value], future, place)
    else:
        found += tables_in(ast.iter_child_nodes(node), future, place)


def table_matches(item: Expected, table: symtable.SymbolTable) -> bool:
    """Whether the symbol table ``table`` is the one the syntax tree expects at this place: the same kind and name."""
    kind = str(table.get_type()).lower()
    if TABLE_KINDS.get(kind, kind) != ("function" if item.kind == "comprehension" else item.kind):
        return False
    return table.get_name() in {"lambda", "<lambda>"} if item.name == "lambda" else table.get_name() == item.name


def pair_tables(tree: ast.Module, top: symtable.SymbolTable) -> dict[int, symtable.SymbolTable]:
    """The symbol table of the module and of each scope of its syntax tree (a function, lambda or class), by the node's identity.

    A scope is paired with the table at its place in the structure of both trees, never by line: the tables below a table are the scopes the syntax tree
    gives rise to, in the order CPython's symbol table visits them (``tables_in``), and each must be the table of the same kind and name at that place. A
    comprehension that the compiler inlined has no table, and its tables are those of the table around it. Any table or scope without its counterpart, or of
    another kind or name, fails closed with a ``ScopeError``, as does a symbol table of a Python version whose order this does not replicate."""
    future = any(
        isinstance(node, ast.ImportFrom) and node.module == "__future__" and any(alias.name == "annotations" for alias in node.names) for node in tree.body
    )
    tables = {id(tree): top}

    def pair(expected: list[Expected], actual: list[symtable.SymbolTable]) -> None:
        queue, position = list(expected), 0
        while queue:
            item = queue.pop(0)
            if position >= len(actual) or not table_matches(item, actual[position]):
                raise ScopeError(
                    f"the symbol table has no scope for {item.name}" + (f", where it has {actual[position].get_name()}" if position < len(actual) else ""),
                    item.line,
                )
            table, position = actual[position], position + 1
            if item.node is not None:
                tables[id(item.node)] = table
            pair(item.inside, table.get_children())
        if position < len(actual):
            raise ScopeError(f"the syntax tree has no scope for {actual[position].get_name()}", actual[position].get_lineno())

    pair(tables_in(tree.body, future), top.get_children())
    return tables


class Scopes:
    """Python's scopes of one module and, for each scope, every set of bindings its names may hold (``Bound``; the first one binds each name to its last
    binding in the scope, the others each bind one name to another module or function that the scope also binds it to).

    Which scope a name belongs to is CPython's own answer, from the standard library's ``symtable`` on the text of the module (``tables``, ``pair_tables``):
    a name is local to the scope that binds it, global when the scope declares it so, and nonlocal when it is the cell of the nearest enclosing function
    that binds it (class bodies skipped). The names of the syntax tree are those CPython's symbol table lists (``mangle_names``). A binding of a global or a
    nonlocal name adds the value it gives, read in the scope that assigns it, to the module or the function that owns the name. A name whose scope the
    symbol table cannot give, or a module that Python refuses, is no scope the check can use: it fails closed."""

    def __init__(self, tree: ast.Module, package: str, tables: dict[int, symtable.SymbolTable]) -> None:
        self.owner: dict[int, ast.AST] = {}
        self.enclosing: dict[int, ast.AST] = {}
        members: dict[int, list[ast.AST]] = {id(tree): []}
        order: list[ast.AST] = [tree]

        def visit(node: ast.AST, scope: ast.AST) -> None:
            for field, value in ast.iter_fields(node):
                target = node if isinstance(node, SCOPE_NODES) and id(node) in tables and field == "body" else scope
                for child in value if isinstance(value, list) else [value]:
                    if not isinstance(child, ast.AST):
                        continue
                    self.owner[id(child)] = target
                    members[id(target)].append(child)
                    if isinstance(child, SCOPE_NODES) and id(child) in tables:  # a lambda in an annotation that is never evaluated has no scope
                        self.enclosing[id(child)] = target
                        members[id(child)] = []
                        order.append(child)
                    visit(child, target)

        visit(tree, tree)
        self.tree = tree
        self.order = order
        self.tables = tables
        symbols = {id(scope): list(self.tables[id(scope)].get_symbols()) for scope in order}
        self.keep = {id(scope): None if scope is tree else frozenset(item.get_name() for item in symbols[id(scope)] if item.is_local()) for scope in order}
        self.globals = {id(scope): frozenset(item.get_name() for item in symbols[id(scope)] if item.is_declared_global()) for scope in order}
        self.routing = [scope for scope in order[1:] if any(item.is_nonlocal() or item.is_declared_global() for item in symbols[id(scope)])]
        self.bindings: dict[int, list[Bound]] = {}
        routed: dict[int, Held] = {}
        for _ in range(2 * len(order) + 4):
            self.bindings = {}
            for scope in order:
                self.bindings[id(scope)] = scope_bindings(members[id(scope)], package, self.seeds(scope), self.keep[id(scope)], routed.get(id(scope), ({}, {})))
            found = self.route(members, package)
            if found == routed:
                return
            routed = found
        raise ScopeError("the bindings of a nonlocal or global name do not settle")

    def outer(self, scope: ast.AST) -> ast.AST:
        """The scope whose names ``scope`` sees: the function or module around it, never a class body."""
        found = self.enclosing[id(scope)]
        while isinstance(found, ast.ClassDef):
            found = self.enclosing[id(found)]
        return found

    def symbol(self, scope: ast.AST, name: str) -> symtable.Symbol:
        """The symbol of ``name`` in the table of ``scope``."""
        try:
            return self.tables[id(scope)].lookup(name)
        except KeyError:
            raise ScopeError(f"the symbol table of {self.tables[id(scope)].get_name()} has no name {name}", self.tables[id(scope)].get_lineno()) from None

    def home(self, scope: ast.AST, name: str) -> ast.AST:
        """The scope that owns the name ``name`` that ``scope`` binds: ``scope``, the module when ``scope`` declares it global, or the nearest enclosing
        function whose own name it is when ``scope`` declares it nonlocal (a function that passes it on declares it nonlocal or only uses it)."""
        symbol = self.symbol(scope, name)
        if scope is self.tree or symbol.is_local():
            return scope
        if symbol.is_declared_global():
            return self.tree
        found = self.outer(scope)
        while symbol.is_nonlocal() and found is not self.tree:
            above = self.symbol(found, name)
            if above.is_local():
                return found
            if not (above.is_free() or above.is_nonlocal()):
                break
            found = self.outer(found)
        raise ScopeError(f"the symbol table gives no scope that owns {name}", self.tables[id(scope)].get_lineno())

    def seeds(self, scope: ast.AST) -> list[Bound]:
        """The bindings that ``scope`` starts from: those of the scope around it, and the module's for each name that ``scope`` declares global."""
        if scope is self.tree:
            return [({}, {})]
        outer = self.bindings[id(self.outer(scope))]
        declared = self.globals[id(scope)]
        if not declared:
            return outer
        module = self.bindings[id(self.tree)]
        return [
            (
                {**{name: value for name, value in names.items() if name not in declared}, **{name: value for name, value in held.items() if name in declared}},
                {
                    **{name: value for name, value in kept.items() if name not in declared},
                    **{name: value for name, value in global_.items() if name in declared},
                },
            )
            for names, kept in outer
            for held, global_ in module
        ]

    def route(self, members: dict[int, list[ast.AST]], package: str) -> dict[int, Held]:
        """For each scope, the functions and modules that other scopes bind to a name it owns through a global or nonlocal statement, each value read in the
        scope that assigns it."""
        found: dict[int, tuple[defaultdict[str, set[tuple[str, str]]], defaultdict[str, set[str]]]] = {}
        for scope in self.routing:
            for node in members[id(scope)]:
                if not bound_names(node):
                    continue
                for bound in self.bindings[id(scope)]:
                    functions, modules = bound_values([node], package, bound)
                    for name in {*functions, *modules}:
                        if (home := self.home(scope, name)) is not scope:
                            held = found.setdefault(id(home), (defaultdict(set), defaultdict(set)))
                            held[0][name] |= functions.get(name, set())
                            held[1][name] |= modules.get(name, set())
        return {
            key: ({name: values for name, values in functions.items() if values}, {name: values for name, values in modules.items() if values})
            for key, (functions, modules) in found.items()
        }

    def of(self, node: ast.AST) -> list[Bound]:
        """Every set of bindings that the names of ``node`` may hold, in the scope it is resolved in."""
        return self.bindings[id(self.owner.get(id(node), node))]


@functools.cache
def parsed(source: Source, package: str, path: str = "") -> tuple[ast.Module, Scopes]:
    """The syntax tree of a module's source (the file ``path`` of ``package``) and its scopes, made once per source: the alias, reader and scope passes read
    the same modules. Python refuses a module whose names it cannot scope (``SyntaxError``); a module whose scopes cannot be resolved raises ``ScopeError``."""
    tree = ast.parse(source)
    try:
        tables = pair_tables(tree, SYMBOL_TABLE(source, "<module>", "exec"))
        mangle_names(tree)
        return tree, Scopes(tree, package, tables)
    except ScopeError as error:
        error.path = path
        raise


def owned(bound: Bound, aliases: Mapping[str, Mapping[str, str]], made: dict[int, dict[str, str]]) -> dict[str, str]:
    """The names of ``bound`` imported from a module where they hold a declaration path, each with that path; kept in ``made`` by the bindings."""
    if id(bound) not in made:
        made[id(bound)] = {local: aliases[source][name] for local, (source, name) in bound[0].items() if name in aliases.get(source, {})}
    return made[id(bound)]


def bound_names(node: ast.AST) -> set[str]:
    """The names that the statement or expression ``node`` binds to a value: by an import or by a statement ``bindings`` reads."""
    if isinstance(node, ast.Import):
        return {alias.asname or alias.name.split(".")[0] for alias in node.names}
    if isinstance(node, ast.ImportFrom):
        return {alias.asname or alias.name for alias in node.names}
    return {name for name, _ in bindings(node)}


def scope_bindings(nodes: list[ast.AST], package: str, seeds: list[Bound], keep: frozenset[str] | None = None, routed: Held = ({}, {})) -> list[Bound]:
    """Every set of bindings of a scope whose binding statements are ``nodes``, over each set its enclosing scope may hold (``seeds``): the names that the
    scope binds over those it sees, and one more set for each other module or function that one of its names is also bound to, to a fixed point. Only the
    names of ``keep`` are the scope's own (all of them when it is None); ``routed`` holds what other scopes bind to its names through a global or nonlocal
    statement."""
    found: dict[tuple[tuple[tuple[str, tuple[str, str]], ...], tuple[tuple[str, str], ...]], Bound] = {}
    pending = [collect_imports(nodes, package, seed, keep, routed) for seed in seeds]
    while pending:
        bound = pending.pop(0)
        key = (tuple(sorted(bound[0].items())), tuple(sorted(bound[1].items())))
        if key in found:
            continue
        found[key] = bound
        functions, modules = bound_values(nodes, package, bound, keep, routed)
        pending += [({**bound[0], name: value}, bound[1]) for name, values in functions.items() if len(values) > 1 for value in sorted(values)]
        pending += [(bound[0], {**bound[1], name: value}) for name, values in modules.items() if len(values) > 1 for value in sorted(values)]
    return list(found.values())


def bound_values(nodes: Iterable[ast.AST], package: str, bound: Bound, keep: frozenset[str] | None = None, routed: Held = ({}, {})) -> Held:
    """Every function and every module that the binding statements ``nodes`` bind each name of ``keep`` (every name when it is None) to, their values
    resolved over ``bound``, and those that ``routed`` gives."""
    functions: dict[str, set[tuple[str, str]]] = defaultdict(set)
    modules: dict[str, set[str]] = defaultdict(set)
    for node in nodes:
        base = import_base(node, package) if isinstance(node, ast.ImportFrom) else None
        if isinstance(node, ast.ImportFrom) and base:
            for alias in node.names:
                functions[alias.asname or alias.name].add((base, alias.name))
                modules[alias.asname or alias.name].add(f"{base}.{alias.name}")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                modules[alias.asname or alias.name.split(".")[0]].add(alias.name if alias.asname else alias.name.split(".")[0])
        for name, value in bindings(node):
            if module := module_value(value, bound[0], bound[1], package):
                modules[name].add(module)
            if function := function_value(value, bound[0], bound[1], package):
                functions[name].add(function)
    for name in [name for name in (*functions, *modules) if keep is not None and name not in keep]:
        functions.pop(name, None)
        modules.pop(name, None)
    for name, held_functions in routed[0].items():
        functions[name] |= held_functions
    for name, held_modules in routed[1].items():
        modules[name] |= held_modules
    return functions, modules


def bindings(node: ast.AST) -> list[tuple[str, ast.AST]]:
    """Each name that the statement or expression ``node`` binds to a value, with that value: an assignment (each target), an annotated assignment with
    a value, an augmented assignment, an assignment expression, and a tuple or list target unpacked from a tuple or list of the same length."""
    if isinstance(node, ast.Assign):
        return [pair for target in node.targets for pair in unpacked(target, node.value)]
    if isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr)) and node.value is not None:
        return unpacked(node.target, node.value)
    return []


def unpacked(target: ast.AST, value: ast.AST) -> list[tuple[str, ast.AST]]:
    """The names that ``target`` binds from ``value``, pairing the items of a tuple or list target with those of a tuple or list value."""
    if isinstance(target, ast.Name):
        return [(target.id, value)]
    if isinstance(target, (ast.Tuple, ast.List)) and isinstance(value, (ast.Tuple, ast.List)) and len(target.elts) == len(value.elts):
        return [pair for item, given in zip(target.elts, value.elts, strict=True) for pair in unpacked(item, given)]
    return []


def collect_imports(
    nodes: Iterable[ast.AST],
    package: str,
    seed: tuple[Mapping[str, tuple[str, str]], Mapping[str, str]] = ({}, {}),
    keep: frozenset[str] | None = None,
    routed: Held = ({}, {}),
) -> tuple[dict[str, tuple[str, str]], dict[str, str]]:
    """The bindings of the statements ``nodes`` over the names ``seed`` already binds (the enclosing scope's): each name of ``keep`` (every name when it is
    None) imported from a module (local name to the module and its name there) and each module imported whole or kept in a name (local name to the module),
    from every import and every name that another binding statement gives a module, a function or a dynamic import, resolved in source order to a fixed
    point. A name that ``routed`` gives a value and no import binds takes the first of them."""
    names: dict[str, tuple[str, str]] = dict(seed[0])
    modules: dict[str, str] = dict(seed[1])
    statements = sorted(nodes, key=lambda node: (getattr(node, "lineno", 0), getattr(node, "col_offset", 0)))
    imported: set[str] = set()
    for node in statements:
        base = import_base(node, package) if isinstance(node, ast.ImportFrom) else None
        if isinstance(node, ast.ImportFrom) and base:
            for alias in node.names:
                if keep is None or (alias.asname or alias.name) in keep:
                    names[alias.asname or alias.name] = (base, alias.name)
                    modules[alias.asname or alias.name] = f"{base}.{alias.name}"  # ``from package import module`` imports a module
                    imported.add(alias.asname or alias.name)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if keep is None or (alias.asname or alias.name.split(".")[0]) in keep:
                    modules[alias.asname or alias.name.split(".")[0]] = alias.name if alias.asname else alias.name.split(".")[0]
                    imported.add(alias.asname or alias.name.split(".")[0])
    names |= {name: min(values) for name, values in routed[0].items() if name not in imported}
    modules |= {name: min(values) for name, values in routed[1].items() if name not in imported}
    pairs = [pair for node in statements for pair in bindings(node) if keep is None or pair[0] in keep]
    for _ in range(len(pairs) + 1):
        before = (dict(names), dict(modules))
        for name, value in pairs:
            found = module_value(value, names, modules, package)
            function = function_value(value, names, modules, package)
            if found:
                modules[name] = found
            if function:
                names[name] = function
        if (names, modules) == before:
            break
    return names, modules


def referenced_alias(node: ast.AST, own: Mapping[str, str], modules: Mapping[str, str], aliases: Mapping[str, Mapping[str, str]]) -> str | None:
    """The alias of a declaration path that ``node`` uses: a name of ``own`` or an attribute of an imported module that is an alias there."""
    if isinstance(node, ast.Name) and node.id in own:
        return node.id
    if isinstance(node, ast.Attribute) and node.attr in aliases.get(module_value(node.value, {}, modules, "") or "", {}):
        return node.attr
    return None


def path_aliases(sources: Mapping[str, Source]) -> dict[str, dict[str, str]]:
    """For each module of ``sources`` (repository path to source), its module-level names that hold the path of a declaration file: an assignment whose value
    names one or uses another alias, and a name imported from a module where it is an alias. Resolved to a fixed point, so an alias of an alias counts."""
    trees: dict[str, ast.Module] = {}
    scopes: dict[str, Scopes] = {}
    for path, source in sources.items():
        try:
            trees[module_of(path)], scopes[module_of(path)] = parsed(source, package_of(path), path)
        except SyntaxError:
            continue
    aliases: dict[str, dict[str, str]] = {module: {} for module in trees}
    changed = True
    while changed:
        changed = False
        for module, tree in trees.items():
            own = aliases[module]
            for names, _ in scopes[module].of(tree):
                for local, (source, name) in names.items():
                    if local not in own and name in aliases.get(source, {}):
                        own[local] = aliases[source][name]
                        changed = True
            names, modules = scopes[module].of(tree)[0]
            for node in (node for node in ast.walk(tree) if scopes[module].owner.get(id(node)) is tree):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign) and node.value else []
                value = getattr(node, "value", None)
                if not targets or value is None:
                    continue
                hit = banned_text(value) or next((found for child in ast.walk(value) if (found := referenced_alias(child, own, modules, aliases))), None)
                for target in targets:
                    if hit and isinstance(target, ast.Name) and target.id not in own:
                        own[target.id] = hit
                        changed = True
    return aliases


class UnreadableSource(ValueError):
    """Python itself cannot read the file as source: its byte order mark, coding declaration and bytes disagree, or the declared encoding is unknown."""


def declared_encoding(data: bytes) -> str:
    """The encoding CPython gives the source ``data`` (PEP 263): a byte order mark or a coding declaration in one of the first two lines, else UTF-8."""
    body = data.removeprefix(codecs.BOM_UTF8)
    # CPython ends a line at a lone CR too and reads the declaration without decoding the rest of its line; ``tokenize`` does neither.
    head = b"\n".join(line.decode("ascii", "replace").encode("ascii", "replace") for line in body.splitlines()[:2])
    return tokenize.detect_encoding(io.BytesIO(data[: len(data) - len(body)] + head).readline)[0]


def source_bytes(path: Path) -> bytes:
    """The bytes of the Python module at ``path``, for CPython to parse as an import does. Refused when they do not decode with the encoding they declare.
    The error names no value of the file."""
    data = path.read_bytes()
    try:
        data.decode(declared_encoding(data))
    except (SyntaxError, LookupError, ValueError) as error:
        raise UnreadableSource("cannot be read as Python source") from error
    return data


def read_modules(root: Path = ROOT) -> tuple[dict[str, bytes], list[str]]:
    """The Python modules under ``orchestration/`` and ``scripts/`` of ``root`` by repository path, and the paths of those Python cannot read as source."""
    found: dict[str, bytes] = {}
    refused: list[str] = []
    for folder in ("orchestration", "scripts"):
        for path in sorted((root / folder).rglob("*.py")):
            try:
                found[path.relative_to(root).as_posix()] = source_bytes(path)
            except UnreadableSource:
                refused.append(path.relative_to(root).as_posix())
            except OSError:
                continue
    return found, refused


def repository_sources(root: Path = ROOT) -> dict[str, bytes]:
    """The Python modules under ``orchestration/`` and ``scripts/`` of ``root`` that Python reads as source, by repository path."""
    return read_modules(root)[0]


ALIASES: dict[str, dict[str, str]] = {}


def repository_aliases() -> dict[str, dict[str, str]]:
    """The path aliases of this repository's modules, computed once."""
    if not ALIASES:
        ALIASES.update(path_aliases(repository_sources()))
    return ALIASES


def functions_of(tree: ast.Module) -> Iterator[ast.FunctionDef | ast.AsyncFunctionDef]:
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield node


def direct_read(
    node: ast.AST, own: Mapping[str, str], modules: Mapping[str, str], aliases: Mapping[str, Mapping[str, str]], docstrings: set[int]
) -> str | None:
    """The declaration file, path alias, path constant or checkout reader that ``node`` itself names, or None; a docstring is not a read."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
        return next((text for text in BANNED_TEXT if text in node.value), None)
    alias = referenced_alias(node, own, modules, aliases)
    if alias is not None:
        return alias
    if isinstance(node, ast.Name) and node.id in BANNED_NAMES:
        return node.id
    if isinstance(node, ast.Attribute) and node.attr in BANNED_NAMES:
        return node.attr
    if isinstance(node, ast.Call):
        callee = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
        return callee if callee in BANNED_CALLS else None
    return None


Facts = dict[tuple[str, str], list[tuple[tuple[str, str], str | None, frozenset[tuple[str, str]]]]]  # function -> (site, read, used functions)


def reader_facts(sources: Mapping[str, Source], aliases: Mapping[str, Mapping[str, str]]) -> Facts:
    """For each function of ``sources`` (repository path to source), as (module, function), what each node of its body reads or uses: the node's site (path
    and innermost function, which ``ALLOWED`` keys reviewed uses by), the declaration it names directly (or None) and the functions it uses, under every
    binding its names may hold. Nodes that do neither are left out."""
    facts: Facts = {}
    made: dict[int, dict[str, str]] = {}
    for path, source in sources.items():
        module, package = module_of(path), package_of(path)
        try:
            tree, scopes = parsed(source, package, path)
        except SyntaxError:
            continue
        defined = {function.name for function in functions_of(tree)}
        within = enclosing(tree)
        docstrings = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
        for function in functions_of(tree):
            found = facts.setdefault((module, function.name), [])
            for node in ast.walk(function):
                for bound in scopes.of(node):
                    hit = direct_read(node, owned(bound, aliases, made), bound[1], aliases, docstrings)
                    used = frozenset(used_by(node, module, defined, bound[0], bound[1], package))
                    if hit is not None or used:
                        found.append(((path, within.get(id(node), "")), hit, used))
    return facts


def readers_of(facts: Facts, allowed: Mapping[tuple[str, str], frozenset[str]] = ALLOWED) -> set[tuple[str, str]]:
    """The functions of ``facts`` that read a declaration file: a node of the body does, or uses a function that does, to a fixed point. A reviewed use
    (``allowed``, by path, innermost function and name) makes no reader."""
    found: set[tuple[str, str]] = set()
    uses: dict[tuple[str, str], set[tuple[str, str]]] = {}
    for key, items in facts.items():
        for site, hit, used in items:
            permitted = allowed.get(site, frozenset())
            if hit is not None and hit not in permitted:
                found.add(key)
            uses.setdefault(key, set()).update(item for item in used if item[1] not in permitted)
    changed = True
    while changed:
        changed = False
        for key, used_functions in uses.items():
            if key not in found and used_functions & found:
                found.add(key)
                changed = True
    return found


def reader_functions(
    sources: Mapping[str, Source], aliases: Mapping[str, Mapping[str, str]], allowed: Mapping[tuple[str, str], frozenset[str]] = ALLOWED
) -> set[tuple[str, str]]:
    """Every function of ``sources`` (repository path to source) that reads a declaration file, as (module, function): its body does, or it uses a function
    that does, in its own module or another, to a fixed point. A reviewed use (``allowed``, by path, innermost function and name) makes no reader."""
    return readers_of(reader_facts(sources, aliases), allowed)


READERS: set[tuple[str, str]] = set()


def guarded_readers(
    sources: Mapping[str, Source], aliases: Mapping[str, Mapping[str, str]], allowed: Mapping[tuple[str, str], frozenset[str]] = ALLOWED
) -> set[tuple[str, str]]:
    """The functions whose use a scope may not make outside a reviewed site: the readers when the reviewed uses are left out (so a reviewed chain does not
    make its callers readers), and every reader that a reviewed use names, wherever it is used again."""
    reviewed = frozenset().union(*allowed.values())
    facts = reader_facts(sources, aliases)
    return readers_of(facts, allowed) | {item for item in readers_of(facts, {}) if item[1] in reviewed}


def repository_readers() -> set[tuple[str, str]]:
    """The guarded readers of this repository's modules, computed once."""
    if not READERS:
        READERS.update(guarded_readers(repository_sources(), repository_aliases()))
    return READERS


def enclosing(tree: ast.AST) -> dict[int, str]:
    """For each node under ``tree``, the name of the innermost function that holds it ('' at module level)."""
    names: dict[int, str] = {}

    def visit(node: ast.AST, current: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else current
            names[id(child)] = inner
            visit(child, inner)

    visit(tree, "")
    return names


def used_by(
    node: ast.AST, module: str, defined: set[str], names: Mapping[str, tuple[str, str]], modules: Mapping[str, str], package: str = ""
) -> list[tuple[str, str]]:
    """The functions that ``node`` itself names, as (module, function), without the nodes below it. A relative import resolves against
    ``package``, and an attribute of a dynamic import or a ``getattr`` of one is an attribute of the module it gives."""
    if isinstance(node, ast.Name):
        return [names[node.id]] if node.id in names else [(module, node.id)] if node.id in defined else []
    if isinstance(node, ast.Attribute):
        base = node.value
        if isinstance(base, ast.Name) and base.id in ("self", "cls"):
            return [(module, node.attr)]
        found = module_value(base, names, modules, package)
        return [(found, node.attr)] if found else []
    if isinstance(node, ast.ImportFrom) and (source := import_base(node, package)):
        return [(source, alias.name) for alias in node.names]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) >= 2:
        target, name = node.args[0], node.args[1]
        module_name = module_value(target, names, modules, package)
        if module_name and isinstance(name, ast.Constant) and isinstance(name.value, str):
            return [(module_name, name.value)]
    return []


def helper_use(
    node: ast.AST,
    module: str,
    defined: set[str],
    names: Mapping[str, tuple[str, str]],
    modules: Mapping[str, str],
    readers: set[tuple[str, str]],
    package: str = "",
) -> str | None:
    """The name of the reader function or declaration module that ``node`` itself uses, or None."""
    imported: list[str] = []
    if isinstance(node, ast.ImportFrom) and (base := import_base(node, package)):
        imported = [base, *(f"{base}.{alias.name}" for alias in node.names)]
    elif isinstance(node, ast.Import):
        imported = [alias.name for alias in node.names]
    elif isinstance(node, ast.Constant) and isinstance(node.value, str):
        imported = [node.value]
    elif found := dynamic_import(node, names, modules, package):
        imported = [found]
    hit = next((name for name in imported if name in DECLARATION_MODULES), None)
    if hit:
        return hit.rsplit(".", 1)[-1]
    used = used_by(node, module, defined, names, modules, package)
    return next((function for found_module, function in used if (found_module, function) in readers), None)


def scoped(tree: ast.Module, names: tuple[str, ...] | None) -> list[tuple[str, ast.AST]]:
    """The nodes a scope covers, each with its function name ('' for a whole module): the module, or each function (method or nested) named in ``names`` and
    every function of the same module that one of them calls or passes on (by name, or as a method of ``self`` or ``cls``), to a fixed point, so a helper
    of a scoped function is in the scope too."""
    if names is None:
        return [("", tree)]
    functions: dict[str, list[ast.AST]] = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            functions.setdefault(node.name, []).append(node)
    wanted, queue = set(names), list(names)
    while queue:
        for function in functions.get(queue.pop(), []):
            for node in ast.walk(function):
                used = (
                    node.id
                    if isinstance(node, ast.Name)
                    else node.attr
                    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id in ("self", "cls")
                    else None
                )
                if used in functions and used not in wanted:
                    wanted.add(used)
                    queue.append(used)
    return [(name, node) for name in sorted(wanted) for node in functions.get(name, [])]


def problems(
    path: str,
    source: Source,
    names: tuple[str, ...] | None,
    allowed: Mapping[tuple[str, str], frozenset[str]] = ALLOWED,
    aliases: Mapping[str, Mapping[str, str]] | None = None,
    readers: set[tuple[str, str]] | None = None,
) -> list[str]:
    """Each place in ``source`` (the source of ``path``) where a scope of ``names`` reads a declaration file or names its path, as ``path:line: why``. A name
    imported from another module where it holds a declaration path (``aliases``, by default those of this repository) counts as that path, and a use of a
    function that reads the files (``readers``, by default those of this repository) or of a declaration module counts as a read, in any form."""
    module, package = module_of(path), package_of(path)
    try:
        tree, scopes = parsed(source, package, path)
    except SyntaxError as error:
        return [f"{path}:{error.lineno or 1}: Python refuses the names of this module ({error.msg}), so the check cannot tell which binding a name reads"]
    except ScopeError as error:
        return [error.finding()]
    aliases = repository_aliases() if aliases is None else aliases
    readers = repository_readers() if readers is None else readers
    defined_functions = {node.name for node in functions_of(tree)}
    within = enclosing(tree)
    made: dict[int, dict[str, str]] = {}
    found: list[str] = []
    covered = scoped(tree, names)
    if names is not None:
        defined = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
        found += [f"{path}:1: the scope names {name}, which the module does not define" for name in names if name not in defined]
    docstrings = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    for function, scope in covered:
        for node in ast.walk(scope):
            permitted = allowed.get((path, function if names is not None else within.get(id(node), "")), frozenset())
            line = f"{path}:{getattr(node, 'lineno', 1)}"
            variants = scopes.of(node)
            direct = list(
                dict.fromkeys(
                    problem
                    for bound in variants
                    for problem in node_problems(node, bound, owned(bound, aliases, made), permitted, aliases, docstrings, package)
                )
            )
            found += [f"{line}: {problem}" for problem in direct]
            if direct or id(node) in docstrings:
                continue
            uses = (helper_use(node, module, defined_functions, every_name, every_module, readers, package) for every_name, every_module in variants)
            found += [
                f"{line}: uses {use}, which reads a declaration file (directly or through the functions it uses)"
                for use in dict.fromkeys(uses)
                if use is not None and use not in permitted
            ]
    return found


def node_problems(
    node: ast.AST,
    bound: Bound,
    every_own: Mapping[str, str],
    permitted: frozenset[str],
    aliases: Mapping[str, Mapping[str, str]],
    docstrings: set[int],
    package: str = "",
) -> list[str]:
    """Why the node ``node`` itself reads a declaration file or names its path, with its names bound as ``bound`` gives them (``every_own`` the names of
    it that hold a declaration path); empty when it does not."""
    every_name, every_module = bound
    alias = referenced_alias(node, every_own, every_module, aliases)
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
        hit = next((text for text in BANNED_TEXT if text in node.value), None)
        return [f"names the declaration file {hit}"] if hit else []
    if alias is not None and alias not in permitted:
        return [f"uses {alias}, an alias of the declaration file {every_own.get(alias) or 'of another module'}"]
    if isinstance(node, ast.Name) and node.id in BANNED_NAMES:
        return [f"uses {node.id}, the path of a declaration file"]
    if isinstance(node, ast.Attribute) and node.attr in BANNED_NAMES:
        return [f"uses {node.attr}, the path of a declaration file"]
    if isinstance(node, ast.ImportFrom) and any(alias.name in BANNED_NAMES or (alias.asname or alias.name) in every_own for alias in node.names):
        return ["imports the path of a declaration file"]
    if isinstance(node, ast.Call):
        callee = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
        if callee in BANNED_CALLS and callee not in permitted:
            return [f"calls {callee}, which reads the declaration files of a checkout"]
        if dynamic_import(node, every_name, every_module, package) == "":
            return ["imports a module whose name is not a constant, so the check cannot tell whether it reads a declaration file"]
    return []


def unreadable(path: str) -> str:
    return f"{path}:1: the module cannot be read as Python source, so the check cannot tell whether it reads a declaration file"


def findings(root: Path = ROOT, scopes: Mapping[str, tuple[str, ...] | None] = SCOPES) -> list[str]:
    """Every problem of every scope in the files under ``root``, and each module under the searched folders that Python cannot read as source."""
    found: list[str] = []
    for path, names in sorted(scopes.items()):
        try:
            source = source_bytes(root / path)
        except OSError:
            found.append(f"{path}:1: the module of a manifest-only scope cannot be read")
            continue
        except UnreadableSource:
            found.append(unreadable(path))
            continue
        try:
            found += problems(path, source, names)
        except ScopeError as error:
            found.append(error.finding())
    found += [unreadable(path) for path in read_modules(root)[1]]
    return list(dict.fromkeys(found))
