"""A guard against Docker calls outside the launcher: it refuses every process start it cannot prove is free of Docker.

Run from the repository root:

    .venv/bin/python -m scripts.quality.docker_calls                 # every Python and shell file Git tracks or would track
    .venv/bin/python -m scripts.quality.docker_calls path/a.py b.sh  # named files (the pre-commit form)
    .venv/bin/python -m scripts.quality.docker_calls rebind          # refresh the reviewed entries' hashes and line pointers

Only ``orchestration/launcher.py`` changes container, network or volume state, so it is the only file that may start ``docker``, open
the Docker socket or run ``docker compose``. This is a guard for a developer who adds a start without noticing, not a proof and not a defense against
code that hides a start. It follows no value through the program. A process start is proved only when it is written in one of the few forms below, and every
other start is a finding that needs one reviewed entry.

A process start is a call of a ``subprocess`` function, ``os.system``, ``os.popen``, the ``os.exec*``, ``os.spawn*`` and ``os.posix_spawn*`` families,
``pty.spawn``, ``asyncio`` subprocess creation, an event loop's ``subprocess_exec`` and ``subprocess_shell``, ``scripts.process.run_command``,
``scripts.process.start`` or a wrapper. The forms:

- **The start.** Its function is a name, with attributes, that only import statements bind in the file, or a top-level function of the file whose name
  nothing else binds. Any other mention of a process-starting function or module, a wrapper or an import function (assigned, chosen by a condition, given to
  another function, read with ``getattr`` and kept) is a finding where it is written. Nothing else in the call may replace the program: no ``executable``, no
  mapping (``**options``) and no second position of a ``subprocess`` function.
- **The program.** A literal word other than ``docker`` or ``docker-compose``, ``sys.executable``, an imported module's ``__file__``, a path whose last part
  is a proved program (not empty, ``.`` or ``..``), a call in ``PASSTHROUGH`` or ``PASSTHROUGH_METHODS`` of a proved program, a known element of a proved list,
  or a name that only plain assignments of these bind. No name counts in a file with a star import, which may bind it again.
- **The words.** What a word of a command is (a program, an option, a setting, a script, a module or code) is read from its whole text, as the program gets
  it: a literal, a name that one plain assignment binds, or proved parts put together by ``+``, an f-string, ``/`` of a path or ``os.path.join``. Bytes,
  numbers and everything else give no text. A word without a whole text is a finding where its role matters. Only a program or a script may be a path whose
  folder is not known.
- **The arguments.** A list literal in the call, or a name that only plain assignments of a list literal bind, in the function that binds it or else in the
  module, and whose every use there and in the functions inside is one of five: ``append``, ``extend`` and ``+=``, ``*name``, reading ``name[i]`` or
  ``name[a:b]``, a truth test and an argument of a process start that keeps no reference to it. The ``subprocess`` functions keep the list (``.args``), so
  for them only a literal or a slice, which is a new list, is proved. Any other use could change the list or give out a second reference to it.
- **The wrapper.** A top-level function without a decorator that gives its own parameter to a start as ``param``, ``param[0]`` with exactly ``param[1:]`` or
  ``*param``. Nothing else binds the parameter, every start needs it in the same role, and a list parameter has only the uses above that do not add to it. A
  function with ``*args`` is one only when its single use of them is to give them on to a wrapper. The wrapper is no finding, and each call of it in any
  checked file is a start that is judged by the arguments the call surely gives. A row of more than ``WRAPPER_ROUNDS`` wrappers is a finding.

The arguments matter when the program runs other code. A word that no form below names is not skipped: the start is a finding.

- A shell: literal commands that never name docker, or a script path.
- Python, such as ``sys.executable``: ``--version`` or options without a value, ``-W`` and ``-X`` with theirs, and then ``-c`` code, also attached or in a
  cluster such as ``-Sc``, that is literal, never names docker and uses no process API, ``-m`` with a literal module, or a script path.
- Another interpreter: ``--version``, or a script path or literal safe code as its first argument.
- ``env``: ``-u NAME`` options, then ``NAME=value`` settings, then the program it runs, which is checked in turn. The text of each of these words must be
  known whole, because a path with an unknown folder can be a setting.
- Every other trampoline of ``TRAMPOLINES``, such as ``sudo`` or ``timeout``, has no proved form, because no start in the repository needs one.

Findings too: ``exec``, ``eval``, ``compile`` and ``__import__`` with a computed name, also through ``builtins``; a module imported at run time by a computed
name (a literal name is read like an import statement); any import of ``ctypes``; a class that defines ``/``, because the check reads every ``/`` as a path
join; any use of the launcher's Engine API classes (``DockerApi``, ``UnixConnection``, ``EventStream``) or of a ``docker.sock`` path. In shell files a
non-comment line that runs ``docker`` or ``docker-compose`` (directly, through ``exec``, ``env``, ``command``, ``sudo``, a path, a quoted ``bash -c`` string
or a variable that holds the program) or runs ``eval`` is a finding.

Process starts the check cannot prove and the coordinating agent has read are listed in ``REVIEWED``; each entry binds its whole file, every repository
module that file reaches through its imports, its finding class and its exact number of findings. Three files are exempt, each for a stated reason
(``EXEMPT``), from every rule but the one on ctypes: no file may import it.

Known limits, each with the reason why no rule covers it:

- A name has one identity per file. An imported start or a wrapper whose name the file also binds otherwise, even in another function, is not proved, and
  neither is a loop variable, an unpacked name, a table row, the result of a lookup function or a name bound to another name. They are findings, not gaps.
- A function that a process, a pool or an executor runs elsewhere (``Process``, ``Pool.map``, ``submit``) is judged where it is defined, not where it is
  given. A process-starting function given to one is a finding like every other mention.
- A docker word that reaches a start only through a form that is not proved is reported as a start the check cannot prove, which can be reviewed.
- A ``PATH`` the repository changes and a program symlink it creates. The test suites do both many times to put stand-in programs first, and what a
  folder or a link holds at run time is not in the source, so a rule would report only honest places.
- A script or a module the repository writes at run time and then runs, code given on standard input, and a module loaded from a file path (``runpy``,
  ``importlib.util``) or read from ``sys.modules``. The code is data where it is started.
- A program that is no shell, interpreter or trampoline of the lists below and that runs another one it is given (``find -exec``), and a Python module that runs
  code it is given (``-m timeit``). Only the name is read.
- A script of Python or a shell in a folder that is not known. A folder whose name is an option would hide the option, but most such folders are temporary
  ones, and no honest folder has such a name.
- Shell commands assembled from variables in a shell file. Their value needs a shell to evaluate it.
- A process-starting function imported through another repository module (``from helper import run``), and a module such as ``os`` that is given to a
  function. Following them needs an analysis across modules.
- A list of one module that another module changes. The uses of a list are read in its own file and in the wrappers it is given to.
- A name read through ``globals()``, ``locals()`` or ``vars()``. The source does not say which one.
- Given only file names, the check judges only the entries of those files. It does not see that a changed helper belongs to a reviewed caller that is not
  named. The full run does.
- A module attribute replaced at run time (``shutil.which = other``), and an object of a library whose ``/`` gives a text. Neither has a type in the source.

The check covers the repository's own code, which is the trust boundary. Failure mode 918 is in plans/wp/l1a_failure_modes.md.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.util
import itertools
import json
import posixpath
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

from scripts.process import run_command
from scripts.quality.source_reads import UnreadableSource, source_lines, source_text, source_tree

LAUNCHER = "orchestration/launcher.py"
EXEMPT = {
    LAUNCHER: "the launcher is the one place that calls Docker",
    "scripts/process.py": "it defines run_command and start, which this check treats as process starts at every call",
    "services/hai/deadline_run.py": "the in-container deadline entrypoint runs the job's own command inside a container that has no Docker socket",
}
# Process starts the check cannot prove, read by hand and found not to run Docker, each pinned to the SHA-256 of its stripped source line: an
# edit of that line brings the finding back, and an entry that no longer matches a finding is a finding itself. A direct Docker call, an Engine
# API use or a socket path can never be listed.
REVIEWED = "config/quality/docker_calls_reviewed.json"
REVIEWABLE = ("whose program the check cannot prove", "is used as a value", "imported by a computed name", "defines division")
# A reviewed entry binds the whole file, the repository modules it reaches through imports and the exact number of findings on its line, so an edit
# anywhere in that code (the line that builds a command included) brings the findings back.
PROGRAM_PATH = re.compile(r"^(?:.*/)?docker(?:-compose)?$")
COMMAND_LINE = re.compile(r"^(?:\S*/)?docker(-compose)?(\s|$)")
SHELL_PREFIX = r"(?:^|[\s;&|(`\"'])(?:(?:exec|command|sudo|nohup|time)\s+|env\s+(?:\S+=\S*\s+)*)*"
SHELL_COMMAND = re.compile(SHELL_PREFIX + r"[\"']?(?:\S*/)?docker(?:-compose)?[\"']?(?:\s|$|[;&|)`\"'])")
# A shell command string is Docker-free only when the word docker (or docker-compose) does not occur in it at all.
DOCKER_WORD = re.compile(r"(?<![\w.-])docker(?:-compose)?(?![\w.-])")
SHELL_NAMES = ("sh", "bash", "zsh", "dash", "ksh", "fish", "csh", "tcsh")
ENGINE_API = {"DockerApi", "UnixConnection", "EventStream"}
SOCKET = re.compile(r"docker\.sock")
FIX = (
    "call the process start by its own name with the program and the arguments written as literals, ask the launcher through its client "
    f"({LAUNCHER}) for a container, or add a reviewed entry with its reason to {REVIEWED}. Ask the project owner when the rule seems wrong"
)

# The process-starting functions: (module, name) -> how the call names its program.
# Roles: "program" (a path or name), "argv" (a list whose first element is the program, or a string program), "shell" (a shell command
# string), "exec" (a path, then the arguments) and "spawn" (a mode, a path, then the arguments).
EXEC_NAMES = {f"exec{suffix}" for suffix in ("l", "le", "lp", "lpe", "v", "ve", "vp", "vpe")}
SPAWN_NAMES = {f"spawn{suffix}" for suffix in ("l", "le", "lp", "lpe", "v", "ve", "vp", "vpe")}
PROCESS: dict[tuple[str, str], str] = {
    **{("subprocess", name): "argv" for name in ("run", "call", "check_call", "check_output", "Popen")},
    ("subprocess", "getoutput"): "shell",
    ("subprocess", "getstatusoutput"): "shell",
    ("os", "system"): "shell",
    ("os", "popen"): "shell",
    ("os", "startfile"): "program",
    ("os", "posix_spawn"): "exec",
    ("os", "posix_spawnp"): "exec",
    **{("os", name): "exec" for name in EXEC_NAMES},
    **{("os", name): "spawn" for name in SPAWN_NAMES},
    ("pty", "spawn"): "argv",
    ("asyncio", "create_subprocess_exec"): "exec",
    ("asyncio", "create_subprocess_shell"): "shell",
    ("asyncio.subprocess", "create_subprocess_exec"): "exec",
    ("asyncio.subprocess", "create_subprocess_shell"): "shell",
    ("scripts.process", "run_command"): "exec",
    ("scripts.process", "start"): "argv",
    ("asyncio.loop", "subprocess_exec"): "loop_exec",
    ("asyncio.loop", "subprocess_shell"): "loop_shell",
}
LOOP_STARTS = {name for module, name in PROCESS if module == "asyncio.loop"}
PROCESS_MODULES = {"subprocess", "pty", "asyncio.subprocess", "scripts.process"}
# Calls that keep naming the program they are given, matched by their qualified definition only (a local function named ``which`` or
# ``Path`` is not one of them).
PASSTHROUGH = {
    "builtins.str",
    "pathlib.Path",
    "pathlib.PurePath",
    "pathlib.PosixPath",
    "pathlib.PurePosixPath",
    "os.fspath",
    "shutil.which",
    "os.path.abspath",
    "os.path.realpath",
    "os.path.expanduser",
    "os.path.normpath",
    "scripts.process.find_program",
}
# The ones that give the text they are given, and the ones that give it in the form of a path. The others put a folder before it that the source does not give.
TEXT_CALLS = {"builtins.str", "os.fspath"}
PATH_CLASSES = {name for name in PASSTHROUGH if name.startswith("pathlib.")}
PATH_JOIN = "os.path.join"
# A part of a word that the source does not give (``Checker.text``). No argument of a process can hold this character.
UNKNOWN = "\0"
# A text that is no path of a program: an option, also behind a folder that may be empty, a setting, a whole command (``env -S``) or a folder.
NO_PROGRAM = re.compile(r"(?:^|/)-|[\s=]|(?:^|/)\.{0,2}\Z")
PASSTHROUGH_METHODS = {"resolve", "absolute", "expanduser", "as_posix"}
# Programs that run other code: their arguments decide what runs, so they are checked by kind.
INTERPRETER = re.compile(r"^(?:python(?:\d+(?:\.\d+)*)?|pypy\d*|node|perl|ruby|php|osascript|Rscript|lua|tclsh|wish|awk|gawk)$")
TRAMPOLINES = {"env", "sudo", "doas", "nohup", "time", "nice", "ionice", "timeout", "xargs", "exec", "command", "caffeinate", "stdbuf", "arch"}
# The words that may stand before the program of a trampoline with a proved form: its options, each with the form of the separate value it takes. ``env`` also
# takes settings (``SETTING``) behind them.
TRAMPOLINE_OPTIONS = {"env": {"-u": re.compile(r"[A-Za-z_]\w*")}}
SETTING = re.compile(r"[A-Za-z_]\w*=")
# Python's options: letters without a value, up to one that takes a value: ``-c`` code, ``-m`` a module, ``-W`` and ``-X`` a setting. The value may be attached
# (``-Sccode``).
PYTHON_OPTION = re.compile(r"-(?=.)[bBdEhiIOPqRsSuvVx?]*(?:([cmWX])(.*))?", re.DOTALL)
VERSION_OPTION = "--version"
# Code given to an interpreter is proved only when it is literal, never names docker and uses none of these.
CODE_TOKENS = re.compile(
    r"subprocess|os\.system|os\.popen|os\.exec|os\.spawn|posix_spawn|\bpty\b|ctypes|\bexec\s*\(|\beval\s*\(|\bcompile\s*\(|__import__|importlib"
    r"|multiprocessing|asyncio|run_command|startfile|\bsystem\s*\(|\bpopen\s*\("
)
DYNAMIC_CODE = {"exec", "eval", "compile", "__import__", "breakpoint"}
IMPORTERS = {"importlib.import_module", "importlib.__import__", "builtins.__import__"}
# Modules that hold a process start or an import function beside ordinary ones: given to a call they are ordinary, under another name they are not.
MIXED_MODULES = {"os", "asyncio", "importlib", "builtins"}
DIVISION = ("__truediv__", "__rtruediv__")
# Every kind of program that runs other code (``program_kind``).
KINDS = frozenset({"shell", "python", "interpreter", "trampoline", *TRAMPOLINE_OPTIONS})
# How many wrappers in a row the search follows. The start in a wrapper behind them is a finding.
WRAPPER_ROUNDS = 8

# Verdicts, ordered: a call is a finding at UNPROVED or DOCKER.
SAFE, SHELL, PARAM, UNPROVED, DOCKER = range(5)

ESCAPED = "a process-starting function or module is used as a value, so its calls cannot be followed"


@dataclass(frozen=True)
class Finding:
    """One process start or Docker use outside the launcher that the check cannot clear."""

    location: str
    problem: str


@dataclass
class Verdict:
    """What a program expression may be: its worst case and the enclosing function's parameters it depends on (with their roles)."""

    level: int = SAFE
    params: dict[str, str] = field(default_factory=dict)
    # At SHELL level: which of the ``KINDS`` it may be.
    kinds: frozenset[str] = frozenset()

    def join(self, other: Verdict) -> Verdict:
        """The worse of two verdicts. One parameter in two roles is not proved."""
        clash = any(self.params.get(name, role) != role for name, role in other.params.items())
        return Verdict(max(self.level, other.level, UNPROVED if clash else SAFE), {**self.params, **other.params}, self.kinds | other.kinds)

    def one_of(self, bindings: int) -> Verdict:
        """The joined verdict of a value with a number of bindings: a parameter is proved only as the one binding."""
        return Verdict(UNPROVED) if self.level == PARAM and bindings > 1 else self


def program_kind(name: str) -> Verdict:
    """A literal program name: a shell, an interpreter or a trampoline needs its arguments checked; any other name is proved."""
    if name in SHELL_NAMES:
        return Verdict(SHELL, kinds=frozenset({"shell"}))
    if INTERPRETER.match(name):
        return Verdict(SHELL, kinds=frozenset({"python" if name.startswith(("python", "pypy")) else "interpreter"}))
    if name in TRAMPOLINES:
        return Verdict(SHELL, kinds=frozenset({name if name in TRAMPOLINE_OPTIONS else "trampoline"}))
    return Verdict(SAFE)


def code_verdict(code: str) -> Verdict:
    """Code given to an interpreter: proved only when its text is known, without the word docker and without a process API."""
    if UNKNOWN in code:
        return Verdict(UNPROVED)
    if DOCKER_WORD.search(code):
        return Verdict(DOCKER)
    return Verdict(UNPROVED) if CODE_TOKENS.search(code) else Verdict(SAFE)


def outside_form(words: list[str]) -> Verdict:
    """The arguments of a trampoline that are not in a proved form: a Docker call when one of them is the docker program."""
    return Verdict(DOCKER if any(PROGRAM_PATH.match(word) for word in words) else UNPROVED)


def docstring_nodes(nodes: list[ast.AST]) -> set[int]:
    """The ``id`` of every string expression statement (documentation), which is not a call and is not checked."""
    return {id(node.value) for node in nodes if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)}


def module_name(path: str) -> str:
    """The import name of a repository Python file."""
    return path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")


SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)

BINDERS = (
    *(ast.Name, ast.arg, ast.Import, ast.ImportFrom, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef),
    *(ast.ExceptHandler, ast.MatchAs, ast.MatchStar, ast.MatchMapping),
)


def outer_expressions(node: ast.AST) -> list[ast.expr]:
    """The expressions of a definition that Python evaluates in the scope around it."""
    if isinstance(node, ast.ClassDef):
        return [*node.decorator_list, *node.bases, *(keyword.value for keyword in node.keywords)]
    if isinstance(node, ast.arg):
        return [node.annotation] if node.annotation is not None else []
    if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
        return []
    defaults = [*node.args.defaults, *(default for default in node.args.kw_defaults if default is not None)]
    return defaults if isinstance(node, ast.Lambda) else [*defaults, *node.decorator_list, *([node.returns] if node.returns is not None else [])]


def bound_names(node: ast.AST) -> list[str]:
    """The names a node binds in its scope."""
    if isinstance(node, ast.Name):
        return [node.id] if isinstance(node.ctx, ast.Store) else []
    if isinstance(node, ast.arg):
        return [node.arg]
    if isinstance(node, ast.Import | ast.ImportFrom):
        return [alias.asname or (alias.name.split(".")[0] if isinstance(node, ast.Import) else alias.name) for alias in node.names if alias.name != "*"]
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.ExceptHandler | ast.MatchAs | ast.MatchStar):
        return [node.name] if node.name else []
    return [node.rest] if isinstance(node, ast.MatchMapping) and node.rest else []


class FileModel:
    """One parsed Python file: its imports, what binds each name and where, and every use of it."""

    def __init__(self, path: str, tree: ast.Module) -> None:
        self.path, self.tree, self.module = path, tree, module_name(path)
        self.imports: dict[str, set[str]] = {}  # local name -> every qualified module or module.attribute it is imported from
        self.import_targets: set[str] = set()  # the full name of everything an import statement names
        self.star_modules: list[str] = []
        self.uses: dict[str, list[ast.Name]] = {}  # every place that reads, deletes or continues (``+=``) a name
        self.bound: dict[str, dict[int, list[ast.AST]]] = {}  # name -> scope -> every node that binds it there
        self.free_names: set[str] = set()  # declared global or nonlocal somewhere: resolved file-wide
        self.parent: dict[int, ast.AST] = {}
        self.scope: dict[int, ast.AST] = {}  # the innermost function, lambda or class whose body a node is in, or the module
        self.top_functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)}
        self.nodes: list[ast.AST] = [tree]  # every node, in the order of ``ast.walk``, so that no later step walks the tree again
        self.calls: list[ast.Call] = []
        outside: set[int] = set()
        for node in self.nodes:
            inner = self.scope_of(node)
            if isinstance(node, (*SCOPES, ast.arg)):
                outside.update(id(expression) for expression in outer_expressions(node))
                inner = inner if isinstance(node, ast.arg) else node
            for child in ast.iter_child_nodes(node):
                self.nodes.append(child)
                self.parent[id(child)] = node
                self.scope[id(child)] = self.scope_of(inner) if id(child) in outside else inner
            if isinstance(node, ast.Call):
                self.calls.append(node)
            if isinstance(node, BINDERS):
                for bound in bound_names(node):
                    self.bound.setdefault(bound, {}).setdefault(id(self.scope_of(node)), []).append(node)
                if isinstance(node, ast.Name) and (not isinstance(node.ctx, ast.Store) or isinstance(self.parent.get(id(node)), ast.AugAssign)):
                    self.uses.setdefault(node.id, []).append(node)
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.imports.setdefault(alias.asname or alias.name.split(".")[0], set()).add(alias.name if alias.asname else alias.name.split(".")[0])
                    self.import_targets.add(alias.name)
            elif isinstance(node, ast.ImportFrom) and (node.module or node.level):
                source = self.absolute(node)
                for alias in node.names:
                    if alias.name == "*":
                        self.star_modules.append(source)
                    else:
                        self.imports.setdefault(alias.asname or alias.name, set()).add(f"{source}.{alias.name}" if source else alias.name)
                    self.import_targets.add(f"{source}.{alias.name}" if source else alias.name)
            elif isinstance(node, ast.Global | ast.Nonlocal):
                self.free_names.update(node.names)

    def fixed(self, name: str) -> bool:
        """Whether a name has one identity in the whole file: only import statements bind it, or nothing but the one definition of a top-level function. A star
        import may bind any name."""
        if self.star_modules:
            return False
        bindings = [binding for nodes in self.bound.get(name, {}).values() for binding in nodes]
        return all(isinstance(binding, ast.Import | ast.ImportFrom) for binding in bindings) or bindings == [self.top_functions.get(name)]

    def assigned(self, node: ast.Name, continued: bool = False) -> list[ast.expr] | None:
        """The values of a name where it is read, or None when anything but a plain assignment of a value that is no name binds it. ``continued`` leaves
        ``name += more`` to the caller."""
        values: list[ast.expr] = []
        for binding in (binding for scope in self.binding_scopes(node) for binding in self.bound[node.id][scope]):
            statement = self.parent.get(id(binding)) if isinstance(binding, ast.Name) else None
            if continued and isinstance(statement, ast.AugAssign) or isinstance(statement, ast.AnnAssign) and statement.value is None:
                continue
            plain = isinstance(statement, ast.AnnAssign) or isinstance(statement, ast.Assign) and len(statement.targets) == 1
            value = statement.value if isinstance(statement, ast.Assign | ast.AnnAssign) and plain else None
            if value is None or isinstance(value, ast.Name):
                return None
            values.append(value)
        return None if self.star_modules else values or None

    def scope_of(self, node: ast.AST) -> ast.AST:
        """The innermost function, lambda or class whose body a node is in, or the module."""
        return self.scope.get(id(node), self.tree)

    def binding_scopes(self, node: ast.Name) -> list[int]:
        """The scopes whose binding a name may hold where it is read, as Python resolves it: the innermost function or module that binds it, and before it
        the class body the name is read in, which reads the outer value until its own binding. A name declared global or nonlocal anywhere is resolved
        file-wide."""
        bound = self.bound.get(node.id, {})
        if node.id in self.free_names or not bound:
            return list(bound)
        scope = innermost = self.scope_of(node)
        found = []
        while True:
            if id(scope) in bound and (scope is innermost or not isinstance(scope, ast.ClassDef)):
                found.append(id(scope))
                if not isinstance(scope, ast.ClassDef):
                    return found
            if scope is self.tree:
                return found
            scope = self.scope_of(scope)

    def is_builtin(self, node: ast.Name) -> bool:
        """Whether a name may be the builtin of that name where it is read: no binding replaces it there, or only one after it in code that runs in order."""
        if node.id in self.free_names:
            return True
        own, later = self.scope_of(node), self.enclosing_function(node) is not None
        for scope in self.binding_scopes(node):
            in_order = scope == id(own) and isinstance(own, ast.ClassDef) or scope == id(self.tree) and not later
            if not in_order or any(getattr(binding, "lineno", 0) <= node.lineno for binding in self.bound[node.id][scope]):
                return False
        return True

    def absolute(self, node: ast.ImportFrom) -> str:
        """The module an import names, a relative one resolved against this file's package."""
        if not node.level:
            return str(node.module)
        parts = self.module.split(".")
        package = parts if self.path.endswith("__init__.py") else parts[:-1]
        base = package[: len(package) - (node.level - 1)] if node.level > 1 else package
        return ".".join([*base, *([node.module] if node.module else [])])

    def enclosing_function(self, node: ast.AST) -> ast.AST | None:
        """The innermost function or lambda around a node."""
        current = self.scope_of(node)
        while isinstance(current, ast.ClassDef):
            current = self.scope_of(current)
        return None if current is self.tree else current

    @staticmethod
    def positions(function: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> list[str]:
        """The parameters that positional arguments fill, in order. The last one is ``*name`` when the function takes any number."""
        arguments = function.args
        return [*(a.arg for a in (*arguments.posonlyargs, *arguments.args)), *([f"*{arguments.vararg.arg}"] if arguments.vararg else [])]


class Checker:
    """The Python check over a set of files: wrapper discovery across all of them, then findings in the named ones."""

    def __init__(self, models: dict[str, FileModel]) -> None:
        self.models = models
        # Wrappers: qualified function name -> {parameter name: role}.
        self.wrappers: dict[str, dict[str, str]] = {}
        self.functions = {f"{model.module}.{name}": (model, function) for model in models.values() for name, function in model.top_functions.items()}
        self.judged: set[tuple[int, str]] = set()  # the list parameters whose uses are being judged: a function may call itself

    # -- callee resolution -----------------------------------------------------------------------------------------

    def qualify(self, model: FileModel, node: ast.expr) -> set[str]:
        """Every qualified name (a module or a function) that an expression may stand for: an imported name or a top-level function of the file, with
        attributes, a ``getattr`` with a literal name and a run-time import. No assignment is followed."""
        if isinstance(node, ast.Name):
            found = {*model.imports.get(node.id, ()), *(f"{module}.{node.id}" for module in model.star_modules)}
            if node.id in model.top_functions:
                found.add(f"{model.module}.{node.id}")
            if node.id == "__builtins__":
                found.add("builtins")
            if node.id == "str" and node.id not in model.bound:
                found.add("builtins.str")
            return found
        if isinstance(node, ast.Attribute):
            return self.member(model, node.value, node.attr)
        if not isinstance(node, ast.Call):
            return set()
        if isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) >= 2:
            name = node.args[1]
            if isinstance(name, ast.Constant) and isinstance(name.value, str):
                return self.member(model, node.args[0], name.value)
        return self.runtime_import(model, node) or set()

    def member(self, model: FileModel, owner: ast.expr, name: str) -> set[str]:
        """What an attribute of an expression may stand for: an event loop's process start is known by its name, whatever object holds the loop."""
        return {f"asyncio.loop.{name}"} if name in LOOP_STARTS else {f"{base}.{name}" for base in self.qualify(model, owner)}

    def named(self, model: FileModel, node: ast.expr) -> set[str]:
        """What an expression is (``qualify``) when it is a name with one identity (``FileModel.fixed``), with attributes; else nothing."""
        first = node
        while isinstance(first, ast.Attribute):
            first = first.value
        return self.qualify(model, node) if isinstance(first, ast.Name) and model.fixed(first.id) else set()

    def runtime_import(self, model: FileModel, node: ast.Call) -> set[str] | None:
        """The modules a run-time import may give (``__import__("x")``, ``importlib.import_module("x")``): none when a part of it is not a literal, and None
        when the expression is no such import. ``__import__("a.b")`` gives ``a``, or ``a.b`` with a ``fromlist``, whose names may be modules too."""
        importers = self.qualify(model, node.func) & IMPORTERS
        if isinstance(node.func, ast.Name) and node.func.id == "__import__":
            importers.add("builtins.__import__")
        if not importers:
            return None
        by_module = importers == {"importlib.import_module"}
        parameters = ("name", "package") if by_module else ("name", "globals", "locals", "fromlist", "level")
        given = dict(zip(parameters, node.args, strict=False)) | {str(keyword.arg): keyword.value for keyword in node.keywords}
        name, package = (value.value if isinstance(value := given.get(key), ast.Constant) else None for key in ("name", "package"))
        hidden = any(isinstance(value, ast.Starred) for value in node.args) or any(keyword.arg is None for keyword in node.keywords)
        if hidden or not isinstance(name, str) or (name.startswith(".") and not (isinstance(package, str) and package)):
            return set()
        if not by_module:
            level, listed = given.get("level", ast.Constant(0)), given.get("fromlist", ast.List(elts=[], ctx=ast.Load()))
            items = listed.elts if isinstance(listed, ast.List | ast.Tuple) else [ast.Constant(None)]
            names = [item.value for item in items if isinstance(item, ast.Constant) and isinstance(item.value, str)]
            if not (isinstance(level, ast.Constant) and level.value == 0) or len(names) < len(items):
                return set()  # relative to the package of the globals it is given, or with names that are not written here
            return {name, name.split(".")[0], *(f"{name}.{item}" for item in names)}
        try:
            return {importlib.util.resolve_name(name, str(package))}
        except ImportError:
            return set()

    def role_of(self, qualified: str) -> str | None:
        """The program role of a process-starting function or a wrapper (None for anything else)."""
        module, _, name = qualified.rpartition(".")
        if (module, name) in PROCESS:
            return PROCESS[(module, name)]
        return "wrapper" if qualified in self.wrappers else None

    def process_target(self, qualified: str) -> bool:
        """True for a module that starts processes, a process-starting function, a wrapper and an import function."""
        return qualified in PROCESS_MODULES | MIXED_MODULES | IMPORTERS or self.role_of(qualified) is not None

    # -- uses of a list ----------------------------------------------------------------------------------------------

    @staticmethod
    def uses_of(model: FileModel, name: str, scopes: list[int]) -> list[ast.Name]:
        """Every place that uses the value that the scopes bind to a name."""
        return [use for use in model.uses.get(name, []) if not set(scopes).isdisjoint(model.binding_scopes(use))]

    def grows(self, model: FileModel, name: str, scopes: list[int]) -> bool | None:
        """Whether a use of the list that the scopes bind to a name adds to its end, or None when one of its uses is not one of the five of ``list_use`` or
        when another scope may bind the name (``global``, ``nonlocal``)."""
        uses = [self.list_use(model, use) for use in self.uses_of(model, name, scopes)]
        return None if None in uses or name in model.free_names else True in uses

    def list_use(self, model: FileModel, use: ast.Name) -> bool | None:
        """Whether one use of a list adds to its end (True) or only reads it (False). None for every use that could change it otherwise or give out a second
        reference to it, which is any use but these five."""
        parent = model.parent[id(use)]
        if isinstance(parent, ast.AugAssign) and parent.target is use:
            return True if isinstance(parent.op, ast.Add) else None
        if isinstance(parent, ast.Attribute) and parent.attr in ("append", "extend"):
            call = model.parent[id(parent)]
            return True if isinstance(call, ast.Call) and call.func is parent else None
        if isinstance(parent, ast.Subscript):
            return False if parent.value is use and isinstance(parent.ctx, ast.Load) else None
        if isinstance(parent, ast.If | ast.While | ast.IfExp):
            return False if parent.test is use else None
        call = model.parent[id(parent)] if isinstance(parent, ast.keyword) else parent
        given = isinstance(call, ast.Call) and self.only_reads(model, call, use)
        return False if given or isinstance(parent, ast.Starred) or isinstance(parent, ast.UnaryOp) and isinstance(parent.op, ast.Not) else None

    def only_reads(self, model: FileModel, call: ast.Call, value: ast.expr) -> bool:
        """Whether a call is a process start that keeps no reference to a list it is given: ``subprocess`` keeps it (``.args``), and a wrapper must use its
        own parameter as a list parameter."""
        names = self.named(model, call.func)
        for qualified in names:
            role = self.role_of(qualified)
            if role == "wrapper":
                other, function = self.functions[qualified]
                name = next((name for name, given in self.given(function, call).items() if given is value), "")
                if not self.keeps_list(other, function, name):
                    return False
            elif role is None or qualified.startswith("subprocess."):
                return False
        return bool(names)

    @staticmethod
    def given(function: ast.FunctionDef | ast.AsyncFunctionDef, call: ast.Call) -> dict[str, ast.expr]:
        """The value that a call surely gives to each parameter, and to ``*name`` its first one. A value behind ``*values`` or in a mapping is left out."""
        counted = itertools.takewhile(lambda value: not isinstance(value, ast.Starred), call.args)
        by_name = {a.arg for a in (*function.args.args, *function.args.kwonlyargs)}
        given = dict(zip(FileModel.positions(function), counted, strict=False))
        return given | {str(keyword.arg): keyword.value for keyword in call.keywords if keyword.arg in by_name}

    def keeps_list(self, model: FileModel, function: ast.AST, name: str) -> bool:
        """Whether a function leaves the list that one of its parameters holds as the caller gave it."""
        key = (id(function), name)
        if key in self.judged:
            return True
        self.judged.add(key)
        try:
            return len(model.bound.get(name, {}).get(id(function), [])) == 1 and self.grows(model, name, [id(function)]) is False
        finally:
            self.judged.discard(key)

    def forwarded(self, model: FileModel, call: ast.Call) -> str | None:
        """The ``*name`` of the function around a call when the call gives it on whole and nothing else uses or binds it: the same arguments, one by one."""
        function, argument = model.enclosing_function(call), call.args[0] if len(call.args) == 1 else None
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef) or function.args.vararg is None or not isinstance(argument, ast.Starred):
            return None
        name = function.args.vararg.arg
        single = len(model.bound[name][id(function)]) == 1 and name not in model.free_names
        return f"*{name}" if single and self.uses_of(model, name, [id(function)]) == [argument.value] else None

    @staticmethod
    def own_parameter(model: FileModel, node: ast.expr, site: ast.AST) -> ast.AST | None:
        """The function around a start when an expression names one of its parameters, except ``*name`` and ``**name``."""
        function = model.enclosing_function(site)
        if not isinstance(node, ast.Name) or not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            return None
        ordinary = node.id in {*FileModel.positions(function), *(a.arg for a in function.args.kwonlyargs)}
        return function if ordinary and model.binding_scopes(node) == [id(function)] else None

    def list_parameter(self, model: FileModel, node: ast.expr, site: ast.AST) -> bool:
        """Whether an expression names a parameter of the call's own function that holds a list as the caller gave it, so that each call can be judged."""
        function = self.own_parameter(model, node, site)
        return function is not None and isinstance(node, ast.Name) and self.keeps_list(model, function, node.id)

    # -- program evaluation ----------------------------------------------------------------------------------------

    def text(self, model: FileModel, node: ast.expr, seen: frozenset[str] = frozenset()) -> str:
        """The text of a word as the program gets it: a literal, a name with one binding, or parts put together by ``+``, an f-string, ``/`` or
        ``os.path.join``. A part that is not proved, bytes and numbers included, is ``UNKNOWN``. Only a path keeps its known parts beside an unknown one."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name) and node.id not in seen:
            values = model.assigned(node) or []
            return self.text(model, values[0], seen | {node.id}) if len(values) == 1 else UNKNOWN
        if isinstance(node, ast.FormattedValue) and node.conversion == -1 and node.format_spec is None:
            return self.text(model, node.value, seen)
        if isinstance(node, ast.JoinedStr) or isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            text = "".join(self.text(model, part, seen) for part in (node.values if isinstance(node, ast.JoinedStr) else (node.left, node.right)))
            return UNKNOWN if UNKNOWN in text else text
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            return str(PurePosixPath(self.text(model, node.left, seen)) / self.text(model, node.right, seen))
        if not isinstance(node, ast.Call):
            return UNKNOWN
        callee = self.named(model, node.func)
        if callee == {PATH_JOIN} and node.args:
            return posixpath.join(*(self.text(model, part, seen) for part in node.args))
        if callee and callee <= PASSTHROUGH and len(node.args) == 1 and not node.keywords:
            text = self.text(model, node.args[0], seen)
            return text if callee <= TEXT_CALLS else str(PurePosixPath(text)) if callee <= PATH_CLASSES else f"{UNKNOWN}/{text}"
        if isinstance(node.func, ast.Attribute) and node.func.attr in PASSTHROUGH_METHODS and not node.args:
            return f"{UNKNOWN}/{self.text(model, node.func.value, seen)}"
        return UNKNOWN

    def program(self, model: FileModel, node: ast.expr, site: ast.AST, seen: frozenset[str] = frozenset()) -> Verdict:
        """Whether an expression at the place of a program is provably not Docker (SHELL: a shell, whose commands are checked separately). The folder of a
        program may be unknown, its last part may not."""
        text = self.text(model, node)
        name = text.rpartition("/")[2]
        if UNKNOWN not in name and (PROGRAM_PATH.match(text) or COMMAND_LINE.match(text)):
            return Verdict(DOCKER)
        if NO_PROGRAM.search(text):
            return Verdict(UNPROVED)
        if UNKNOWN not in name:
            return program_kind(name)
        if isinstance(node, ast.Attribute) and self.named(model, node) == {"sys.executable"}:
            return Verdict(SHELL, kinds=frozenset({"python"}))  # the interpreter: what it runs depends on its arguments
        if isinstance(node, ast.Attribute) and node.attr == "__file__" and isinstance(node.value, ast.Name) and node.value.id in model.imports:
            return (
                Verdict(SAFE) if self.named(model, node) else Verdict(UNPROVED)
            )  # an imported module's own source file (a repository module is checked itself)
        if isinstance(node, ast.Call):
            callee = self.named(model, node.func)
            if callee and callee <= PASSTHROUGH and len(node.args) == 1 and not node.keywords:
                return self.program(model, node.args[0], site, seen)
            if callee == {PATH_JOIN} and node.args:  # os.path.join: the last part names the program
                return self.program(model, node.args[-1], site, seen)
            if isinstance(node.func, ast.Attribute) and node.func.attr in PASSTHROUGH_METHODS and not node.args:
                return self.program(model, node.func.value, site, seen)
            return Verdict(UNPROVED)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            return self.program(model, node.right, site, seen)  # a path join: the last part names the program
        if isinstance(node, ast.Name):
            return self.name(model, node, site, seen, "program")
        if isinstance(node, ast.Subscript):
            return self.element(model, node, site, seen)
        return Verdict(UNPROVED)

    def name(self, model: FileModel, node: ast.Name, site: ast.AST, seen: frozenset[str], role: str) -> Verdict:
        """A name: a parameter of the call's own function that nothing else binds, or every value that plain assignments bind to it."""
        function = self.own_parameter(model, node, site)
        if function is not None:
            single = node.id not in model.free_names and len(model.bound[node.id][id(function)]) == 1
            held = role != "argv" or self.keeps_list(model, function, node.id)
            return Verdict(PARAM, {node.id: role}) if single and held else Verdict(UNPROVED)
        key = f"{node.id} {model.binding_scopes(node)}"
        if key in seen:
            return Verdict(SAFE)  # a cycle adds no new value
        verdict, values = Verdict(SAFE), model.assigned(node) or [node]
        for value in values:
            verdict = verdict.join(Verdict(UNPROVED) if value is node else self.evaluate(model, value, site, seen | {key}, role))
        return verdict.one_of(len(values))

    def element(self, model: FileModel, node: ast.Subscript, site: ast.AST, seen: frozenset[str]) -> Verdict:
        """An indexed element of a list: the first element of a parameter list (role "first", proved only with the rest of the list as its arguments:
        ``program_with_arguments``), or a known element of a proved list. No element of a list is proved by another element of the same list."""
        index = node.slice.value if isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, int) else -1
        if index == 0 and isinstance(node.value, ast.Name) and self.list_parameter(model, node.value, site):
            return Verdict(PARAM, {node.value.id: "first"})
        sources = {name.id for name in ast.walk(node.value) if isinstance(name, ast.Name)}  # ``lists`` reads none of them again for the element
        verdict, options = Verdict(SAFE), self.lists(model, node.value, seen) or [[]]
        for items in options:
            known = 0 <= index < len(items) and not any(isinstance(item, ast.Starred) for item in items[:index])
            verdict = verdict.join(self.program(model, items[index], site, seen | sources) if known else Verdict(UNPROVED))
        return verdict.one_of(len(options))

    def lists(self, model: FileModel, node: ast.expr, seen: frozenset[str] = frozenset()) -> list[list[ast.expr]] | None:
        """Every argument list an expression may be: a list literal, a name bound to nothing else whose uses are all known (``list_use``) or a slice of
        one. None for anything else. An element ``*more`` stands for a number of elements that the check does not know."""
        if isinstance(node, ast.List):
            options: list[list[ast.expr]] = [[]]
            for element in node.elts:
                spread = self.lists(model, element.value, seen) if isinstance(element, ast.Starred) else None
                if spread is None or len(options) * len(spread) > 64:
                    options = [[*items, element] for items in options]
                else:
                    options = [[*items, *more] for items in options for more in spread]
            return options
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Slice):
            return self.sliced(self.lists(model, node.value, seen), node.slice)
        if not isinstance(node, ast.Name) or node.id in seen:
            return None
        values = model.assigned(node, continued=True)
        grows = self.grows(model, node.id, model.binding_scopes(node))
        if values is None or grows is None or not all(isinstance(value, ast.List) for value in values):
            return None
        tail = [ast.Starred(value=node, ctx=ast.Load())] if grows else []
        return [[*items, *tail] for value in values for items in self.lists(model, value, seen | {node.id}) or []]

    @staticmethod
    def sliced(lists: list[list[ast.expr]] | None, part: ast.Slice) -> list[list[ast.expr]] | None:
        """The same slice of every list, or None when a bound is no literal or the first one lies behind an unknown number of elements."""
        bounds: list[int | None] = []
        for bound in (part.lower, part.upper):
            value = bound.value if isinstance(bound, ast.Constant) and isinstance(bound.value, int) else None
            if bound is not None and (value is None or value < 0):
                return None
            bounds.append(value)
        if lists is None or part.step is not None or any(isinstance(item, ast.Starred) for items in lists for item in items[: bounds[0] or 0]):
            return None
        return [items[slice(*bounds)] for items in lists]

    def evaluate(self, model: FileModel, node: ast.expr, site: ast.AST, seen: frozenset[str], role: str) -> Verdict:
        """An argument in a role: a program, an argument vector, a shell command string or a shell's argument list."""
        if role == "program":
            return self.program(model, node, site, seen)
        if role == "shell":
            return self.shell_command(model, node, site, seen)
        if role.startswith("args_kinds:"):  # the argument list of a code-running program the wrapper fixes
            kinds = frozenset(role.partition(":")[2].split(","))
            return self.with_arguments(model, Verdict(SHELL, kinds=kinds), self.lists(model, node), site, seen)
        if role == "module":  # a module run with ``python -m``: a literal name (repository modules are checked themselves)
            if UNKNOWN not in self.text(model, node):
                return Verdict(SAFE)
            return self.name(model, node, site, seen, "module") if isinstance(node, ast.Name) else Verdict(UNPROVED)
        # "argv": a list whose first element is the program, or a single string program
        if isinstance(node, ast.Name) and self.own_parameter(model, node, site) is not None:
            return self.name(model, node, site, seen, "argv")
        lists = self.lists(model, node, seen)
        if lists is None:
            return self.program(model, node, site, seen)
        verdict = Verdict(SAFE)
        for items in lists:
            known = bool(items) and not isinstance(items[0], ast.Starred)
            program = self.program(model, items[0], site, seen) if known else Verdict(UNPROVED)
            verdict = verdict.join(self.with_arguments(model, program, [items[1:]], site, seen))
        return verdict

    def with_arguments(self, model: FileModel, program: Verdict, options: list[list[ast.expr]] | None, site: ast.AST, seen: frozenset[str]) -> Verdict:
        """A program verdict completed by its arguments: a shell, an interpreter or a trampoline is proved only by what its arguments run.
        ``options`` holds every argument list the call may pass; None when one of them cannot be read."""
        if program.level != SHELL:
            return program
        verdict = Verdict(SAFE, program.params)
        for kind in sorted(program.kinds or {"shell"}):
            if options is None or not options:
                verdict = verdict.join(Verdict(UNPROVED))
                continue
            for items in options:
                verdict = verdict.join(self.arguments_of(model, kind, items, site, seen))
        return verdict

    def code(self, model: FileModel, node: ast.expr) -> Verdict:
        """Code given to an interpreter: a text, or a name bound only to texts, checked by ``code_verdict``."""
        verdict = Verdict(SAFE)
        for value in (model.assigned(node) if isinstance(node, ast.Name) else None) or [node]:
            verdict = verdict.join(code_verdict(self.text(model, value)))
        return verdict

    def arguments_of(self, model: FileModel, kind: str, items: list[ast.expr], site: ast.AST, seen: frozenset[str]) -> Verdict:
        """Whether the arguments of one kind of code-running program are proved free of Docker."""
        if kind == "shell":
            # A script path first (checked as a program; repository scripts are checked by the shell rules), then literal arguments only.
            if items and not self.text(model, items[0]).startswith("-"):
                rest = Verdict(SAFE)
                for item in items[1:]:
                    rest = rest.join(self.shell_command(model, item, site, seen))
                return self.script(model, items[0], site, seen).join(rest)
            verdict = Verdict(SAFE)
            for item in items:
                verdict = verdict.join(self.shell_command(model, item, site, seen))
            return verdict
        if kind in TRAMPOLINE_OPTIONS:
            return self.trampoline_arguments(model, TRAMPOLINE_OPTIONS[kind], items, site, seen)
        if kind == "trampoline":
            return outside_form([self.text(model, item) for item in items])
        return self.python_arguments(model, items, site, seen) if kind == "python" else self.interpreter_arguments(model, items)

    def trampoline_arguments(
        self, model: FileModel, options: dict[str, re.Pattern[str]], items: list[ast.expr], site: ast.AST, seen: frozenset[str]
    ) -> Verdict:
        """A trampoline's arguments: options with their values, settings, and then the program it runs, judged with its own arguments. A word that is not known
        whole may be any of these."""
        words, position = [self.text(model, item) for item in items], 0
        while position + 1 < len(words) and (value := options.get(words[position])) and value.fullmatch(words[position + 1]):
            position += 2
        while position < len(words) and SETTING.match(words[position]) and UNKNOWN not in words[position]:
            position += 1
        verdict = Verdict(UNPROVED)
        if position < len(words) and UNKNOWN not in words[position]:
            verdict = self.with_arguments(model, self.program(model, items[position], site, seen), [items[position + 1 :]], site, seen)
        return verdict.join(outside_form(words)) if verdict.level == UNPROVED else verdict

    def python_arguments(self, model: FileModel, items: list[ast.expr], site: ast.AST, seen: frozenset[str]) -> Verdict:
        """Python's arguments: ``-c`` needs literal safe code, ``-m`` names a module (repository modules are checked themselves); otherwise the first
        argument that is no option is a script path (a repository script is checked itself). An option that is not known may take the next word."""
        position = 0
        while position < len(items):
            item, position = items[position], position + 1
            word = self.text(model, item)
            if not word.startswith("-"):
                return self.script(model, item, site, seen)
            option = PYTHON_OPTION.fullmatch(word)
            if option is None or UNKNOWN in word:
                return Verdict(SAFE if word == VERSION_OPTION else UNPROVED)
            if option[1] is None:
                continue
            value = ast.Constant(option[2]) if option[2] else items[position] if position < len(items) else None
            if value is None or isinstance(value, ast.Starred):
                return Verdict(UNPROVED)
            if option[1] == "c":
                return self.code(model, value)
            if option[1] == "m":
                return self.evaluate(model, value, site, seen, "module")
            position += not option[2]
        return Verdict(SAFE)

    def interpreter_arguments(self, model: FileModel, items: list[ast.expr]) -> Verdict:
        """Another interpreter's arguments: ``--version``, or a script path or code first, judged as code because it may be awk's program. No option is proved:
        it may be code or take the next word as its value."""
        word = self.text(model, items[0]) if items else VERSION_OPTION
        if word == VERSION_OPTION:
            return Verdict(SAFE)
        return Verdict(UNPROVED) if word.startswith("-") else code_verdict(word)

    def script(self, model: FileModel, node: ast.expr, site: ast.AST, seen: frozenset[str]) -> Verdict:
        """The script path an interpreter or a shell runs, which must be proved like a program and be no program that runs other code."""
        verdict = self.program(model, node, site, seen)
        return Verdict(UNPROVED) if verdict.level >= SHELL else verdict

    def shell_command(self, model: FileModel, node: ast.expr, site: ast.AST, seen: frozenset[str]) -> Verdict:
        """A shell command string: proved only when its text is known and never names docker."""
        text = self.text(model, node)
        if UNKNOWN not in text:
            return Verdict(DOCKER if DOCKER_WORD.search(text) else SAFE)
        if isinstance(node, ast.Name):
            return self.name(model, node, site, seen, "shell")
        return Verdict(UNPROVED)

    # -- process starts ----------------------------------------------------------------------------------------------

    def start_verdict(self, model: FileModel, node: ast.Call, qualified: str) -> Verdict:
        """Whether one process start is proved free of Docker."""
        role = self.role_of(qualified)
        keywords = {str(keyword.arg): keyword.value for keyword in node.keywords if keyword.arg}
        positional = list(node.args)
        offset = 1 if role in ("spawn", "loop_exec", "loop_shell") else 0
        names_itself = role in ("exec", "spawn") and qualified.startswith("os.")  # the position behind the program holds ``argv[0]`` or the whole vector
        unpacked = [index for index, argument in enumerate(positional[: offset + 1 + names_itself]) if isinstance(argument, ast.Starred)]
        if unpacked and role != "wrapper":
            if names_itself or role not in ("exec", "loop_exec") or unpacked != [offset]:
                return Verdict(UNPROVED)
            held, *more = positional[offset:]
            vector = held.value if isinstance(held, ast.Starred) and not more else ast.List(elts=[held, *more], ctx=ast.Load())
            return self.evaluate(model, vector, node, frozenset(), "argv")
        if role == "wrapper":
            function, roles = self.functions[qualified][1], self.wrappers[qualified]
            whole, given, verdict = self.forwarded(model, node), self.given(function, node), Verdict(SAFE)
            if whole is not None and roles == dict.fromkeys(FileModel.positions(function)[:1], "argv"):
                return Verdict(PARAM, {whole: "argv"})  # ``def go(*args): other(*args)``
            for parameter, needed in roles.items():
                if parameter not in given:
                    verdict = verdict.join(Verdict(UNPROVED))
                elif needed.startswith("program"):
                    verdict = verdict.join(self.wrapped_program(model, node, given[parameter], needed, given))
                else:
                    verdict = verdict.join(self.evaluate(model, given[parameter], node, frozenset(), needed))
            return verdict
        if role in ("shell", "loop_shell"):
            argument = positional[offset] if len(positional) > offset else keywords.get("cmd", keywords.get("command"))
            return Verdict(UNPROVED) if argument is None else self.shell_command(model, argument, node, frozenset())
        if role == "argv":
            argument = positional[0] if positional else keywords.get("args", keywords.get("argv"))
            if argument is None:
                return Verdict(UNPROVED)
            shell = keywords.get("shell")
            if shell is not None and not (isinstance(shell, ast.Constant) and shell.value is False):
                return self.shell_command(model, argument, node, frozenset())
            return self.evaluate(model, argument, node, frozenset(), "argv")
        program = positional[offset] if len(positional) > offset else keywords.get("program", keywords.get("path", keywords.get("file")))
        if program is None:
            return Verdict(UNPROVED)
        verdict = self.program(model, program, node, frozenset())
        arguments = self.argument_expression(qualified, positional, keywords, offset)
        return self.program_with_arguments(model, node, verdict, arguments)

    @staticmethod
    def argument_expression(qualified: str, positional: list[ast.expr], keywords: dict[str, ast.expr], offset: int) -> ast.expr:
        """The expression holding a call's arguments after its program (``argv[0]``, which no unpacked value fills, dropped for the ``os`` families)."""
        name = qualified.rpartition(".")[2]
        if qualified == "scripts.process.run_command":
            return positional[1] if len(positional) > 1 else keywords.get("args", ast.List(elts=[], ctx=ast.Load()))
        if name.startswith(("execv", "spawnv", "posix_spawn")):
            vector = positional[offset + 1] if len(positional) > offset + 1 else keywords.get("argv", keywords.get("args"))
            if vector is None:
                return ast.List(elts=[], ctx=ast.Load())
            return ast.Subscript(value=vector, slice=ast.Slice(lower=ast.Constant(1)), ctx=ast.Load())
        if name.startswith(("execl", "spawnl")):
            return ast.List(elts=positional[offset + 2 :], ctx=ast.Load())
        return ast.List(elts=positional[offset + 1 :], ctx=ast.Load())

    def program_with_arguments(self, model: FileModel, site: ast.AST, verdict: Verdict, arguments: ast.expr) -> Verdict:
        """A start's program verdict completed by its arguments; a program that is a parameter records how its arguments are given."""
        if verdict.level == PARAM and list(verdict.params.values()) == ["program"]:
            (parameter,) = verdict.params
            if isinstance(arguments, ast.Name) and self.list_parameter(model, arguments, site):
                return Verdict(PARAM, {parameter: f"program_with:{arguments.id}"})
            options = self.lists(model, arguments)
            proved = [k for k in sorted(KINDS) if self.with_arguments(model, Verdict(SHELL, kinds=frozenset({k})), options, site, frozenset()).level == SAFE]
            return Verdict(PARAM, {parameter: f"program_fixed:{','.join(proved)}"})
        rest = arguments.value if isinstance(arguments, ast.Subscript) and ast.unparse(arguments.slice) == "1:" else None
        if isinstance(rest, ast.Name) and verdict == Verdict(PARAM, {rest.id: "first"}):  # ``run(argv[0], argv[1:])``: each call gives the whole vector
            return Verdict(PARAM, {rest.id: "argv"})
        if verdict.level == SHELL and isinstance(arguments, ast.Name) and self.list_parameter(model, arguments, site):
            return Verdict(PARAM, {**verdict.params, arguments.id: "args_kinds:" + ",".join(sorted(verdict.kinds))})
        return self.with_arguments(model, verdict, self.lists(model, arguments), site, frozenset())

    def wrapped_program(self, model: FileModel, site: ast.Call, argument: ast.expr, role: str, given: dict[str, ast.expr]) -> Verdict:
        """A wrapper's program parameter at one call: the program given, completed by the arguments the wrapper passes with it."""
        verdict = self.program(model, argument, site, frozenset())
        if role.startswith("program_fixed:"):  # with the kinds of program for which the wrapper's own arguments are proved
            proved = verdict.kinds <= set(role.partition(":")[2].split(","))
            return Verdict(SAFE if proved else UNPROVED, verdict.params) if verdict.level == SHELL else self.relay(verdict, role)
        if role == "program":
            return Verdict(UNPROVED) if verdict.level == SHELL else verdict
        held = given.get(role.partition(":")[2])
        return Verdict(UNPROVED) if held is None else self.program_with_arguments(model, site, verdict, held)

    @staticmethod
    def relay(verdict: Verdict, role: str) -> Verdict:
        """A wrapper of a wrapper passes its own program parameter on with the same argument role."""
        if verdict.level == PARAM and set(verdict.params.values()) == {"program"}:
            return Verdict(PARAM, dict.fromkeys(verdict.params, role))
        return verdict

    def starts(self, model: FileModel) -> list[tuple[ast.Call, str, Verdict]]:
        """Every process start in a file with its verdict. It is proved only when its function has one identity, when no option, mapping or further position
        can replace the program, and when a first element of a parameter (``element``) got the rest of the list as its arguments."""
        found = []
        for node in model.calls:
            targets = sorted(name for name in self.qualify(model, node.func) if self.role_of(name) is not None)
            by_name = isinstance(node.func, ast.Attribute) and node.func.attr in LOOP_STARTS
            named = set(targets) if by_name else self.named(model, node.func)
            options = any(keyword.arg in (None, "executable") for keyword in node.keywords)
            for qualified in targets:
                verdict = self.start_verdict(model, node, qualified)
                replaced = self.role_of(qualified) != "wrapper" and (options or qualified.startswith("subprocess.") and len(node.args) > 1)
                proved = verdict.level != SHELL and qualified in named and not replaced and "first" not in verdict.params.values()
                found.append((node, qualified, verdict if proved else Verdict(UNPROVED).join(verdict)))
        return found

    @staticmethod
    def wrapper_name(model: FileModel, node: ast.Call) -> str | None:
        """The qualified name of the function around a start when it can be a wrapper: a top-level function that no decorator and no other binding replaces."""
        function = model.enclosing_function(node)
        if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef) or model.top_functions.get(function.name) is not function:
            return None
        return f"{model.module}.{function.name}" if model.fixed(function.name) and not function.decorator_list else None

    def discover_wrappers(self) -> None:
        """Top-level functions that pass their own parameters to a process start, across every file. A parameter keeps its first role: a start that needs it
        in another one is a finding (``is_wrapper_site``)."""
        for _round in range(WRAPPER_ROUNDS):
            changed = False
            for model in self.models.values():
                for node, _qualified, verdict in self.starts(model):
                    name = self.wrapper_name(model, node)
                    if verdict.level != PARAM or name is None:
                        continue
                    roles = self.wrappers.setdefault(name, {})
                    changed = changed or not verdict.params.keys() <= roles.keys()
                    roles |= {**verdict.params, **roles}
            if not changed:
                return

    # -- findings ----------------------------------------------------------------------------------------------------

    def findings(self, model: FileModel) -> list[Finding]:
        """The findings of one file."""
        path, documentation = model.path, docstring_nodes(model.nodes)
        found: list[Finding] = []
        callees = {id(node.func) for node in model.calls}
        for node in model.nodes:
            if isinstance(node, ast.Name | ast.Attribute) and (node.id if isinstance(node, ast.Name) else node.attr) in ENGINE_API:
                found.append(Finding(f"{path}:{node.lineno}", "the Docker Engine API is used"))
            elif isinstance(node, ast.alias) and node.name.split(".")[-1] in ENGINE_API:
                found.append(Finding(f"{path}:{getattr(node, 'lineno', 1)}", "the Docker Engine API is imported"))
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in documentation and SOCKET.search(node.value):
                found.append(Finding(f"{path}:{node.lineno}", "the Docker socket is named"))
            elif self.imports_ctypes(model, node):
                found.append(ctypes_finding(path, node))
            elif (builtin := self.dynamic_code(model, node)) is not None:
                what = "called" if id(node) in callees else "used as a value"
                found.append(Finding(f"{path}:{getattr(node, 'lineno', 1)}", f"{builtin} is {what}: it runs code the check cannot follow"))
            elif isinstance(node, ast.Call) and self.runtime_import(model, node) == set():
                found.append(Finding(f"{path}:{node.lineno}", "a module is imported by a computed name at run time, so its process starts cannot be followed"))
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) >= 2:
                computed = not (isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str))
                if computed and any(self.process_target(q) for q in self.qualify(model, node.args[0])):
                    found.append(Finding(f"{path}:{node.lineno}", "getattr reads a process-starting module by a computed name"))
                elif id(node) not in callees and self.escapes(model, node):
                    found.append(Finding(f"{path}:{node.lineno}", ESCAPED))
            elif isinstance(node, ast.Name | ast.Attribute | ast.Call) and id(node) not in callees and self.escapes(model, node):
                found.append(Finding(f"{path}:{node.lineno}", ESCAPED))
        for binding in (binding for name in DIVISION for bindings in model.bound.get(name, {}).values() for binding in bindings):
            found.append(Finding(f"{path}:{getattr(binding, 'lineno', 1)}", "a class defines division, which the check reads as a path join"))
        for node in model.calls:
            # Any call given the docker program as a literal (a lookup such as ``shutil.which("docker")`` included) is a finding too.
            if any(
                isinstance(argument, ast.Constant) and isinstance(argument.value, str) and PROGRAM_PATH.match(argument.value)
                for argument in [*node.args[:2], *(keyword.value for keyword in node.keywords)]
            ):
                found.append(Finding(f"{path}:{node.lineno}", "a call is given the docker program"))
        for node, qualified, verdict in self.starts(model):
            if verdict.level == DOCKER:
                found.append(Finding(f"{path}:{node.lineno}", "a call starts the docker program"))
            elif verdict.level in (UNPROVED, PARAM) and not self.is_wrapper_site(model, node, verdict):
                found.append(Finding(f"{path}:{node.lineno}", f"a process start ({qualified}) whose program the check cannot prove is not Docker"))
        starting = {finding.location for finding in found if finding.problem == "a call starts the docker program"}
        found = [finding for finding in found if not (finding.problem == "a call is given the docker program" and finding.location in starting)]
        return sorted(set(found), key=lambda finding: (int(finding.location.rsplit(":", 1)[1]), finding.problem))

    def dynamic_code(self, model: FileModel, node: ast.AST) -> str | None:
        """The builtin that runs code or imports a module (``DYNAMIC_CODE``) a node names, by itself or through the builtins module. A literal
        ``__import__`` call is followed like an import statement."""
        if isinstance(node, ast.ImportFrom):
            return next((alias.name for alias in node.names if alias.name in DYNAMIC_CODE), None) if node.module == "builtins" and not node.level else None
        if isinstance(node, ast.Name):
            named = {node.id} & DYNAMIC_CODE if isinstance(node.ctx, ast.Load) and model.is_builtin(node) else set()
        elif isinstance(node, ast.Attribute | ast.Call):
            named = {name.removeprefix("builtins.") for name in self.qualify(model, node) if name.startswith("builtins.")} & DYNAMIC_CODE
        else:
            return None
        parent = model.parent.get(id(node))
        if isinstance(parent, ast.Call) and parent.func is node and self.runtime_import(model, parent):
            named.discard("__import__")
        return min(named, default=None)

    def imports_ctypes(self, model: FileModel, node: ast.AST) -> bool:
        """Whether a node imports ctypes or a module inside it, in any form."""
        if isinstance(node, ast.Import):
            names = {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            names = {str(node.module or "")}
        else:
            names = (self.runtime_import(model, node) if isinstance(node, ast.Call) else None) or set()
        return any(name.split(".")[0] == "ctypes" for name in names)

    def escapes(self, model: FileModel, node: ast.Name | ast.Attribute | ast.Call) -> bool:
        """A process-starting function or module referenced other than as a direct call or as the base of an attribute read."""
        parent = model.parent.get(id(node))
        if isinstance(parent, ast.Attribute) and parent.value is node:  # subprocess.run(...) or os.environ: the attribute itself is judged
            return any(self.role_of(name) is not None for name in self.qualify(model, node))
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            return False
        if isinstance(parent, ast.Call) and isinstance(parent.func, ast.Name) and parent.func.id == "getattr" and parent.args and parent.args[0] is node:
            return False  # judged at the getattr call
        if isinstance(parent, ast.Expr):
            return False  # a run-time import whose result is not used
        given = MIXED_MODULES if isinstance(parent, ast.Call | ast.keyword) else set()
        return any(self.process_target(name) for name in self.qualify(model, node) - given)

    def is_wrapper_site(self, model: FileModel, node: ast.Call, verdict: Verdict) -> bool:
        """True when a start depends only on parameters that the search registered in the same roles, so that each call of the wrapper is judged."""
        name = self.wrapper_name(model, node)
        return verdict.level == PARAM and name is not None and verdict.params.items() <= self.wrappers.get(name, {}).items()


def shell_findings(path: str, text: str) -> list[Finding]:
    """Non-comment lines of a shell file that run docker or docker-compose, also through a variable that holds the program."""
    assignment = re.compile(r"^\s*(?:export\s+|readonly\s+|local\s+)?([A-Za-z_]\w*)=[\"']?(?:\S*/)?docker(?:-compose)?[\"']?\s*$")
    held = {match.group(1) for line in text.splitlines() if (match := assignment.match(line))}
    findings = []
    for number, line in enumerate(text.splitlines(), 1):
        code = line.strip()
        if not code or code.startswith("#"):
            continue
        by_variable = any(re.search(SHELL_PREFIX + r"[\"']?\$\{?" + re.escape(name) + r"\}?[\"']?(?:\s|$)", code) for name in held)
        if SHELL_COMMAND.search(code) or by_variable:
            findings.append(Finding(f"{path}:{number}", "a shell line runs docker"))
        elif re.search(SHELL_PREFIX + r"eval(?:\s|$)", code):
            findings.append(Finding(f"{path}:{number}", "a shell line runs eval, whose command the check cannot read"))
    return findings


def ctypes_finding(path: str, node: ast.AST) -> Finding:
    return Finding(f"{path}:{getattr(node, 'lineno', 1)}", "ctypes is imported. It can call the C library's process functions")


def parse(root: Path, paths: list[str], refused: list[Finding] | None = None) -> dict[str, FileModel]:
    """Parse the Python files among the paths. A file that Python cannot read or parse has no model; ``refused`` receives a finding for it."""
    models = {}
    for relative in paths:
        if relative.endswith(".py") and (root / relative).is_file():
            try:
                models[relative] = FileModel(relative, source_tree((root / relative).read_bytes(), relative))
            except UnreadableSource as error:
                if refused is not None:
                    refused.append(Finding(f"{relative}:{error.line}", f"the module {error.problem}, so the check cannot judge it"))
    return models


def sha256_file(path: Path) -> str:
    """The SHA-256 of a file's bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Imports:
    """The repository Python modules each file imports, resolved to their files. A file without a model is parsed once."""

    def __init__(self, models: dict[str, FileModel], root: Path) -> None:
        self.models, self.root = dict(models), root
        self.checker = Checker(self.models)
        self.direct: dict[str, set[str]] = {}
        self.hashes: dict[str, str] = {}

    def imported(self, relative: str) -> set[str]:
        """The repository modules one file imports directly, whether or not they parse, and the package files with code that run before them."""
        if relative not in self.direct:
            model = self.models.get(relative) or parse(self.root, [relative]).get(relative)
            names = {*model.import_targets, *model.star_modules} if model is not None else set()
            if model is not None:
                names |= {name for call in model.calls for name in self.checker.runtime_import(model, call) or ()}
            found = {path for name in names if (path := self.module_file(name)) is not None}
            packages = {parent / "__init__.py" for path in {relative, *found} for parent in Path(path).parents}
            found |= {str(path) for path in packages if (self.root / path).is_file() and (self.root / path).stat().st_size}
            self.direct[relative] = found - {relative}
        return self.direct[relative]

    def module_file(self, name: str) -> str | None:
        """The repository file of the longest part of an imported name that is a module."""
        parts = name.split(".")
        for size in range(len(parts), 0, -1):
            base = Path(*parts[:size])
            path = next((candidate for candidate in (f"{base}.py", f"{base}/__init__.py") if (self.root / candidate).is_file()), None)
            if path is not None:
                return path
        return None

    def digest(self, relative: str) -> str:
        """The SHA-256 of a module that imports no repository module, else of the names and hashes of it and of every module it reaches."""
        reached, waiting = {relative}, [relative]
        while waiting:
            new = self.imported(waiting.pop()) - reached
            reached |= new
            waiting += new
        for path in reached - self.hashes.keys():
            self.hashes[path] = sha256_file(self.root / path)
        if reached == {relative}:
            return self.hashes[relative]
        return hashlib.sha256("".join(f"{path} {self.hashes[path]}\n" for path in sorted(reached)).encode()).hexdigest()

    def dependencies(self, relative: str) -> dict[str, str]:
        """The modules a file imports directly, each with one hash of everything it brings in, so a change behind an unchanged import is a change too.

        Each digest is written ``sha256:<hex>``: a bare digest beside a module path that contains ``api`` reads as an API key to the secret scan."""
        return {path: "sha256:" + self.digest(path) for path in sorted(self.imported(relative))}


def site_entry(models: dict[str, FileModel], relative: str, root: Path, line: int, problem: str, occurrences: int, reason: str) -> dict[str, object]:
    """A reviewed-site entry for the current source (used by the coordinating agent to write ``REVIEWED``)."""
    code = source_lines(source_text((root / relative).read_bytes()))[line - 1].strip()
    return {
        "path": relative,
        "line": line,
        "code_sha256": hashlib.sha256(code.encode()).hexdigest(),
        "problem": problem,
        "occurrences": occurrences,
        "file_sha256": sha256_file(root / relative),
        "dependencies": Imports(models, root).dependencies(relative),
        "reason": reason,
    }


# How many recent versions of a file rebind searches for the reviewed copy.
HISTORY_VERSIONS = 200


def code_lines(text: str, code_sha: str) -> list[int]:
    """The 1-based lines of a text whose stripped content has the given SHA-256."""
    return [number for number, line in enumerate(source_lines(text), 1) if hashlib.sha256(line.strip().encode()).hexdigest() == code_sha]


def reviewed_text(root: Path, relative: str, file_sha: str) -> str | None:
    """The reviewed version of a file: the working copy, the staged copy or the HEAD copy whose SHA-256 is the entry's file hash."""
    if sha256_file(root / relative) == file_sha:
        return source_text((root / relative).read_bytes())
    revisions = [":", "HEAD:"]
    # After a rebase or a commit the reviewed copy is often only in history: look through the file's recent versions on any ref.
    listed = run_command("git", ["log", "--all", "--format=%H", f"-n{HISTORY_VERSIONS}", "--", relative], cwd=root, timeout=60)
    if listed.returncode == 0:
        revisions += [f"{commit}:" for commit in listed.stdout.split()]
    for revision in revisions:
        shown = run_command("git", ["show", f"{revision}{relative}"], cwd=root, timeout=60, errors="surrogateescape", keep_newlines=True)
        data = shown.stdout.encode(errors="surrogateescape")
        if shown.returncode == 0 and hashlib.sha256(data).hexdigest() == file_sha:
            return source_text(data)
    return None


def rebound_line(root: Path, entry: dict[str, object], text: str) -> tuple[int | None, str]:
    """The current line of an entry's reviewed code and, when there is none, why: the line keeps its ordinal among identical lines.

    Without the reviewed copy (work tree, index or recent history) nothing is certain, so the entry fails."""
    old = int(str(entry["line"]))
    code_sha = str(entry["code_sha256"])
    hits = code_lines(text, code_sha)
    if not hits:
        return None, "the reviewed line no longer exists"
    reviewed = reviewed_text(root, str(entry["path"]), str(entry["file_sha256"]))
    if reviewed is None:
        # Without the reviewed copy the ordinal cannot be verified, so an edited duplicate could be mistaken for its twin: fail closed.
        return None, f"the reviewed copy (file hash) is not in the work tree, index or the file's last {HISTORY_VERSIONS} versions. Review the line again"
    old_hits = code_lines(reviewed, code_sha)
    if old not in old_hits:
        return None, f"the reviewed line is ambiguous: line {old} of the reviewed copy is not the reviewed code"
    if len(old_hits) != len(hits):
        return None, f"the reviewed line is ambiguous: {len(old_hits)} identical lines were reviewed and {len(hits)} match now"
    return hits[old_hits.index(old)], ""


def digests(value: object) -> dict[str, str]:
    """An entry's dependency hashes as a typed mapping."""
    return {str(name): str(digest) for name, digest in value.items()} if isinstance(value, dict) else {}


def rebind(root: Path, reviewed_file: Path) -> tuple[list[str], list[str]]:
    """Refresh every entry's file hash, dependencies and line pointer; the changes made, or the failures and no write.

    A pointer moves only to a line whose stripped text has the entry's code hash, keeping its ordinal among identical lines. The other
    fields are never changed, and no entry is added or removed. The file is replaced in one rename, and only when something changed."""
    raw = reviewed_file.read_text()
    document = json.loads(raw)
    sites: list[dict[str, object]] = document["sites"]
    models = parse(root, sorted({str(entry["path"]) for entry in sites}))
    imports = Imports(models, root)
    changes: list[str] = []
    failures: list[str] = []
    updated = []
    for entry in sites:
        relative, old = str(entry["path"]), entry["line"]
        if relative not in models:
            failures.append(f"{relative}:{old}: the file is missing or does not parse")
            updated.append(entry)
            continue
        text = source_text((root / relative).read_bytes())
        line, problem = rebound_line(root, entry, text)
        if line is None:
            failures.append(f"{relative}:{old}: {problem}")
            updated.append(entry)
            continue
        new = {**entry, "line": line, "file_sha256": sha256_file(root / relative), "dependencies": imports.dependencies(relative)}
        if line != old:
            changes.append(f"moved {relative}: line {old} -> {line}")
        if new["file_sha256"] != entry["file_sha256"]:
            changes.append(f"file hash {relative}: {str(entry['file_sha256'])[:12]} -> {str(new['file_sha256'])[:12]}")
        before, after = digests(entry["dependencies"]), digests(new["dependencies"])
        for name in sorted({*before, *after}):
            if before.get(name) != after.get(name):
                was, now = (str(value).removeprefix("sha256:")[:12] if value else "absent" for value in (before.get(name), after.get(name)))
                changes.append(f"dependency {relative}: {name} {was} -> {now}")
        updated.append(new)
    for entry in updated:
        if failures:
            break
        lines = source_lines(source_text((root / str(entry["path"])).read_bytes()))
        number = int(str(entry["line"]))
        if not (0 < number <= len(lines) and hashlib.sha256(lines[number - 1].strip().encode()).hexdigest() == entry["code_sha256"]):
            failures.append(f"{entry['path']}:{number}: the pointer does not name the reviewed code after the rebind")
    if failures or not changes:
        return changes if not failures else [], failures
    indent = 2 if raw.startswith('{\n  "') else 1
    temporary = reviewed_file.with_name(reviewed_file.name + ".rebind")
    temporary.write_text(json.dumps({**document, "sites": updated}, indent=indent, ensure_ascii=False) + ("\n" if raw.endswith("\n") else ""))
    temporary.replace(reviewed_file)
    return changes, []


def reviewed_findings(entries: list[dict[str, object]], found: list[Finding], imports: Imports, relative: str, root: Path) -> list[Finding]:
    """The findings left after the reviewed entries of one file: an entry clears its findings only while the file, its imported modules,
    its finding class and its occurrence count are exactly as reviewed; an entry that does not match is a finding itself."""
    lines = source_lines(source_text((root / relative).read_bytes()))
    left = list(found)
    for entry in entries:
        code_sha = str(entry["code_sha256"])
        hits = [
            finding
            for finding in left
            if str(entry.get("problem", "")) in finding.problem
            and any(kind in finding.problem for kind in REVIEWABLE)
            and hashlib.sha256(lines[int(finding.location.rsplit(":", 1)[1]) - 1].strip().encode()).hexdigest() == code_sha
        ]
        current = entry.get("file_sha256") == sha256_file(root / relative) and entry.get("dependencies") == imports.dependencies(relative)
        if current and len(hits) == int(str(entry.get("occurrences", 0))) and hits:
            left = [finding for finding in left if finding not in hits]
        else:
            left.append(
                Finding(
                    f"{relative}:{entry.get('line', 1)}",
                    f"a reviewed entry in {REVIEWED} does not match the reviewed code (file, imports or count). Review it again",
                )
            )
    return left


def check(paths: list[str], root: Path, reviewed_file: Path | None = None) -> list[Finding]:
    """Every finding in the named files, relative to the repository root. Wrappers are discovered over every tracked file as well, so a
    named file's call of a wrapper defined elsewhere is judged by its arguments. A module that Python cannot read or parse could define a wrapper, so it is a
    finding, named or not. The exempt files are checked for a ctypes import only. Each named path, relative, absolute or with "." or ".." parts, is first made
    relative to the root, so the same file meets the same rules whatever form names it."""
    selected = [str((root / name).resolve().relative_to(root.resolve())) for name in paths]
    named = [relative for relative in selected if relative not in EXEMPT and (root / relative).is_file()]
    findings: list[Finding] = []
    exempt = Checker(parse(root, [relative for relative in selected if relative in EXEMPT], findings))
    for relative, model in exempt.models.items():
        findings += [ctypes_finding(relative, node) for node in model.nodes if exempt.imports_ctypes(model, node)]
    everything = sorted({*named, *(name for name in tracked_files(root) if name.endswith(".py") and name not in EXEMPT)})
    models = parse(root, everything, findings)
    checker = Checker(models)
    checker.discover_wrappers()
    imports = Imports(models, root)
    source = reviewed_file or root / REVIEWED
    reviewed = json.loads(source.read_text())["sites"] if source.is_file() else []
    for relative in named:
        if relative in models:
            entries = [entry for entry in reviewed if entry["path"] == relative]
            findings += reviewed_findings(entries, checker.findings(models[relative]), imports, relative, root)
        elif relative.endswith(".sh"):
            findings += shell_findings(relative, (root / relative).read_text(errors="replace"))
    return findings


def tracked_files(root: Path) -> list[str]:
    """The Python and shell files Git tracks or would track. A list that Git cannot give is an error, not an empty one."""
    result = run_command("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py", "*.sh"], cwd=root, timeout=60, check=True)
    return [name for name in result.stdout.split("\0") if name]


def main(argv: list[str] | None = None) -> int:
    """Check the named files, or every tracked Python and shell file; print each finding and exit 1 when there is one. ``rebind`` refreshes
    the reviewed entries instead, prints every change and exits 1, writing nothing, when an entry's reviewed line is gone or ambiguous."""
    arguments = sys.argv[1:] if argv is None else argv
    root = Path(__file__).resolve().parents[2]
    if arguments == ["rebind"]:
        changes, failures = rebind(root, root / REVIEWED)
        for failure in failures:
            sys.stderr.write(f"{failure}\n")
        if failures:
            sys.stderr.write(f"docker-calls rebind: {len(failures)} entries need a new review. Nothing was written to {REVIEWED}\n")
            return 1
        for change in changes:
            sys.stdout.write(f"{change}\n")
        sys.stdout.write(f"docker-calls rebind: {len(changes)} changes written to {REVIEWED}\n" if changes else "docker-calls rebind: no change\n")
        return 0
    findings = check(arguments or tracked_files(root), root)
    for finding in findings:
        sys.stderr.write(f"{finding.location}: {finding.problem}; {FIX}\n")
    if not findings:
        sys.stdout.write("docker-calls: no Docker call outside the launcher\n")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
