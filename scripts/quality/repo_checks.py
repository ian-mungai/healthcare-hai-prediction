"""Repository checks run by pre-commit and CI.

Run from the repository root: ``.venv/bin/python -m scripts.quality.repo_checks <check> [paths ...]``. Each finding names the file and line (a JSON finding
of task-ids names the path of the object when its line cannot be known), the rule, how to fix it and what to do when the rule seems wrong; any finding
exits 1. A check that cannot run raises and exits non-zero, so it fails closed. There are no bypasses. Markers the checks look for are assembled from
fragments, so this file does not flag itself. The rules are the check functions below.
"""

from __future__ import annotations

import argparse
import ast
import bisect
import configparser
import datetime
import fnmatch
import functools
import hashlib
import importlib
import io
import json
import ntpath
import os
import posixpath
import re
import shlex
import sys
import tempfile
import tokenize
import tomllib
import unicodedata
import urllib.parse
from collections import deque
from collections.abc import Callable, Mapping, Sequence, Set
from dataclasses import dataclass, fields
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

from markdown_it import MarkdownIt
from markdown_it.common import html_re
from markdown_it.rules_inline import StateInline
from markdown_it.rules_inline import backtick as backtick_rule
from markdown_it.rules_inline import html_inline as html_inline_rule
from markdown_it.rules_inline import image as image_rule
from markdown_it.rules_inline import newline as newline_rule
from markdown_it.token import Token

from scripts.infrastructure.secret_metadata_structure import string_end
from scripts.process import run_command
from scripts.quality import docker_calls, document_paths, python_version
from scripts.quality.markdown_links import check_links, front_matter_length
from scripts.quality.scan_secrets import scan_environment
from scripts.quality.source_reads import UnreadableSource, source_tree

POLICY = "scripts/quality/repo_checks.py"
ASK = "if the rule seems wrong here, stop and ask the repository owner. There are no bypasses (no SKIP= or --no-verify)"

CREDENTIAL_NAMES = (
    "*.tfstate",
    "*.tfstate.backup",
    "*.tfstate.*.backup",
    "*.tfplan",
    "*.tfplan.json",
    "*.tfvars",
    "*.tfvars.json",
    "crash.log",
    "crash.*.log",
    "*.pem",
    "*.key",
    "*.p12",
    "*.pfx",
    "id_rsa",
    "id_ecdsa",
    "id_ed25519",
    "credentials",
)
DATA_EXTENSIONS = {".csv", ".tsv", ".parquet", ".xlsx", ".xls", ".jsonl", ".ndjson", ".avro", ".db", ".sqlite"}
# Folders declared for data files: synthetic test fixtures and the reviewed dbt seeds (which include the formula recipes of the feature
# phase), which hold file labels and checksums from the S3 manifests and rule definitions, never source data values.
DATA_FOLDERS = ("tests/fixtures/", "dbt/seeds/")
# The one bootstrap seed folder (owner, Nov 12 2026): public publisher captures that no host can fetch, stored through Git LFS for a run in an
# empty environment. Only the data-files rule admits data there; the Markdown checks still read its documents.
SEED_FOLDER = "config/acquisition/bootstrap_seed/"
DATA_FILES = ("config/lakehouse/identity_classification.csv",)
MAX_BYTES = 5 * 1024 * 1024

NOQA = re.compile(r"#\s*" + "no" + r"qa\b(?::\s*(?P<codes>[A-Z]+\d+(?:\s*,\s*[A-Z]+\d+)*))?(?P<rest>.*)", re.IGNORECASE)
OTHER_SUPPRESSIONS = re.compile("|".join([r"#\s*type:\s*" + "ignore", "eslint" + "-disable", "@ts-" + "ignore", "@ts-" + "expect-error"]))
APPROVED_SUPPRESSIONS = {"S603": "scripts/process.py"}  # Rule code: the one file allowed to carry it.
REASON = re.compile(r"^\s+-\s+\S")
LAUNCHER = "scripts/process.py"
HAI_FOLDER = "services/hai/"
HAI_SUPERVISOR = "services/hai/task_step.py"
HAI_SUPERVISOR_FILES = {HAI_SUPERVISOR, "services/hai/deadline_run.py"}
# The process starts of services/hai are the ones scripts/quality/docker_calls.py knows (``docker_calls.PROCESS``, by module), and the ones it does not
# follow because they start no new program or start this one again: the copies of this process (fork, forkpty), the module that os wraps (posix) and the
# process pool. ``asyncio.loop`` holds the methods of a running event loop.
HAI_START_NAMES: dict[str, frozenset[str]] = {
    module: frozenset(name for owner, name in docker_calls.PROCESS if owner == module) for module, _ in docker_calls.PROCESS
}
HAI_START_NAMES = {
    **HAI_START_NAMES,
    "os": HAI_START_NAMES["os"] | {"fork", "forkpty"},
    "posix": HAI_START_NAMES["os"] | {"fork", "forkpty"},
    "pty": HAI_START_NAMES["pty"] | {"fork"},
    "concurrent.futures": frozenset({"Process" + "PoolExecutor"}),
}
# Names that start a child on any object: the event loop module's starts, also through asyncio.subprocess, and the methods of a running event loop.
HAI_START_METHODS = HAI_START_NAMES["asyncio"] | HAI_START_NAMES["asyncio.loop"]
# The modules a file of services/hai may not import, or load by name, at all: the process modules of docker_calls (the standard process module, the
# pseudo-terminal module, the event loop's process module and the repository launcher), the multiprocessing module and the process pool module.
HAI_IMPORT_REFUSED = frozenset({*docker_calls.PROCESS_MODULES, "multi" + "processing", "concurrent.futures.process"})
# The modules a file of services/hai may not load by name: those, and the modules whose start names it reads.
HAI_LOAD_REFUSED = HAI_IMPORT_REFUSED | {module for module in HAI_START_NAMES if module != "asyncio.loop"}
HAI_LOADERS = {"import_module", "__import__"}
PROCESS_MODULE_NAME = "sub" + "process"
# A change of folder in a shell line, with its folder: ``cd scripts``, ``pushd "services/app"``.
FOLDER_CHANGE = re.compile(r"(?<![\w.-])(?:cd|pushd)\s+(['\"]?)([\w./-]+)\1")
SUBPROCESS_IMPORT = re.compile(r"^\s*(?:import\s+" + "sub" + r"process\b|from\s+" + "sub" + r"process\s+import\b)", re.MULTILINE)

RUFF_SELECT = {"E", "F", "I", "B", "UP", "S", "SIM", "T20"}
RUFF_LINE_LENGTH = 160
RUFF_LOOSENING_KEYS = {"ignore", "extend-ignore", "per-file-ignores", "extend-per-file-ignores", "exclude", "extend-exclude"}
MYPY_FLAGS = ("--check-untyped-defs", "--disallow-untyped-defs")
MYPY_LOOSENING_KEYS = {"ignore_errors", "ignore_missing_imports", "follow_imports", "disable_error_code", "allow_untyped_defs", "allow_incomplete_defs"}
TEMPORARY_LIST = "config/quality/temporary_code.json"
TEMPORARY_RULE = "the bundle's git_and_ci rules: main never imports, calls or reads temporary code"
CI_SCRIPT = "scripts/run_ci.sh"
CI_GROUP_FILES = "scripts/ci/groups"

ENV_READ = re.compile(r"""(?:os\.environ(?:\.get)?\s*[\[(]\s*|os\.getenv\s*\(\s*)["']([A-Z][A-Z0-9_]*)["']""")
ENV_EXAMPLE_NAME = re.compile(r"^\s*#?\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=", re.MULTILINE)
ENV_LIST = "config/quality/env_names.json"
ENV_CATEGORIES = ("test", "container", "shell", "tool")
# Test code: a tests folder, test_*.py, *_cases.py, run_*e2e.py runners, and stand-in, fake, fixture, fault and plant modules. The word patterns match whole
# parts of a file or folder name (split at / _ . -), so understanding.py is production code. A module outside this rule that only tests use goes under
# "test_modules" in ENV_LIST.
TEST_CODE = re.compile(
    r"(?:^|/)(?:tests?/|test_[^/]*$|conftest\.py$)"
    r"|_cases\.py$"
    r"|(?:^|/)run_(?:[^/]*_)?e2e\.py$"
    r"|(?:^|[/_.-])(?:stand_?ins?|fakes?|planted)(?:$|[/_.-])"
    r"|(?:^|[/_])fixtures?\.py$|_fixtures?(?:$|[/_.-])"
    r"|(?:^|[/_])plants?\.py$|_faults\.py$"
)
# The job configs of the launcher (the paths of orchestration/ecs_preflight.py): the only JSON files whose lists declare the variables of a container.
JOB_CONFIGS = ("config/orchestration/ecs_broker_jobs.json", "config/orchestration/direct_jobs.json", "config/orchestration/host_jobs.json")
# Where Terraform, the job templates and the launcher configs set the variables of a container.
CONTAINER_SETTERS = re.compile(r"(?:infra/|config/orchestration/|data_contracts/orchestration/|services/|docker-compose[^/]*$)")
SCRIPT_SUFFIXES = {".py", ".sh", ".js", ".mjs", ".ts"}
FLAG = re.compile(r"""add_argument\(\s*["'](--[\w-]+)["']""")
CLEANUP_ALLOWLIST = ".cleanup_allowlist"
CLEANUP_RULE = f"{POLICY}: removed and unused code"
# The collectors' code-version records list the code hashes of stored captures; the file path of each fingerprint is history, like the changelog.
CODE_VERSION_RECORDS = re.compile(r"config/acquisition/[^/]*_code_versions\.json")
REMOVED_KINDS = ["script", "flag", "env", "python", "config", "terraform", "dbt", "airflow", "dependency"]
UNUSED_KINDS = ["unused-code", "unused-dependencies", "orphan", "terraform-unused", "docs-path"]
CODE_SUFFIXES = {".py", ".sh", ".js", ".mjs", ".ts", ".sql", ".tf", ".yaml", ".yml", ".toml", ".json", ".ini", ".cfg", ".j2", ".jinja"}
CODE_NAMES = {"Dockerfile", "Makefile", ".env.example"}
CONFIG_SUFFIXES = {".yaml", ".yml", ".toml", ".json", ".ini", ".cfg"}
TERRAFORM_SUFFIXES = {".tf", ".hcl", ".tfvars"}
PY_DEFINITION = re.compile(r"^[ \t]*(?:async[ \t]+def|def|class)[ \t]+([A-Za-z_]\w*)", re.MULTILINE)
PY_TOP_LEVEL = re.compile(r"^(?:async[ \t]+def|def|class)[ \t]+([A-Za-z_]\w*)", re.MULTILINE)
PY_ASSIGNED = re.compile(r"^[ \t]*([A-Za-z_]\w*)[ \t]*(?::[^=\n]*)?=(?!=)", re.MULTILINE)
# Environment variables a shell script, workflow or rendered template still uses: $NAME, ${NAME}, vars.NAME, secrets.NAME, env.NAME.
ENV_USE = re.compile(r"\$\{?([A-Z][A-Z0-9_]*)\b|\b(?:vars|secrets|env)\.([A-Z][A-Z0-9_]*)\b")
CONFIG_KEY = re.compile(r"""^\s*(?:-\s+)?["']?([A-Za-z_][\w-]*)["']?\s*[:=](?!:)""")
TF_NESTED_BLOCK = re.compile(r"^\s*([A-Za-z_][\w-]*)\s*\{")
SCHEMA_ID = re.compile(r'"\$id"\s*:\s*"([^"]+)"')
TASK_IDS_RULE = f"{POLICY}: a task ID beside a shipped DAG names a task the DAG has"
TASK_KEY = re.compile(r'"task_id"\s*:\s*"')
# Removed Airflow task IDs. The declaration is the inventory (``removed_task_ids``): the file that Airflow's own load of the DAGs writes. A reference is read
# only in a closed place, each with its own parser: Markdown code spans and blocks, YAML and JSON values under a task key, and command arguments.
TASK_INVENTORY = "config/quality/airflow_task_ids.json"
TASK_KEYS = {"task_id", "task_ids", "tasks"}
TASK_FLAGS = {"--task-id", "--task_id"}
SHELL_DEPTH = 16
OPERAND_DEPTH = 8
SHELL_LANGUAGES = {"", "sh", "bash", "shell", "zsh", "console", "shell-session", "terminal"}
SHELL_SUFFIXES = {".sh", ".bash", ".zsh"}
# The shells whose ``-c`` option runs their first operand as shell text (``executed_texts``).
SHELLS = {"sh", "bash", "zsh", "dash", "ksh"}
# The characters that end a word of shell text: bash's metacharacters (bash manual, Definitions: space, tab, newline, |, &, ;, (, ), < and >). Any other
# character, a carriage return, form feed or vertical tab too, belongs to the word, as bash reads it.
SHELL_METACHARACTERS = " \t\n|&;()<>"
# The characters that separate the words of an ``env -S`` text, as GNU env splits it (coreutils manual, env invocation, -S): space, tab, newline, carriage
# return, form feed and vertical tab.
SPLIT_SEPARATORS = " \t\n\r\f\v"
# One step through an ``env -S`` text: a run of separators, or a word (group 1) of characters that are no separator and whole single- or double-quoted
# parts, which keep their separators.
SPLIT_TOKEN = re.compile(f"[{re.escape(SPLIT_SEPARATORS)}]+|((?:[^'\"{re.escape(SPLIT_SEPARATORS)}]|'[^']*'|\"[^\"]*\")+)")
# The parts of one word of an ``env -S`` text: a single-quoted part, a double-quoted part (each without its quotes) or a run of other characters.
SPLIT_PART = re.compile("'([^']*)'|\"([^\"]*)\"|([^'\"]+)")
# The option kinds of an option table (``option_table``): a flag; an option that takes a value, attached (``-uNAME``, ``--user=NAME``) or as the next word;
# one whose value is only ever attached (``-i[R]`` of xargs, ``--preserve-env[=LIST]`` of sudo); one whose value is attached or the next word and that
# takes none when no word follows (``sudo -h``: alone it is ``--help``, ``-h host`` names a host); and ``env -S``, whose value is split into words that are
# read in its place.
OPTION_FLAG, OPTION_VALUE, OPTION_ATTACHED, OPTION_OPTIONAL, OPTION_SPLIT = "flag", "value", "attached", "optional", "split"
# The role of each word of the argument vector of one command as ``command_words`` rewrites it: the words before a command word (variable assignments,
# reserved words), a command word, an option of a wrapper, the value of one given as its own word, an operand of a wrapper or a runner before the command it
# runs, and an argument of the command that runs. Only the command word and the arguments of the command that runs are read for a task option
# (``program_words``).
ROLE_HEAD, ROLE_COMMAND, ROLE_OPTION, ROLE_VALUE, ROLE_OPERAND, ROLE_ARGUMENT = "head", "command", "option", "value", "operand", "argument"
Vector = list[tuple[str, str]]


class Wrapper(NamedTuple):
    """The options of one command that runs a command its arguments name (``read_options``): ``options`` maps each option (``-u``, ``--user``) to its
    kind; ``operands`` is the number of operands before the command word (the duration of ``timeout``); with ``permute`` options may follow operands
    (``su``, ``runuser``); ``numeric`` makes ``-N`` an option (``nice -10``) and ``dash`` makes ``-`` alone one (``env -``, ``su -``)."""

    options: Mapping[str, str]
    operands: int = 0
    permute: bool = False
    numeric: bool = False
    dash: bool = False


def option_table(short: str, long: str = "") -> Mapping[str, str]:
    """The options of one command from its getopt specification: in ``short`` a letter alone is a flag, ``x:`` takes a value, ``x::`` takes one only
    attached, ``x?`` takes one attached or as the next word when one follows and ``x!`` is split into words; ``long`` holds the long names in the same
    form, separated by spaces."""
    kinds = {"": OPTION_FLAG, ":": OPTION_VALUE, "::": OPTION_ATTACHED, "?": OPTION_OPTIONAL, "!": OPTION_SPLIT}
    table: dict[str, str] = {f"-{letter}": kinds[mark] for letter, mark in re.findall(r"([^:!?])(::|:|\?|!|)", short)}
    for name in long.split():
        bare = name.rstrip(":!?")
        table[f"--{bare}"] = kinds[name[len(bare) :]]
    return MappingProxyType(table)


LOGIN_SHORT = "c:fg:G:lmpPs:hVw:"
LOGIN_LONG = "command: session-command: fast group: supp-group: login preserve-environment pty shell: help version whitelist-environment:"
# Every command that runs the command its own arguments name, each with every option it has (GNU coreutils, sudo, util-linux, GNU findutils and the BSD
# commands of the same name together), read by ``read_options``. An option that is not listed makes the text unreadable: the command that runs is not known.
WRAPPER_OPTIONS: Mapping[str, Wrapper] = MappingProxyType(
    {
        "sudo": Wrapper(
            option_table(
                "Aa:BbC:c:D:Eeg:Hh?iKklNnPp:R:r:SsT:t:U:u:Vv",
                "askpass auth-type: background bell close-from: chdir: chroot: login-class: preserve-env:: edit group: set-home help host: login"
                " remove-timestamp reset-timestamp list non-interactive no-update preserve-groups prompt: role: stdin shell type: command-timeout:"
                " other-user: user: version validate",
            )
        ),
        "env": Wrapper(
            option_table(
                "0a:C:iL:P:S!U:u:v",
                "ignore-environment null unset: chdir: split-string! debug default-signal:: ignore-signal:: block-signal:: list-signal-handling argv0:"
                " help version",
            ),
            dash=True,
        ),
        "exec": Wrapper(option_table("a:cl")),
        "command": Wrapper(option_table("pvV")),
        "nohup": Wrapper(option_table("", "help version")),
        "time": Wrapper(option_table("af:hlo:pqvV", "append format: output: portability quiet verbose help version")),
        "nice": Wrapper(option_table("n:", "adjustment: help version"), numeric=True),
        "timeout": Wrapper(option_table("fk:ps:v", "foreground kill-after: preserve-status signal: verbose help version"), operands=1),
        "setsid": Wrapper(option_table("cfhVw", "ctty fork wait help version")),
        "stdbuf": Wrapper(option_table("e:i:o:", "error: input: output: help version")),
        "xargs": Wrapper(
            option_table(
                "0a:d:E:e::I:i::J:L:l::n:oP:pR:rS:s:tx",
                "null arg-file: delimiter: eof:: replace:: max-lines:: max-args: open-tty max-procs: interactive no-run-if-empty max-chars: verbose exit"
                " show-limits process-slot-var: help version",
            )
        ),
        "su": Wrapper(option_table(LOGIN_SHORT, LOGIN_LONG), permute=True, dash=True),
        "runuser": Wrapper(option_table(LOGIN_SHORT + "u:", LOGIN_LONG + " user:"), permute=True, dash=True),
    }
)
# The commands of ``WRAPPER_OPTIONS`` whose operands are the command they run; su and runuser are command runners (``login_texts``).
COMMAND_WRAPPERS = frozenset(WRAPPER_OPTIONS) - {"su", "runuser"}
# The words that may stand before the command word of a command: a variable assignment, or a reserved word of the shell grammar.
ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\[[^]]*\])?\+?=")
SHELL_KEYWORDS = {"!", "{", "if", "then", "elif", "else", "do", "while", "until"}
# The option letters of ssh that take the next word as their value.
SSH_VALUES = "BbcDEeFIiJLlmOoPpQRSWw"
# A shell redirection operator: its target (the next word) is a file or a descriptor, never an argument. ``<<`` and ``<<-`` are here documents.
REDIRECTION = re.compile(r"&>>?|[<>]&|>>|>\||<>|<<<|<|>")
# The word that bash reads as the descriptor of the redirection glued after it: an unquoted number or ``{name}``. Before ``&>`` and ``&>>`` none is.
DESCRIPTOR = re.compile(r"[0-9]+|\{[A-Za-z_][A-Za-z0-9_]*\}")
ANSI_C_ESCAPES = {
    "a": "\a",
    "b": "\b",
    "e": "\x1b",
    "E": "\x1b",
    "f": "\f",
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "v": "\v",
    "\\": "\\",
    "'": "'",
    '"': '"',
    "?": "?",
}
ANSI_C_NUMBER = re.compile(r"([0-7]{1,3})|x([0-9A-Fa-f]{1,2})|u([0-9A-Fa-f]{1,4})|U([0-9A-Fa-f]{1,8})|c(.)", re.DOTALL)
STRUCTURED_PLACES = ("config/", "dags/", "airflow_plugins/")
SHELL_SHEBANG = re.compile(r"#!\s*(?:/usr/bin/env\s+)?\S*\b(?:bash|zsh|sh)\b")
References = dict[str, list[int]]
REFERENCE_PARSER = MarkdownIt("commonmark").enable("table")
TASK_LITERAL_RULE = f"{POLICY}: a task_id argument in a DAG or plugin file is one plain ASCII string literal"
TASK_LITERAL_FOLDERS = ("dags/", "airflow_plugins/")
PLAIN_TASK_ID = re.compile(r"""(?:"[A-Za-z0-9_.-]+"|'[A-Za-z0-9_.-]+')""")
GROUPED_M = re.compile(r"-[A-Za-z]*m")
ELLIPSIS_MODULE = re.compile(r"(-[A-Za-z]*m\s*)(?:([\"'`])[\w.]+\.\.\.\2|[\w.]+\.\.\.)")
COMMAND_STRING = re.compile(r'"([^"]*)"|\'([^\']*)\'')
COMMAND_MODULES_RULE = f"{POLICY}: a python -m command names a module of this repository that exists"
TF_BLOCK = re.compile(r'^\s*(variable|output|module|resource|data)\s+"([\w-]+)"(?:\s+"([\w-]+)")?', re.MULTILINE)
REQUIREMENT = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*(?:\[[^\]]*\])?\s*(?:[=<>!~;@]|$)")
# Distribution names whose import name differs; any other package imports as its name with dashes as underscores.
MODULE_NAMES = {
    "pyyaml": "yaml",
    "beautifulsoup4": "bs4",
    "scikit-learn": "sklearn",
    "pillow": "PIL",
    "python-dateutil": "dateutil",
    "psycopg2-binary": "psycopg2",
}
VULTURE_CONFIDENCE = 60  # Unused functions, classes and variables; lower levels flag dynamic uses vulture cannot see.
DEPTRY_CODES = {"DEP001", "DEP002", "DEP003"}  # Missing, unused and transitive-only dependencies.
RUNTIME_MAP = "config/quality/dependency_runtimes.json"  # Each runtime's dependency groups, the code it runs and what it provides.
PYPROJECT_REQUIREMENT = re.compile(
    r"""^\s*"([A-Za-z0-9][A-Za-z0-9._-]*)\s*(?:\[[^\]]*\])?\s*[=<>!~;@]"""
)  # A quoted requirement line of a pyproject.toml group.
# Files every repository may hold without another file naming them.
WELL_KNOWN_FILES = {
    "README.md",
    "LICENSE",
    "LICENSE.md",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
    "CODE_OF_CONDUCT.md",
    "AGENTS.md",
    "CLAUDE.md",
    "GEMINI.md",
    "VERSION",
    "requirements.txt",
    "pyproject.toml",
    "uv.lock",
    "package.json",
    "package-lock.json",
    "ruff.toml",
    "setup.cfg",
    "Makefile",
    "Dockerfile",
    "__init__.py",
    "conftest.py",
}


COMMIT_TYPES = ("feat", "fix", "docs", "chore", "refactor", "test", "build", "ci", "perf", "style", "revert")
CONVENTIONAL_SUBJECT = re.compile(rf"(?:{'|'.join(COMMIT_TYPES)})(?:\([a-z0-9._/-]+\))?!?: \S.*")

AI_AGENTS = ("claude", "codex", "grok", "antigravity", "chatgpt", "copilot", "gemini", "cursor", "devin", "aider", "windsurf")
AI_NAMES = re.compile(rf"\b(?:{'|'.join((*AI_AGENTS, 'anthropic', 'openai', 'xai'))})\b", re.IGNORECASE)
AI_CREDIT = re.compile(r"^\s*(?:co-authored-by|co-developed-by|assisted-by|generated-by)\s*:\s*(.*)$", re.IGNORECASE)
AI_GENERATED = re.compile(r"^\s*(?:[🤖✨]\s*)?(?:generated (?:with|by)|written by)\b(.*)$", re.IGNORECASE)
AI_SESSION = re.compile(rf"^\s*(?:{'|'.join(AI_AGENTS)})-session\s*:", re.IGNORECASE)

# Internal plan references: they point at plan and review records that live outside the repository. A finding names the
# form and never echoes the matched text, so the check log holds no message text. Codes need a keyword or brackets, so a
# bare "B1" (hex fragment, CSS class) passes and "S3" is never a code (the storage service). The registry's public source
# families S13 to S16 are not codes either; a bracketed list counts when any of its codes is not public. Hash and snapshot forms
# need their provenance words on the same line, so a downloaded file's hash and a data snapshot ID pass.
PLAN_CODE = r"(?!S3\b)[A-Z]\d{1,2}"
PUBLIC_CODE = r"S(?:3|13|14|15|16)\b"
BRACKET_LIST = rf"[(\[](?=[^)\]]*\b(?!{PUBLIC_CODE})[A-Z]\d{{1,2}}\b)[A-Z]\d{{1,2}}(?:(?:, | to | and )[A-Z]\d{{1,2}})*[)\]]"
ISSUE_ID = r"(?!SHA|MD|RC)[A-Z]{1,4}\d+-\d+"
NUMBER_WORD = r"(?:one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty)"
REVIEW_LINE = r"(?=.*\b(?:re-?check|review(?:s|ed|er|ers|ing)?)\b)"
PATCH_HASH = r"(?:hash|sha-?256|checksum)\W+[0-9a-f]{12,64}\b"
PLAN_REFERENCES = (
    (
        "unit or lane code",
        re.compile(rf"\b(?:[Ll]ane [A-Z]\b|(?i:units?|lanes?|failure modes?|tasks?|slices?|steps?) {PLAN_CODE}\b)"),
    ),
    ("bracketed unit code", re.compile(BRACKET_LIST)),
    ("issue ID", re.compile(rf"\b(?i:refs?|issues?|tickets?|closes|fixes|resolves)\b[ :]+{ISSUE_ID}\b|[(\[]{ISSUE_ID}[)\]]")),
    (
        "review-round name",
        re.compile(
            r"\b(?:re-?check\s+#?\d+|fix\s+round\s+#?\d+|review\s+(?:round\s+\d+|#\d+)|round\s+\d+\s+of\s+(?:the|its|their)\s+review)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "review-round name",
        re.compile(
            rf"^{REVIEW_LINE}.*\b(?:{NUMBER_WORD}\s+(?:review\s+|fix\s+)?rounds?\b(?!\s+(?:trips?|robin|numbers?|values?|figures?|digits?|decimals?|places?))"
            rf"|rounds?\s+{NUMBER_WORD}\b(?!\s+(?:decimals?|digits?|places?|numbers?|values?)))",
            re.IGNORECASE,
        ),
    ),
    (
        "accepted-patch hash",
        re.compile(rf"^(?=.*\b(?:patch|diff)\b)(?=.*\b(?:accepted|reviewed|staged)\b)(?=.*\b{PATCH_HASH}).*$", re.IGNORECASE),
    ),
    (
        "worktree snapshot ID",
        re.compile(r"^(?=.*\bworktrees?\b).*\bsnapshot\s+(?:id\s+)?[0-9a-f]{7,40}\b", re.IGNORECASE),
    ),
    ("review status note", re.compile(r"\bnot\s+independently\s+reviewed\b", re.IGNORECASE)),
)

PRIVACY_RULE = f"{POLICY}: privacy scan"
PRIVACY_FIX = (
    "replace the value with a placeholder or read it from configuration."
    " Examples include ~, $TMPDIR, <name> and example.invalid. Use 111111111111 for a synthetic AWS account."
    " If the value belongs in public files, add an entry to .privacy_allowlist with the reason."
)
ALLOWLIST = ".privacy_allowlist"
# A home path is /home/<name>, /Users/<name> (the macOS Shared folder excepted), C:\Users\<name> or ~<name>/. A name starts with any character that is not a
# delimiter, so a name in any script, an emoji or a no-break space is a name. ASCII white space, path separators, quotes, brackets and the placeholder openers
# < $ { * % are delimiters, so /home/<user>, /home/$USER, /home/{user} and /home/* are placeholders.
HOME_DELIMITERS = " \t\r\n\f\v/\\<>$(){}[]\"'`*%,;:|&?=!#@~"
HOME_NAME_CHAR = "[^" + re.escape(HOME_DELIMITERS) + "]"
HOME_QUOTES = "\"'`"
HOME_SPACES = " \t\r\n\f\v"
SHELL_BREAKS = HOME_SPACES + "()|&;"  # Outside quotes these end a shell word.
SLASH_SEPARATOR = re.compile("/")
ANY_SEPARATOR = re.compile(r"[/\\]")
# The roots of a home. The macOS and Windows file systems ignore case, so their roots match in any case. Another case of the macOS root must start a path (or be
# the path of a local file address), so a route such as /v1/users/login is no home. The Linux root is exact.
HOME_ROOT = re.compile(r"(?P<linux>/home/)|(?P<mac>(?:/Users|(?<![\w/.})\]-])/(?i:users))/)|(?P<windows>(?<!\w)[A-Za-z]:(?:/|\\+)(?i:Users)(?:/|\\+))")
FILE_URL_ROOT = re.compile(r"(?P<mac>/(?i:users)/)")
# A local file address runs to white space or a quote. A shell separator inside it (; ( ) & |) stays in it.
# One at its end, or a closing bracket, is the text around it.
FILE_URL = re.compile(r"(?<![\w+.-])file:[^\s\"'`]*", re.IGNORECASE)
FILE_URL_TRAIL = ";()&|,}]"
HOME_HINT = re.compile(r"home|users|~|file:", re.IGNORECASE)
TILDE_NAME = re.compile(r"(?<![\w~/])~[^\W\d]" + HOME_NAME_CHAR + r"*/")  # A named tilde. A bare ~/ and a tilde inside an address name no user.
FOLDER_KEPT = 16  # The longest folder whose own text still matters to the home path rules.
ENCODED_FOLDER = re.compile(r"[^/\\\s\"'`<>]+")
ENCODED_PART = re.compile(r"%[0-9A-Fa-f]{2}|\\(?:x[0-9A-Fa-f]{2}|u[0-9A-Fa-f]{4}|U[0-9A-Fa-f]{8}|[0-3][0-7]{2})")
PLACEHOLDER_PART = re.compile(r"%[A-Za-z_]\w*%|%\(\w+\)s")
ESCAPE = re.compile(r"\\(?:x([0-9A-Fa-f]{2})|u([0-9A-Fa-f]{4})|U([0-9A-Fa-f]{8})|([0-3][0-7]{2})|([/\"'\\]))")
# A quoted string of a line, double or single, with its backslash pairs: the text inside it is read apart from the quotes around it.
STRING_LITERAL = re.compile(r"\"((?:[^\"\\\n]|\\.)*)\"|'((?:[^'\\\n]|\\.)*)'")
ESCAPED_QUOTES = "\"'"
LFS_POINTER = b"version https://git-lfs"
PRIVACY_PATTERNS = {
    "home-path": ("home-directory path with a user name", HOME_ROOT),
    "temp-path": ("machine temporary path", re.compile(r"/var/" + r"folders/[A-Za-z0-9_+-]+/[A-Za-z0-9_+-]+")),
    "email": ("email address", re.compile(r"\b[A-Za-z0-9._%+-]+@((?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,})\b")),
    "phone": (
        "phone number",
        re.compile(
            r"(?<![\w.])(?:\+\d{1,3}[ .-]?)?(?:\(\d{3}\)[ .-]?|\d{3}[ .-])\d{3}[ .-]\d{4}(?![\w.])"
            r"|(?<![\w.])\+\d{1,3}[ -]\d{2,4}[ -]\d{3}[ -]\d{3,4}(?![\w.])"
        ),
    ),
    "aws-account": ("AWS account ID", re.compile(r"arn:aws[a-z-]*:[a-z0-9-]*:[a-z0-9-]*:(\d{12}):|(?i:account[_ -]?id)\W{1,4}(\d{12})\b")),
}
RESERVED_TOP_LEVEL_DOMAINS = (".invalid", ".test", ".localhost", ".example")  # Any name below them is reserved.
RESERVED_DOMAINS = ("example.com", "example.org", "example.net")  # Reserved by equality or as a dot-delimited subdomain, never as a longer name.
# The one synthetic account ID that code and tests may use. Any other 12-digit ID in an ARN or after an account id label is flagged, and so is
# any other 12-digit number on a line that holds an account match (a conditional that ends in a real account).
SYNTHETIC_ACCOUNT_ID = "111111111111"
TWELVE_DIGITS = re.compile(r"(?<![\w.])\d{12}(?!\w)")
UUID = re.compile(r"\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b", re.IGNORECASE)
ENV_VALUE_KEYS = re.compile(r"PROFILE|BUCKET|ACCOUNT|ARN|ENDPOINT|HOST|EMAIL|USER")
PROJECT_NAME_VALUE = re.compile(r"[A-Za-z][A-Za-z0-9_-]{2,79}")
WRITING_RULE = (
    f"{POLICY}: writing check. It checks the Oxford comma, date format, time-bound words, dashes, semicolons, slashes, internal references, "
    "history notes, the phrase no longer and hard-wrapped lines. In declared article files it also checks em dashes"
)
WRITING_ALLOWLIST = ".writing_allowlist"
MONTH_ANY = "(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)"
# Provenance and past-state forms only. A requirement such as "must be confirmed by the user" or "replaces the old file" is a current rule.
HISTORY_FORMS = (
    r"(?i)\(\s*(?:explicit )?user decisions?\b"
    r"|\buser decisions?,? (?:on |of |in |from )?(?:MONTH[a-z]* \d|v\d|\[?#\d)"
    r"|\b(?:was|were|been) \w+ by (?:explicit )?user decision\b"
    r"|\b(?:was|were|been) confirmed by the user\b|(?:^|[.!?]\s+)confirmed by the user\b"
    r"|\(v\d+\.\d+\.\d+[;,)]|\b(?:until|since|as of) v\d+\.\d+\.\d+\b"
    r"|\b(?:added|removed|introduced|changed|deprecated|fixed) in v\d+\.\d+\.\d+\b"
    r"|\bas of (?:MONTH[a-z]*\.? (?:\d{1,2},? )?\d{4}|\d{4}-\d{2}-\d{2})\b"
    r"|\b(?:was|were) (?:replaced|superseded)\b|\b(?:it|this|which|that) (?:replaced|superseded) (?:the|an?)\b"
    r"|\b(?:replaced|superseded) (?:the |an |a )?(?:earlier|old|older|previous|former)\b"
    r"|\b(?:in|from) (?:earlier|previous|former|older) (?:versions?|releases?)\b(?=.*\b(?:was|were|used to|did|had)\b)"
    r"|\bsince MONTH[a-z]* \d{1,2},? \d{4}\b"
    r"|\[#\d+\]"
    r"|\bwhen this (?:section|file|document|standard|rule|page|guide|text) was (?:written|added|created|drafted)\b"
    r"|\bon the mistaken (?:reading|assumption|belief|premise|view)\b|\b(?:was|were) (?:capped|limited) at\b"
    r"|(?<!\bis )(?<!\bare )(?<!\bwas )(?<!\bwere )(?<!\bbe )(?<!\bbeen )\bused to "
    r"(?:be|have|accept|allow|require|need|include|use|call|create|support|read|write|run|return|default|work|reject)\b"
    r"|\bpreviously (?:was|were|used|did|had|ran|allowed|required|accepted|defaulted)\b|\b(?:was|were) previously\b|(?:^|[.!?]\s+)previously,"
    r"|(?<!\bis )(?<!\bare )(?<!\bbe )\bchanged from\b"
)
# Checked in prose only: code spans, URLs and link targets are masked, and front matter, fenced blocks and indented code blocks are skipped.
WRITING_PATTERNS = {
    "comma-and": (
        "comma before a final 'and', 'or' or 'nor'",
        re.compile(r",\s+(?:and|or|nor)\b"),
        "drop the comma, or split the sentence in two",
    ),
    "iso-date": ("ISO date in prose", re.compile(r"\b\d{4}-\d{2}-\d{2}\b"), "write the date as Sep 30 2026, or put a machine value in `code`"),
    # Only the always time-bound words of documents.md 6.10; "now", "new", "latest", "yet" and "old" have timeless
    # procedural uses and are judged in the documentation review.
    "time-word": (
        "time-bound word in prose",
        re.compile(r"(?i)\b(?:currently|recently|eventually|(?<!as )soon(?! as)|as of this writing|at present|in the future|for now)\b"),
        "state the fact without the time word, or tie it to a version, commit or issue",
    ),
    "em-dash": ("em dash in article text", re.compile("\u2014"), "use a colon, comma, parentheses or a new sentence"),
    "dash": ("em or en dash in prose", re.compile("[\u2013\u2014]"), "end the sentence or use a comma"),
    "semicolon": ("semicolon in prose", re.compile(r";(?!\w)"), "split the text into two sentences"),
    "slash": ("slash between words in prose", re.compile(r"(?<![\w./~-])[a-z]+/[a-z]+(?![\w/.-])"), 'write "a, b or both" instead of "a/b" or "and/or"'),
    "history": (
        "history note in a current document",
        re.compile(HISTORY_FORMS.replace("MONTH", MONTH_ANY)),
        "state the current rule only. Git history, the CHANGELOG and issues hold when and why it changed",
    ),
    "no-longer": (
        "possible history note: 'no longer' describes a change",
        re.compile(r"(?i)\bno longer\b"),
        "if the sentence records a past state, state the current rule only. A current rule such as 'remove the files it no longer reads' stays",
    ),
}
# A soft break (a line end the parser reads as prose) makes the next line a wrapped line if the line before it ends mid-sentence.
WRAP = ("hard-wrapped prose line", "join the line to the one before it. This repository writes each paragraph and list item on one line")
SENTENCE_END = re.compile(r"[.!?:][\"')\]*_]*$")
HISTORY_EXEMPT = {"CHANGELOG.md"}
ARTICLE_ONLY = {"em-dash"}
WARN_FIRST = {"dash", "semicolon", "slash", "internal-reference", "history", "no-longer", "wrap"}
# A person reviews these kinds: a current rule can use the phrase, so no option blocks them.
REVIEWED_BY_HAND = {"no-longer"}


MONTH_NAME = (
    r"(?-i:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\b"
)
INTERNAL_REFERENCE_PATTERNS = {
    "owner-record": re.compile(
        r"\b(?:(?:owner|user)[ -]+(?:decision|approval|approved)|approval|approved)\b[^\n.!?]{0,32}?"
        r"(?:\b\d{4}-\d{2}-\d{2}\b|\b" + MONTH_NAME + r"[ \t]+\d{1,2}[ \t]+\d{4}\b)|"
        r"\b(?:owner|user)[ -]+(?:decision|approval|approved)[ \t]+\d+\b(?!\.\d)|"
        r"\b(?:owner|user)[ -]+(?:decision|approval|approved)\b[ \t,:]+(?-i:[A-Z]\d*)-\d+\b|"
        r"\b(?:owner|user)[ -]+(?:decision|approval|approved)\b[^\n.!?]{0,32}?"
        r"(?:\b\d{1,2}[ \t]+" + MONTH_NAME + r"|"
        r"\b" + MONTH_NAME + r"[ \t]+\d{1,2}\b)|"
        r"\b(?:owner|user)[ -]+(?:decision|approval|approved)\b[^\n.!?]{0,32}?(?<![\w.])(?:D\d+|#\d+)\b(?!\.\d)|"
        r"\b(?:approval|approved)[ \t]+(?:D\d+|#\d+)\b(?!\.\d)|"
        r"\bD[1-9]\d*(?=[ \t]+(?:section|item)\b|[ \t]*§)|\b(?:per|under|from|follows)[ \t]+D[1-9]\d*\b",
        re.IGNORECASE,
    ),
    "amendment": re.compile(
        r"(?i:\bamendment[ \t]+(?:no\.?[ \t]+|#)?A?\d+\b)|"
        r"(?<![\w+/=-])A(?:[235-9]|[1-9]\d+)(?![\w-])|"
        r"(?<![\w+/=-])A[14](?=[ \t]+(?i:amendment)\b)"
    ),
    "work-package": re.compile(r"(?<![\w+/=])(?:P[1-9]\d*[a-z]|(?i:WV\d+-\d+))(?!\w|\.\w)"),
    "wave": re.compile(r"\bwave[ _-]*\d+\b", re.IGNORECASE),
    "review-round": re.compile(
        r"\b(?:review[ _-]+(?:round[ _-]*(?:r[ _-]*)?|r[ _-]*)\d+\b(?![.-]\d)|R\d+[ _-]+review|round[ _-]+\d+[ _-]+review)\b",
        re.IGNORECASE,
    ),
    "issue-provenance": re.compile(r"\bissue[ \t]+#?[ \t]*\d+\b|\b(?:per|see|from|via|follows|under)[ \t]+#\d+\b|\(\s*#\d+\s*\)", re.IGNORECASE),
    "plans-path": re.compile(r"(?<![\w-])plans/"),
}
INTERNAL_REFERENCE_FIX = (
    "state the current behavior and keep provenance in local records. For a required public example, add a reasoned "
    "internal-reference entry to .writing_allowlist. Ask the owner if the rule seems wrong"
)
JSON_STRING = re.compile(r'(?P<value>"(?:\\.|[^"\\])*")(?P<key>\s*:)?')
QUOTED_CODE = r"\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|`[^`]*`"
HASH_COMMENT_SUFFIXES = {".sh", ".bash", ".zsh", ".tf", ".j2", ".jinja"}
C_COMMENT_SUFFIXES = {".js", ".mjs", ".cjs", ".jsx", ".ts", ".tsx", ".go", ".c", ".h", ".cpp", ".hpp", ".java", ".css", ".tf", ".sql"}


@dataclass
class Finding:
    """One problem: where it is, what it is, the rule it breaks and how to fix it."""

    location: str
    problem: str
    rule: str
    fix: str


@dataclass
class Runtime:
    """One place code runs: its dependency groups, the tracked Python files it runs and the modules it gets outside pip."""

    name: str
    groups: list[str]
    files: list[str]
    provided: dict[str, str]


BINARY_DIFF = re.compile(r"Binary files (?:/dev/null|a/(?P<old>.+?)) and (?:/dev/null|b/(?P<new>.+)) differ")
BINARY_NOTICE = ": skipped: binary data (NUL bytes), not checked for removed names"
SKIPPED: dict[str, str] = {}  # Changed file -> the notice for it, for each file the removed-names check skipped as binary in this run.
UNREADABLE: dict[str, str] = {}  # Tracked file -> why it could not be read, for each file the removed-names check could not open in this run.


def skip_binary(path: str) -> None:
    """Record that the removed-names check skips ``path`` as binary data, once."""
    SKIPPED.setdefault(path, f"{path}{BINARY_NOTICE}")


def git(*args: str) -> str:
    """Run Git in the current repository and return its output."""
    return run_command("git", args, check=True).stdout


def report(findings: list[Finding]) -> int:
    """Write each finding in the fixed four-part format and return the exit code."""
    for finding in findings:
        sys.stderr.write(f"{finding.location}: {finding.problem}\n  rule: {finding.rule}\n  fix: {finding.fix}\n  {ASK}\n")
    return 1 if findings else 0


def credential_files(paths: list[str]) -> list[Finding]:
    """Block environment files other than .env.example, Terraform state and saved plans, keys and cloud credentials."""
    findings = []
    for path in paths:
        name = Path(path).name
        is_env = (name == ".env" or name.startswith(".env.")) and name != ".env.example"
        if is_env or any(fnmatch.fnmatch(name, pattern) for pattern in CREDENTIAL_NAMES):
            fix = "remove it from the commit (git rm --cached) and ignore it. Keep secrets in the secret store (Parameter Store or Secrets Manager)"
            findings.append(Finding(path, "credential, state or saved-plan file staged", f"{POLICY}: secrets and credential files", fix))
    return findings


def data_files(paths: list[str]) -> list[Finding]:
    """Block data files outside the declared folders and files and any file over 5 MB unless Git LFS stores it."""
    findings = []
    for path in paths:
        if Path(path).suffix.lower() in DATA_EXTENSIONS and not (path.startswith((*DATA_FOLDERS, SEED_FOLDER)) or path in DATA_FILES):
            fix = f"keep data in S3. Put synthetic samples in {', '.join(DATA_FOLDERS)}. Never commit real personal data"
            findings.append(Finding(path, "data file outside the declared folder", f"{POLICY}: data files", fix))
        if os.path.getsize(path) > MAX_BYTES and "filter: lfs" not in git("check-attr", "filter", "--", path):
            fix = "keep it out of Git (S3, a release asset) or track it with Git LFS"
            findings.append(Finding(path, f"{os.path.getsize(path):,} bytes, over the 5 MB limit", f"{POLICY}: data files", fix))
    return findings


def suppressions(paths: list[str]) -> list[Finding]:
    """Block suppression comments except the approved rule codes in their one approved file."""
    findings = []
    for path in paths:
        for number, line in enumerate(Path(path).read_text().splitlines(), 1):
            match = NOQA.search(line)
            codes = set(re.split(r"\s*,\s*", match.group("codes"))) if match and match.group("codes") else set()
            approved = (
                bool(codes) and all(APPROVED_SUPPRESSIONS.get(code) == path for code in codes) and bool(REASON.match(match.group("rest") if match else ""))
            )
            if (match and not approved) or OTHER_SUPPRESSIONS.search(line):
                fix = f"fix the code so the check passes. The only approved exception is S603 in {LAUNCHER}"
                findings.append(Finding(f"{path}:{number}", "suppression comment not in the approved list", f"{POLICY}: lint settings", fix))
    return findings


def refused_module(name: str, refused: frozenset[str] | set[str]) -> str | None:
    """The module of ``refused`` that ``name`` is or lies inside, or None."""
    parts = name.split(".")
    return next((".".join(parts[:end]) for end in range(1, len(parts) + 1) if ".".join(parts[:end]) in refused), None)


def dotted(node: ast.expr, modules: dict[str, set[str]]) -> set[str]:
    """Every module a chain of names and attributes can name (``os``, ``concurrent.futures``), read through the imported names in ``modules``."""
    if isinstance(node, ast.Name):
        return modules.get(node.id, set())
    if isinstance(node, ast.Attribute):
        return {f"{owner}.{node.attr}" for owner in dotted(node.value, modules)}
    return set()


def hai_child_starts(path: str, text: str) -> list[Finding]:
    """Every way to start a child in a file of services/hai other than the supervisor.

    ``services/hai/task_step.py`` is the only program of the job images that starts and watches a child, so each signal fix is made once. The check reads:

    - an import of a refused module (``HAI_IMPORT_REFUSED``) or of a module inside one, each name of a grouped import included;
    - a start name of a start module (``HAI_START_NAMES``) as an attribute of the module under any alias (``import os as x``, ``import os.path``,
      ``import concurrent.futures``) or imported from it (``from os import fork``, ``from os import *``). A name that any import of the file binds to a
      module stands for that module in every scope of the file, whatever else the name is bound to;
    - a start method (``HAI_START_METHODS``) on any object, which covers a running event loop and asyncio.subprocess;
    - a start module used by name other than as ``module.name``: bound to another name, passed to ``getattr`` or to any other call;
    - a refused or start module loaded by ``importlib.import_module`` or ``__import__`` under any alias, and any such load by a computed name.

    The reference Python copy of the deadline entrypoint is not in an image (the images hold the Go build), so it is not checked;
    ``scripts/quality/docker_calls.py`` exempts it for the same reason. ``getattr`` with a computed name and ``ctypes`` are refused everywhere by
    ``docker_calls``. A module reached through ``sys.modules`` is not read.
    """
    if not path.startswith(HAI_FOLDER) or path in HAI_SUPERVISOR_FILES:
        return []
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return []
    modules: dict[str, set[str]] = {}
    loaders = set(HAI_LOADERS)
    hits: dict[int, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if refused := refused_module(alias.name, HAI_IMPORT_REFUSED):
                    hits.setdefault(node.lineno, f"the {refused} module imported")
                top = alias.name.split(".")[0]
                modules.setdefault(alias.asname or top, set()).add(alias.name if alias.asname else top)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            for alias in node.names:
                if node.module == "importlib" and alias.name == "import_module" or node.module == "builtins" and alias.name == "__import__":
                    loaders.add(alias.asname or alias.name)
                full = f"{node.module}.{alias.name}"
                if refused := refused_module(full if alias.name != "*" else node.module, HAI_IMPORT_REFUSED):
                    hits.setdefault(node.lineno, f"the {refused} module imported")
                elif node.module in HAI_START_NAMES and (alias.name == "*" or alias.name in HAI_START_NAMES[node.module] or alias.name in HAI_START_METHODS):
                    hits.setdefault(node.lineno, full)
                modules.setdefault(alias.asname or alias.name, set()).add(full)
    used_as_attribute = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            owners = sorted(owner for owner in dotted(node.value, modules) if owner in HAI_START_NAMES and node.attr in HAI_START_NAMES[owner])
            if owners or node.attr in HAI_START_METHODS:
                hits.setdefault(node.lineno, f"{owners[0]}.{node.attr}" if owners else node.attr)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and id(node) not in used_as_attribute:
            if starts := sorted(module for module in modules.get(node.id, set()) if module in HAI_START_NAMES):
                hits.setdefault(node.lineno, f"the {starts[0]} module used by name, not as {starts[0]}.<name>")
        elif isinstance(node, ast.Call):
            function = node.func
            name = function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
            if name in loaders:
                first = node.args[0] if node.args else None
                if not (isinstance(first, ast.Constant) and isinstance(first.value, str)):
                    hits.setdefault(node.lineno, "a module loaded by a computed name")
                elif refused := refused_module(first.value, HAI_LOAD_REFUSED):
                    hits.setdefault(node.lineno, f"the {refused} module loaded by name")
    fix = f"start the program as a target of the supervisor, {HAI_SUPERVISOR}"
    return [
        Finding(f"{path}:{number}", f"child started outside the supervisor ({name})", f"{POLICY}: lint settings", fix) for number, name in sorted(hits.items())
    ]


def process_module_imports(text: str) -> list[int]:
    """The lines that import the standard library's process module, each name of a grouped import included. A file that does not parse is read line by
    line with ``SUBPROCESS_IMPORT``."""
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return [text.count("\n", 0, match.start()) + 1 for match in SUBPROCESS_IMPORT.finditer(text)]
    imports = [
        (node.lineno, [alias.name for alias in node.names] if isinstance(node, ast.Import) else [node.module or ""])
        for node in ast.walk(tree)
        if isinstance(node, ast.Import) or isinstance(node, ast.ImportFrom) and node.level == 0
    ]
    return sorted({number for number, names in imports if any(name.split(".")[0] == PROCESS_MODULE_NAME for name in names)})


def subprocess_imports(paths: list[str]) -> list[Finding]:
    """Only the process launcher may import the standard library's process module, and only the supervisor may start a child in services/hai."""
    findings = []
    for path in paths:
        if path == LAUNCHER:
            continue
        text = Path(path).read_text()
        findings += hai_child_starts(path, text)
        for number in process_module_imports(text):
            fix = f"start programs with run_command from {LAUNCHER}"
            findings.append(Finding(f"{path}:{number}", "process module imported outside the launcher", f"{POLICY}: lint settings", fix))
    return findings


def lint_settings() -> list[Finding]:
    """Ruff keeps the standard rule sets and line length with no ignores; MyPy keeps its flags and has no loosening keys; every Python pin names the
    one version of pyproject.toml requires-python (scripts/quality/python_version.py)."""
    findings = []
    tool = tomllib.loads(Path("pyproject.toml").read_text()).get("tool", {})
    ruff = tool.get("ruff", {})
    lint = ruff.get("lint", {})
    missing = RUFF_SELECT - set(lint.get("select", ruff.get("select", [])))
    if missing:
        findings.append(
            Finding("pyproject.toml", f"Ruff rule sets missing from select: {', '.join(sorted(missing))}", f"{POLICY}: lint settings", "restore them")
        )
    if ruff.get("line-length") != RUFF_LINE_LENGTH:
        findings.append(
            Finding("pyproject.toml", f"Ruff line-length is {ruff.get('line-length')}, not {RUFF_LINE_LENGTH}", f"{POLICY}: lint settings", "restore 160")
        )
    loosening = sorted(RUFF_LOOSENING_KEYS & (set(ruff) | set(lint)))
    if loosening:
        findings.append(
            Finding("pyproject.toml", f"Ruff loosening keys present: {', '.join(loosening)}", f"{POLICY}: lint settings", "remove them and fix the code")
        )
    findings.extend(mypy_profiles())
    findings.extend(mypy_commands())
    findings.extend(python_pins())
    ci = "\n".join(path.read_text() for path in (Path(CI_SCRIPT), *sorted(Path(CI_GROUP_FILES).glob("*.sh"))))
    if not any(re.search(r"\b(?:mypy|scripts\.quality\.typecheck)\b", line) and all(flag in line for flag in MYPY_FLAGS) for line in ci.splitlines()):
        findings.append(
            Finding(
                f"{CI_SCRIPT} or {CI_GROUP_FILES}/python_lint.sh",
                f"MyPy no longer runs with {' and '.join(MYPY_FLAGS)}",
                f"{POLICY}: lint settings",
                "restore both flags",
            )
        )
    return findings


def python_pins() -> list[Finding]:
    """Every Python pin names the one version that pyproject.toml requires-python declares."""
    rule = f"{POLICY}: lint settings (one Python version, scripts/quality/python_version.py)"
    try:
        expected, found = python_version.version(Path(".")), python_version.problems(Path("."))
    except python_version.VersionError as error:
        location, problem = str(error).split(": ", 1)
        return [Finding(location, problem, rule, 'declare the project Python as requires-python = "==X.Y.*"')]
    fix = f"name Python {expected} here, or change requires-python and every pin together"
    return [Finding(location, problem, rule, fix) for location, problem in (entry.split(": ", 1) for entry in found)]


def mypy_profiles() -> list[Finding]:
    """Inspect all committed or nonignored TOML and INI MyPy profiles, including module overrides."""
    findings = []
    for path in git("ls-files", "--cached", "--others", "--exclude-standard", "*.toml", "*.ini", "*.cfg").splitlines():
        content = Path(path).read_text()
        if not re.search(r"\[(?:tool\.mypy\b|mypy(?:\]|-))", content):
            continue
        if path.endswith(".toml"):
            settings = tomllib.loads(content).get("tool", {}).get("mypy", {})
            profiles = [("tool.mypy", settings), *(("tool.mypy.overrides", item) for item in settings.get("overrides", []))]
        else:
            config = configparser.ConfigParser(interpolation=None)
            config.read_string(content)
            profiles = [(name, dict(config[name])) for name in config.sections() if name == "mypy" or name.startswith("mypy-")]
        for name, settings in profiles:
            if loosened := sorted(MYPY_LOOSENING_KEYS & set(settings)):
                findings.append(
                    Finding(path, f"MyPy loosening keys in {name}: {', '.join(loosened)}", f"{POLICY}: lint settings", "remove them and fix the code")
                )
    return findings


def mypy_command(path: str, line: int, arguments: Sequence[str | None], files: set[str]) -> list[Finding]:
    findings = []
    banned = {"--" + key.replace("_", "-") for key in MYPY_LOOSENING_KEYS}
    if any(argument and argument.split("=", 1)[0] in banned for argument in arguments):
        findings.append(Finding(f"{path}:{line}", "MyPy loosening command flags present", f"{POLICY}: lint settings", "remove them and fix the code"))
    for index, argument in enumerate(arguments):
        if argument == "--config-file" or (argument and argument.startswith("--config-file=")):
            config = arguments[index + 1] if argument == "--config-file" and index + 1 < len(arguments) else argument.removeprefix("--config-file=")
            if config not in files:
                findings.append(
                    Finding(
                        f"{path}:{line}",
                        "MyPy configuration must name a committed profile instead of a generated or dynamic file",
                        f"{POLICY}: lint settings",
                        "use pyproject.toml or a committed MyPy profile so every profile is checked",
                    )
                )
    return findings


def mypy_commands() -> list[Finding]:
    """Check every literal MyPy command and require explicit configuration files to be in the inspected inventory."""
    files = set(git("ls-files", "--cached", "--others", "--exclude-standard").splitlines())
    findings = []
    for path in sorted(files):
        if path.endswith(".sh"):
            for number, line in enumerate(Path(path).read_text().splitlines(), 1):
                if re.search(r"\b(?:mypy|scripts\.quality\.typecheck)\b", line) and not line.lstrip().startswith("#"):
                    findings.extend(mypy_command(path, number, shlex.split(line.rstrip("\\"), comments=True), files))
        elif path.endswith(".py"):
            for node in ast.walk(source_tree(Path(path).read_bytes(), path)):
                if isinstance(node, (ast.List, ast.Tuple)):
                    arguments = [item.value if isinstance(item, ast.Constant) and isinstance(item.value, str) else None for item in node.elts]
                    if "mypy" in arguments or "scripts.quality.typecheck" in arguments:
                        findings.extend(mypy_command(path, node.lineno, arguments, files))
    return findings


def env_list() -> tuple[dict[str, Any], list[str]]:
    """Return ``ENV_LIST`` and the keys that one of its objects holds twice.

    The list has ``env_file`` (the settings of .env, in order), ``test_modules`` (path to reason) and ``names`` (name to entry).
    """
    path = Path(ENV_LIST)
    twice: list[str] = []

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        """Build one JSON object and note each key that it holds twice."""
        keys = [key for key, _ in items]
        twice.extend(sorted({key for key in keys if keys.count(key) > 1}))
        return dict(items)

    return (json.loads(path.read_text(), object_pairs_hook=pairs) if path.exists() else {}), twice


def env_without_comments(text: str, kind: str) -> str:
    """Return ``text`` of a ``kind`` file (hcl, yaml, shell, docker or python) with its comments cut out.

    HCL loses ``#`` and ``//`` to the end of the line and ``/* */`` blocks; HCL strings are read whole with ``string_end`` so ``${...}`` and ``%{...}``
    expressions keep their nested strings. YAML, shell and Dockerfiles lose ``#`` at the start of a word. Python loses its comment tokens, and a file that
    Python cannot tokenize is cut like a shell file. Outside HCL, a quote opens a string that ends with the same quote or the line, so ``"s3://bucket"`` keeps
    its slashes.
    """
    if kind == "python":
        try:
            return tokenize.untokenize(token for token in tokenize.generate_tokens(io.StringIO(text).readline) if token.type != tokenize.COMMENT)
        except (tokenize.TokenError, SyntaxError, IndentationError):
            kind = "shell"
    if kind == "hcl":
        out: list[str] = []
        i = 0
        while i < len(text):
            if text[i] == '"':
                end = string_end(text, i)
                out.append(text[i:end])
                i = end
            elif text.startswith("/*", i):
                end = text.find("*/", i + 2)
                out.append(" ")
                i = len(text) if end < 0 else end + 2
            elif text[i] == "#" or text.startswith("//", i):
                line_end = text.find("\n", i)
                i = len(text) if line_end < 0 else line_end
            else:
                out.append(text[i])
                i += 1
        return "".join(out)
    out = []
    quote, i = "", 0
    while i < len(text):
        char = text[i]
        if quote:
            out.append(char)
            if char == "\\" and i + 1 < len(text):
                out.append(text[i + 1])
                i += 1
            elif char in (quote, "\n"):
                quote = ""
        elif char in "\"'":
            quote = char
            out.append(char)
        elif char == "#" and (i == 0 or text[i - 1].isspace()):
            while i + 1 < len(text) and text[i + 1] != "\n":
                i += 1
        else:
            out.append(char)
        i += 1
    return "".join(out)


def env_setter_kind(path: str) -> str | None:
    """Return how a file sets environment variables (hcl, json, yaml, shell, docker or python); None if it sets none, as a JSON schema only describes them."""
    name = Path(path).name
    if name.endswith(".schema.json"):
        return None
    if name == "Dockerfile":
        return "docker"
    if name.endswith((".sh", ".sh.tftpl", ".bash")):
        return "shell"
    return {".tf": "hcl", ".hcl": "hcl", ".json": "json", ".yaml": "yaml", ".yml": "yaml", ".py": "python"}.get(Path(path).suffix)


def job_config_variables(text: str) -> set[str]:
    """Return the variables that a job config declares: the strings of ``jobs.<job>.containers.<container>``, which is a list of names.

    Only that exact path counts, so a ``containers`` key anywhere else, notes or metadata never declares a variable. A file with a key that one of its objects
    holds twice, or that is not JSON, declares none.
    """

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        """Build one JSON object, refusing a key that it holds twice."""
        if len({key for key, _ in items}) != len(items):
            raise ValueError("a key is held twice")
        return dict(items)

    try:
        data = json.loads(text, object_pairs_hook=pairs)
    except ValueError:
        return set()
    found: set[str] = set()
    jobs = data.get("jobs") if isinstance(data, dict) else None
    for job in jobs.values() if isinstance(jobs, dict) else ():
        containers = job.get("containers") if isinstance(job, dict) else None
        for variables in containers.values() if isinstance(containers, dict) else ():
            if isinstance(variables, list):
                found.update(item for item in variables if isinstance(item, str))
    return found


def env_setters(path: str, text: str, names: set[str]) -> set[str]:
    """Return the ``names`` that the file ``path`` sets in an assignment form.

    The forms are ``name = "X"`` (an environment entry) and ``"X=value"`` in HCL, YAML and Python, a mapping key (``X = ...`` in HCL, ``X: ...`` and
    ``- X=...`` in YAML, ``"X": ...`` in Python), ``X=...`` or ``export X=...`` in shell, ``ENV X`` in a Dockerfile and ``env["X"] = ...`` or
    ``setdefault("X", ...)`` in Python. A JSON file sets only what ``job_config_variables`` finds in one of the ``JOB_CONFIGS``: no other JSON file sets a
    variable, whatever it holds. Comments and reads never count.
    """
    kind = env_setter_kind(path)
    if kind is None or not names:
        return set()
    if kind == "json":
        return names & job_config_variables(text) if path in JOB_CONFIGS else set()
    alt = "|".join(map(re.escape, sorted(names)))
    forms = {
        "name": rf"""["']?\bname["']?\s*[:=]\s*["']?({alt})["']?(?!\w)""",
        "string": rf"""["']({alt})=""",
        "hcl": rf"""["']({alt})["']\s*=(?!=)|^\s*({alt})\s*=(?!=)""",
        "yaml": rf"""["']({alt})["']\s*:|^\s*-?\s*({alt})\s*:|^\s*-\s*({alt})=""",
        "shell": rf"""^\s*(?:export\s+)?({alt})=""",
        "docker": rf"""^\s*ENV\s+({alt})(?:=|\s)""",
        "python": rf"""\[\s*["']({alt})["']\s*\]\s*=(?!=)|\bsetdefault\(\s*["']({alt})["']|["']({alt})["']\s*:""",
    }
    wanted = {"hcl": ("name", "string", "hcl"), "yaml": ("name", "string", "yaml"), "python": ("name", "string", "python")}
    pattern = re.compile("|".join(forms[form] for form in wanted.get(kind, (kind,))), re.M)
    return {next(group for group in match.groups() if group) for match in pattern.finditer(env_without_comments(text, kind))}


def env_example() -> list[Finding]:
    """Every environment variable that tracked Python code reads is in .env.example or in ``ENV_LIST``, never in both.

    .env.example is a direct example of the real .env: one header comment line at most, then the names of ``env_file`` and nothing else, one placeholder line
    each. Every other name is in ``ENV_LIST`` with a category: ``test`` (only test code uses it, see ``TEST_CODE``), ``container`` (Terraform, ECS, Airflow,
    a job template or the launcher sets it inside a container), ``shell`` (an optional override that a person may export for one command) or ``tool``
    (the OS or a tool sets it). A container name must be set in an assignment form (see ``env_setters``) in a ``CONTAINER_SETTERS`` file, in the file named by
    ``set_in`` or by the platform (``set_by`` is ``ecs``). A JSON file counts only as one of the ``JOB_CONFIGS``, at the exact path of ``job_config_variables``.
    ``set_by`` ``alias`` with ``set_in`` is the one exception that is not verified: project code sets the name through a constant that the check does not
    follow, and ``set_in``, a Python file, only has to use the name. The check shows where a name is set, not that the value is right. Aliases, indirect
    and dynamic reads, and reads in shell or template files only are not followed.
    """
    data, twice = env_list()
    env_file: list[str] = data.get("env_file", [])
    names: dict[str, Any] = data.get("names", {})
    extra_modules: dict[str, str] = data.get("test_modules", {})
    documented: list[tuple[int, str]] = []
    findings = []
    for key in sorted({*twice, *(name for name in env_file if env_file.count(name) > 1)}):
        findings.append(Finding(ENV_LIST, f"{key} is listed twice in {ENV_LIST}", f"{POLICY}: docs match the code", f"keep one entry of {key}"))
    example = Path(".env.example")
    for number, line in enumerate(example.read_text().splitlines() if example.exists() else [], 1):
        match = ENV_EXAMPLE_NAME.match(line)
        if match and line.lstrip().startswith("#"):
            fix = f"remove {match.group(1)} from .env.example: it shows only the settings a person puts in .env"
            findings.append(Finding(f".env.example:{number}", f"{match.group(1)} is commented out in .env.example", f"{POLICY}: docs match the code", fix))
        elif match:
            documented.append((number, match.group(1)))
        elif number > 1 or not line.startswith("#"):
            fix = "keep one header comment line and the settings of .env, one per line"
            findings.append(
                Finding(
                    f".env.example:{number}",
                    f".env.example line {number} is not a setting: only one header comment line is allowed",
                    f"{POLICY}: docs match the code",
                    fix,
                )
            )
    shown = {name for _, name in documented}
    tracked = set(git("ls-files").splitlines())

    def is_test(path: str) -> bool:
        """Return whether ``path`` is test code: it matches ``TEST_CODE`` or is a listed test module."""
        return bool(TEST_CODE.search(path)) or path in extra_modules

    for module in sorted(extra_modules):
        if module not in tracked:
            findings.append(
                Finding(ENV_LIST, f"{module} is listed as a test module but is not a tracked file", CLEANUP_RULE, f"remove {module} from {ENV_LIST}")
            )
    for path in git("ls-files", "*.py").splitlines():
        for number, line in enumerate(Path(path).read_text().splitlines(), 1):
            for name in ENV_READ.findall(line):
                if name not in shown and name not in names:
                    fix = f"add {name} to .env.example when a person sets it in .env, otherwise to {ENV_LIST} with the category test, container, shell or tool"
                    findings.append(
                        Finding(f"{path}:{number}", f"{name} is read but is in neither .env.example nor {ENV_LIST}", f"{POLICY}: docs match the code", fix)
                    )
    # A name is a whole word of a file exactly when it is one of its \w+ runs: one pass over the files, not one search of all their text per name.
    # Test code and production code are told apart per file; Markdown only mentions a name, so it never counts as use.
    interest = shown | set(names) | set(env_file)
    users: dict[str, tuple[set[str], set[str]]] = {name: (set(), set()) for name in interest}
    setters: dict[str, set[str]] = {name: set() for name in names if isinstance(names[name], dict) and names[name].get("category") == "container"}
    for path, lines in reference_files().items():
        if path in (".env.example", ENV_LIST) or path.endswith(".md"):
            continue
        for word in {word for line in lines for word in re.findall(r"\w+", line)} & interest:
            users[word][0 if is_test(path) else 1].add(path)
        if setters and CONTAINER_SETTERS.match(path) and not is_test(path):
            for name in env_setters(path, "\n".join(lines), set(setters)):
                setters[name].add(path)
    for number, name in documented:
        if name in names:
            fix = f"keep {name} only in {ENV_LIST}, or only in .env.example when a person sets it in .env"
            findings.append(Finding(f".env.example:{number}", f"{name} is in both .env.example and {ENV_LIST}", f"{POLICY}: docs match the code", fix))
        elif name not in env_file:
            fix = f"move {name} to {ENV_LIST} with the category test, container, shell or tool"
            findings.append(
                Finding(f".env.example:{number}", f"{name} is in .env.example but not in env_file of {ENV_LIST}", f"{POLICY}: docs match the code", fix)
            )
        elif not users[name][1]:
            fix = f"remove {name} from .env.example and env_file, or restore the production code that uses it"
            findings.append(Finding(f".env.example:{number}", f"{name} is in .env.example but production code does not use it", CLEANUP_RULE, fix))
    for name in env_file:
        if name not in shown:
            findings.append(
                Finding(
                    ENV_LIST,
                    f"{name} is in env_file but not in .env.example",
                    f"{POLICY}: docs match the code",
                    f"add {name}= with a placeholder to .env.example",
                )
            )
    if shown <= set(env_file) and set(env_file) <= shown and [name for _, name in documented] != env_file:
        fix = f"list the names in .env.example in the order of env_file in {ENV_LIST}"
        findings.append(Finding(".env.example", ".env.example lists its names in a different order than env_file", f"{POLICY}: docs match the code", fix))
    for name in sorted(names):
        entry, (tests, production) = names[name], users[name]
        category = entry.get("category") if isinstance(entry, dict) else None
        if category not in ENV_CATEGORIES:
            fix = f"give {name} one of the categories test, container, shell or tool in {ENV_LIST}"
            findings.append(Finding(ENV_LIST, f"{name} has category {category}: use test, container, shell or tool", f"{POLICY}: docs match the code", fix))
        elif category == "test":
            if production:
                fix = f"change the category of {name} to container, shell or tool, or stop production code from using it"
                findings.append(Finding(ENV_LIST, f"{name} is listed as test but production code also uses it", f"{POLICY}: docs match the code", fix))
            elif not tests:
                findings.append(Finding(ENV_LIST, f"{name} is listed as test but no test code uses it", CLEANUP_RULE, f"remove {name} from {ENV_LIST}"))
        elif not production:
            findings.append(Finding(ENV_LIST, f"{name} is listed as {category} but no production code uses it", CLEANUP_RULE, f"remove {name} from {ENV_LIST}"))
        elif category == "container" and not setters[name] and entry.get("set_by") != "ecs":
            home = entry.get("set_in")
            if home is None:
                fix = f"set {name} in infra/ or a job or launcher config, or name its file in set_in, or set set_by to ecs in {ENV_LIST}"
                findings.append(
                    Finding(
                        ENV_LIST,
                        f"{name} is listed as container but nothing in infra/ or the job and launcher configs sets it",
                        f"{POLICY}: docs match the code",
                        fix,
                    )
                )
            elif entry.get("set_by") == "alias":
                if not (home in tracked and home.endswith(".py") and not is_test(home) and re.search(rf"\b{re.escape(name)}\b", Path(home).read_text())):
                    fix = f"name a tracked production Python file that uses {name} in set_in, or remove it"
                    message = f"{name} is listed with set_by alias and set_in {home}, which is not a tracked production Python file that uses it"
                    findings.append(Finding(ENV_LIST, message, f"{POLICY}: docs match the code", fix))
            elif not (home in tracked and not is_test(home) and name in env_setters(home, Path(home).read_text(), {name})):
                fix = f"name a tracked production file that sets {name} in set_in, or remove it"
                message = f"{name} is listed with set_in {home}, which is not a tracked production file that sets it"
                findings.append(Finding(ENV_LIST, message, f"{POLICY}: docs match the code", fix))
    return findings


def is_workflow_file(path: str) -> bool:
    """Return whether ``path`` is a workflow or composite action file: its input names belong to the action or workflow that takes them."""
    return Path(path).name in ("action.yml", "action.yaml") or bool(re.fullmatch(r"\.github/workflows/[^/]+\.ya?ml", path))


def input_line_numbers(path: str, text: str) -> set[int]:
    """Return the numbers (from 1) of the lines of a workflow or composite action file that only name inputs.

    An input name is a key of a mapping that is the value of a ``with:`` key, or of the ``inputs:`` of an action (action.yml, action.yaml) or of a
    reusable workflow (``on.workflow_call.inputs``). It is a name of the action or workflow that takes it, never a setting or a program of this
    project. The file is read as YAML, so flow mappings, quoted keys and anchors count. A mapping inside an input (its metadata, such as
    ``{type: string}``) is part of the input and never vetoes it. An anchored mapping that an alias also uses outside an input position
    (``env: *params``), and a line that holds any other key, never count. A file that is not valid YAML counts nothing.
    """
    action = Path(path).name in ("action.yml", "action.yaml")
    if not is_workflow_file(path):
        return set()
    yaml = importlib.import_module("yaml")
    inputs = ("inputs",) if action else ("on", "workflow_call", "inputs")
    uses: dict[int, tuple[Any, set[str]]] = {}

    def visit(node: Any, role: str, trail: tuple[str, ...], active: frozenset[int]) -> None:
        """Walk one use of ``node``; ``role`` is ``input`` (keys name inputs), ``inside`` (part of an input) or ``other``."""
        if isinstance(node, yaml.SequenceNode):
            for item in node.value:
                visit(item, "inside" if role == "inside" else "other", trail, active)
        elif isinstance(node, yaml.MappingNode):
            uses.setdefault(id(node), (node, set()))[1].add(role)
            if id(node) in active:
                return
            for key, value in node.value:
                step = (*trail, key.value if isinstance(key, yaml.ScalarNode) else "")
                inner = "inside" if role in ("input", "inside") else ("input" if step[-1] == "with" or step == inputs else "other")
                visit(value, inner, step, active | {id(node)})

    try:
        for document in yaml.compose_all(text):
            if document is not None:
                visit(document, "other", (), frozenset())
    except yaml.YAMLError:
        return set()
    names: set[int] = set()
    others: set[int] = set()
    for node, roles in uses.values():
        if roles != {"inside"}:
            (names if roles == {"input"} else others).update(key.start_mark.line + 1 for key, _ in node.value)
    return names - others


def text_codec(data: bytes) -> str | None:
    """Return the codec for one file version: None for binary data (NUL byte), UTF-8 when the whole file decodes, otherwise Latin-1, which reads every byte."""
    if b"\0" in data:
        return None
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return "latin-1"
    return "utf-8"


def git_text(*args: str) -> str:
    """Run Git and return its output, keeping bytes that are not UTF-8 as lone surrogates so a caller can read them with ``text_codec`` instead of raising."""
    return run_command("git", args, check=True, errors="surrogateescape").stdout


BLOBS: dict[str, bytes] = {}  # Git object name -> its bytes, for each object read in this run.


def git_blob(spec: str) -> bytes:
    """Return the bytes of the Git object ``spec`` (``<ref>:<path>``, or ``:<path>`` for the staged file), with each line end as one newline."""
    if spec not in BLOBS:
        BLOBS[spec] = git_text("show", spec).encode("utf-8", "surrogateescape")
    return BLOBS[spec]


def read_diff_blobs(refs: list[str], old_ref: str, new_ref: str) -> None:
    """Read both sides of every file of one diff into ``BLOBS`` with one Git process, as ``git_blob`` would with one process each.

    The files and their object IDs come from Git's own list of the diff, never from the changed text, which can hold anything.
    """
    wanted: dict[str, str] = {}
    entries = iter(git_text("diff", *refs, "--raw", "--no-abbrev", "-z").split("\0"))
    for entry in entries:
        if not entry:
            continue
        _, _, old_id, new_id, status = entry.split(" ")
        old_path = next(entries)
        new_path = next(entries) if status[0] in "RC" else old_path
        for ref, path, object_id in ((old_ref, old_path, old_id), (new_ref, new_path, new_id)):
            if object_id.strip("0") and f"{ref}:{path}" not in BLOBS:
                wanted[f"{ref}:{path}"] = object_id
    if not wanted:
        return
    ids = list(dict.fromkeys(wanted.values()))
    result = run_command("git", ["cat-file", "--batch"], check=True, errors="surrogateescape", keep_newlines=True, input_text="\n".join(ids) + "\n")
    data, start = result.stdout.encode("utf-8", "surrogateescape"), 0
    found: dict[str, bytes] = {}
    for object_id in ids:
        end = data.index(b"\n", start)
        header = data[start:end].split(b" ")
        start = end + 1
        if len(header) == 2:  # "<object ID> missing", as for a submodule's commit: no bytes follow.
            continue
        size = int(header[2])
        if header[1] == b"blob":
            found[object_id] = data[start : start + size].replace(b"\r\n", b"\n").replace(b"\r", b"\n")
        start += size + 1
    BLOBS.update({spec: found[object_id] for spec, object_id in wanted.items() if object_id in found})


def changed_lines_and_deletions(refs: list[str]) -> tuple[dict[str, list[str]], list[str]]:
    """Return removed lines by file and deleted paths of one diff: the staged one (``["--cached"]``) or the one between two commits.

    A removed line that only named an input of a workflow or action (see ``input_line_numbers``) is left out: the input is gone, the name stays free.
    Each file version is read with one codec (see ``text_codec``), also for its removed lines. A changed file whose old or new version holds NUL bytes is
    binary: it is skipped and named in ``SKIPPED``, which the command prints.
    """
    old_ref, new_ref = (refs[0], refs[1]) if len(refs) == 2 else ("HEAD", "")
    deleted = git("diff", *refs, "--name-only", "--diff-filter=D").splitlines()
    removed: dict[str, list[str]] = {}
    inputs: dict[str, set[int]] = {}
    codecs: dict[str, str] = {}
    current, new_path, in_header, old_number = "", "", False, 0
    read_diff_blobs(refs, old_ref, new_ref)
    for line in text_lines(git_text("diff", *refs, "-U0", "--inter-hunk-context=0", "--no-color")):
        binary = BINARY_DIFF.fullmatch(line) if in_header else None
        if line.startswith("diff --git "):
            current, new_path, in_header = "", "", True
        elif binary:
            skip_binary(binary.group("new") or binary.group("old") or "")
        elif in_header and line.startswith("--- "):
            current = line[6:] if line.startswith("--- a/") else ""
        elif in_header and line.startswith("+++ "):
            new_path = line[6:] if line.startswith("+++ b/") else ""
        elif line.startswith("@@"):
            in_header = False
            old_number = int(line.split()[1].lstrip("-").split(",")[0])
        elif not in_header and line.startswith("-") and current:
            if current not in inputs:
                before = git_blob(f"{old_ref}:{current}")
                now = git_blob(f"{new_ref}:{new_path}") if new_path else b""
                codec = text_codec(before)
                if codec is None or text_codec(now) is None:
                    skip_binary(current)
                    inputs[current] = set()
                else:
                    codecs[current] = codec
                    inputs[current] = input_line_numbers(current, before.decode(codec))
            if current in codecs and old_number not in inputs[current]:
                removed.setdefault(current, []).append(line[1:].encode("utf-8", "surrogateescape").decode(codecs[current]))
            old_number += 1
    return removed, deleted


def without_fingerprint_files(text: str) -> str:
    """Return a code-version record with the ``file`` value of each fingerprint emptied; any text of another shape comes back unchanged."""
    try:
        record = json.loads(text)
    except ValueError:
        return text
    versions = record.get("versions") if isinstance(record, dict) else None
    if not isinstance(versions, list):
        return text
    for version in versions:
        fingerprints = version.get("code_sha256") if isinstance(version, dict) else None
        for fingerprint in fingerprints if isinstance(fingerprints, list) else []:
            if isinstance(fingerprint, dict) and isinstance(fingerprint.get("file"), str):
                fingerprint["file"] = ""
    return json.dumps(record, indent=2, ensure_ascii=False) + "\n"


def exact_lines(text: str) -> list[str]:
    """The lines of a file's text, split only at a newline, each with every carriage return it holds, as bash reads it: a shell ends a line at a line feed
    only. Every other character stays inside its line, also one that ``str.splitlines`` breaks at (a lone carriage return, form feed, vertical tab, U+001C
    to U+001E, U+0085, U+2028, U+2029). The shell lexer reads these lines (``reference_files``, ``exact``): a here document ends at the line that equals its
    delimiter byte for byte, and a delimiter or a word may end in a carriage return."""
    lines = text.split("\n")
    if lines[-1] == "":
        lines.pop()
    return lines


def text_lines(text: str) -> list[str]:
    """The lines of a file's text for every check but the shell lexer: split only at a newline, the line end of every format the checks read, with a carriage
    return before it (CRLF) left out. A Markdown or YAML parser reads a lone carriage return in the joined text itself."""
    return [line[:-1] if line.endswith("\r") else line for line in exact_lines(text)]


def reference_files(record_skips: bool = False, binary: dict[str, bytes] | None = None, exact: dict[str, list[str]] | None = None) -> dict[str, list[str]]:
    """Return the lines of every tracked text file that describes current behavior; history and the allowlist are exempt.

    Each file is read with one codec (see ``text_codec``). A file with NUL bytes is binary and left out; ``record_skips`` names it in ``SKIPPED`` and
    ``binary`` receives its first bytes, so a check can still judge where it lies. ``exact`` receives the lines of each shell script with every carriage
    return kept (``exact_lines``): the shell lexer reads them, and every other check reads the returned lines.
    """
    files: dict[str, list[str]] = {}
    for path in git("ls-files").splitlines():
        if path == "CHANGELOG.md" or path.startswith("e2e/") or path == CLEANUP_ALLOWLIST or not Path(path).is_file():
            continue
        try:
            data = Path(path).read_bytes()
        except OSError as error:
            UNREADABLE[path] = type(error).__name__
            continue
        codec = text_codec(data)
        if codec is not None:
            text = data.decode(codec)
            files[path] = text_lines(without_fingerprint_files(text) if CODE_VERSION_RECORDS.fullmatch(path) else text)
            if exact is not None and reference_reader(path, files[path][0] if files[path] else "") is command_references:
                exact[path] = exact_lines(text)
        else:
            if record_skips:
                skip_binary(path)
            if binary is not None:
                binary[path] = data[:512]
    return files


def search_view(kind: str, path: str, lines: list[str]) -> list[str] | None:
    """Return the text of each line to search for a removed name of ``kind``, or None to skip the file.

    Scripts, flags and dependencies: every line. Environment variables: Markdown and .env.example, where people read
    them. Code names: code and config files, plus Markdown code spans and fences, so "the main branch" in prose is not a
    reference. Python names are searched only in the Python files MyPy does not cover (see ``removed_names``), skipping
    comments, docstrings, quoted strings and attribute access (``parser.parse_args()``). Terraform skips ``from =``
    lines: moved and removed blocks name old addresses on purpose.
    """
    suffix, name = Path(path).suffix, Path(path).name
    if kind == "script" and suffix == ".json":
        return [decoded_json_line(line) if "\\" in line else line for line in lines]
    if kind in ("script", "flag", "dependency"):
        return lines
    if kind == "env":
        return lines if suffix == ".md" or name == ".env.example" else None
    if kind == "python":
        return python_code(lines)
    if suffix == ".md":
        view, fence = [], False
        for line in lines:
            if re.match(r"^\s*(```|~~~)", line):
                fence = not fence
                view.append("")
            else:
                view.append(line if fence else " ".join(re.findall(r"`([^`\n]*)`", line)))
        return view
    if suffix not in CODE_SUFFIXES and name not in CODE_NAMES:
        return None
    if kind == "terraform" and suffix == ".tf":
        return ["" if re.match(r"^\s*from\s*=", line) else line for line in lines]
    return lines


def python_code(lines: list[str]) -> list[str]:
    """Return Python lines with docstrings, comments, strings and attribute access blanked, keeping line numbers."""
    view, quote = [], ""
    for line in lines:
        if quote:
            view.append("")
            quote = "" if quote in line else quote
            continue
        start = re.match(r"^\s*[rRbBuUfF]?(\"\"\"|\'\'\')", line)
        if start:
            view.append("")
            quote = "" if line.count(start.group(1)) >= 2 else start.group(1)
            continue
        code = re.sub(r"""(["'])(?:\\.|(?!\1).)*\1""", '""', line).split("#")[0]
        view.append(re.sub(r"\.\s*[A-Za-z_]\w*", "", code))
    return view


def config_key(line: str) -> str | None:
    """Return the key a YAML, TOML, JSON or INI line defines, or None for comments and other lines."""
    if line.lstrip().startswith(("#", ";", "//")):
        return None
    match = CONFIG_KEY.match(line)
    return match.group(1) if match else None


def requirement_names(lines_by_file: dict[str, list[str]]) -> set[str]:
    """Return the canonical package names in requirements files and in the quoted requirement lines of pyproject.toml."""
    names = set()
    for path, lines in lines_by_file.items():
        if re.search(r"(^|/)requirements[^/]*\.(txt|in)$", path):
            names |= {re.sub(r"[-_.]+", "-", match.group(1).lower()) for line in lines if (match := REQUIREMENT.match(line))}
        elif Path(path).name == "pyproject.toml":
            names |= {re.sub(r"[-_.]+", "-", match.group(1).lower()) for line in lines if (match := PYPROJECT_REQUIREMENT.match(line))}
    return names


DOTTED_WORD = re.compile(r"[A-Za-z_]\w*(?:\.\w+)*")
IMPORT_CALLS = {"__import__", "import_module", "find_spec"}
# The program of a Python command: python, python3, python3.13 (any folder) or a shell variable named like it.
PYTHON_PROGRAM = re.compile(r"python[\d.]*|\$\{?\w*PYTHON\w*\}?", re.IGNORECASE)


def dead_prefixes(path: str, names: list[str], roots: list[str]) -> set[str]:
    """Return the dotted names a deleted Python file takes away: its module path below each import root and below none, or, for an ``__init__.py``, each
    top-level name in its package (the package itself stays importable as a namespace)."""
    from scripts.quality.typecheck_importers import module_of

    modules = {module_of(path, roots), module_of(path, [])} - {"__init__"}
    if Path(path).name == "__init__.py":
        return {f"{module}.{name}" for module in modules for name in names if len(name) >= 3 and not (name.startswith("__") and name.endswith("__"))}
    return modules


def refers_to(dotted: str, prefixes: set[str]) -> bool:
    return any(dotted == prefix or dotted.startswith(f"{prefix}.") for prefix in prefixes)


def command_modules(text: str) -> list[str]:
    """Return the modules a command written in one string runs with ``-m``, reading the interpreter options as CPython does.

    A Python program is ``python``, ``python3.13`` or a path to one, behind a launcher (``uv run python``) or not, or a shell variable named like Python.
    After it come options: ``-W`` and ``-X`` take a value (the rest of the word, or the next word), as does ``--check-hash-based-pycs``; other letters
    are flags that may share a word (``-uB``, ``-OO``); ``-m`` takes the module (attached or the next word). A word that is not an option, ``-``,
    ``--`` and ``-c`` end the options, so a later ``-m`` belongs to the script or the program, not to Python. The string is split like a shell line,
    or at spaces when its quotes do not pair.
    """
    if not GROUPED_M.search(text):
        return []
    try:
        words = shlex.split(text)
    except ValueError:
        words = text.split()
    words = [word.strip("`'\"()") for word in words]
    modules = []
    for program, word in enumerate(words):
        if not PYTHON_PROGRAM.fullmatch(Path(word).name):
            continue
        index = program + 1
        while index < len(words) and words[index].startswith("-") and words[index] not in ("-", "--"):
            option = words[index]
            if option == "--check-hash-based-pycs":
                index += 2
            elif option.startswith("--"):
                index += 1
            else:
                letters = option[1:]
                position = next((place for place, letter in enumerate(letters) if letter in "WXcm"), None)
                if position is None:
                    index += 1
                    continue
                letter, attached = letters[position], letters[position + 1 :]
                if letter == "c":
                    break
                if letter == "m":
                    value = attached or (words[index + 1] if index + 1 < len(words) else "")
                    if DOTTED_WORD.fullmatch(value.rstrip(".,;:")):
                        modules.append(value.rstrip(".,;:"))
                    break
                index += 1 if attached else 2
            continue
    return modules


def python_module_uses(tree: ast.Module, package: str, dead: dict[str, set[str]]) -> set[tuple[int, str]]:
    """Return the (line, deleted module) pairs a parsed Python file refers to.

    An import statement counts by the complete statement (continuations, parentheses, aliases; a relative import is resolved against ``package``). A name
    an import binds stands for the module it names, so an attribute read through it counts. A string that is a dotted module path counts, and so does the
    first argument of ``__import__``, ``import_module`` and ``find_spec``, the word after ``-m`` in a command list (a root module has no dot) and the
    word after ``-m`` in a command written as one string (``command_modules``). A name that no import bound stands for nothing.

    Known limits, each judged not to hide a reader in this repository: a name stays bound for the whole file, so an attribute read through a name that
    another import rebinds is read as the last import says; a bare ``import util`` beside ``util.py`` (run as a script) names no package, so it is not
    matched to ``pkg.util``; a deleted ``__init__.py`` takes away only the functions and classes it defines, not the names it imports; ``from pkg import *``
    binds nothing; a path without ``.py`` (``app/util``) in a configuration file is not read as a module; a runtime alias of a package
    (config/quality/dependency_runtimes.json) is not mapped back to its folder; a docstring that is only a dotted module path counts as a string.
    """
    hits: set[tuple[int, str]] = set()
    bound: dict[str, str] = {}

    def check(line: int, dotted: str) -> None:
        hits.update((line, module) for module, prefixes in dead.items() if refers_to(dotted, prefixes))

    def text(node: ast.expr) -> str | None:
        return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None

    parts = package.split(".") if package else []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.partition(".")[0]
                bound[alias.asname or top] = alias.name if alias.asname else top
                check(node.lineno, alias.name)
        elif isinstance(node, ast.ImportFrom) and node.level <= len(parts):  # A relative import above the top package is no import of a module.
            anchor = parts[: len(parts) - (node.level - 1)] if node.level else []
            base = ".".join([*anchor, *([node.module] if node.module else [])])
            check(node.lineno, base)
            for alias in (alias for alias in node.names if alias.name != "*"):
                bound[alias.asname or alias.name] = f"{base}.{alias.name}" if base else alias.name
                check(node.lineno, bound[alias.asname or alias.name])
        elif isinstance(node, ast.Attribute):
            chain: list[str] = []
            receiver: ast.expr = node
            while isinstance(receiver, ast.Attribute):
                chain.append(receiver.attr)
                receiver = receiver.value
            if isinstance(receiver, ast.Name) and receiver.id in bound:
                check(node.lineno, ".".join([bound[receiver.id], *reversed(chain)]))
        elif isinstance(node, ast.Call) and node.args and text(node.args[0]) is not None:
            called = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
            if called in IMPORT_CALLS:
                check(node.lineno, str(text(node.args[0])))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            word = node.value.partition(":")[0]
            if "." in word and DOTTED_WORD.fullmatch(word):
                check(node.lineno, word)
            for module in command_modules(node.value):
                check(node.lineno, module)
        elif isinstance(node, ast.List | ast.Tuple):
            for flag, item in zip(node.elts, node.elts[1:], strict=False):
                if text(flag) == "-m" and text(item) is not None:
                    check(item.lineno, str(text(item)))
    return hits


def module_text(prefixes: set[str]) -> re.Pattern[str]:
    """Return the pattern for a line of text (not Python) that names a deleted module: its full dotted path, or ``-m`` and a root module's name."""
    dotted = "|".join(re.escape(prefix) for prefix in sorted(prefixes) if "." in prefix) or "(?!)"
    command = "|".join(re.escape(prefix) for prefix in sorted(prefixes)) or "(?!)"
    return re.compile(rf"(?<![\w.])(?:{dotted})(?!\w)|(?<![\w-])-m\s+(?:{command})(?![\w.-])")


def deleted_module_findings(dead: dict[str, set[str]], files: dict[str, list[str]], roots: list[str], allowed: list[tuple[str, str]]) -> list[Finding]:
    """Find the remaining references to the deleted Python modules in ``dead`` (display name to dotted prefixes).

    A Python file is read as a syntax tree (``python_module_uses``) and a text file, or a Python file that does not parse, by line (``module_text``).
    """
    from scripts.quality.typecheck_importers import module_of

    patterns = {module: module_text(prefixes) for module, prefixes in dead.items()}
    stems = {prefix.rpartition(".")[2] for prefixes in dead.values() for prefix in prefixes}
    findings: list[Finding] = []
    for path, lines in files.items():
        if any(kind == "script" and fnmatch.fnmatch(path, glob) for kind, glob in allowed):
            continue
        uses: set[tuple[int, str]] | None = None
        if path.endswith(".py"):
            source = "\n".join(lines)
            if not any(stem in source for stem in stems):
                continue
            try:
                module = module_of(path, roots)
                uses = python_module_uses(ast.parse(source, filename=path), module if path.endswith("__init__.py") else module.rpartition(".")[0], dead)
            except SyntaxError:
                uses = None
        if uses is None:
            uses = {(number, module) for number, line in enumerate(lines, 1) for module, pattern in patterns.items() if pattern.search(line)}
        for number, module in sorted(uses):
            fix = f"remove or update the reference, or add 'script {path} -- <why the reference stays> -- <expiry>' to {CLEANUP_ALLOWLIST}"
            findings.append(Finding(f"{path}:{number}", f"{module} was removed but is still referenced", CLEANUP_RULE, fix))
    return findings


HEREDOC_START = re.compile(r"<<-?\s*([A-Za-z_]\w*)\s*$")


def hcl_code(lines: list[str]) -> list[str]:
    """Return Terraform lines with the comments (``#``, ``//`` and ``/* */``) and the bodies of heredocs blanked, so only real HCL syntax is left.

    A comment sign inside a quoted string, also inside an interpolation, starts no comment. The line count stays the same.
    """
    code: list[str] = []
    heredoc, in_block = "", False
    for line in lines:
        if heredoc:
            heredoc = "" if line.strip() == heredoc else heredoc
            code.append("")
            continue
        text, index, depth, quoted = "", 0, 0, False
        while index < len(line):
            char, pair = line[index], line[index : index + 2]
            step = 1
            if in_block:
                in_block = pair != "*/"
                step = 1 if in_block else 2
            elif quoted and char == "\\":
                text += pair
                step = 2
            elif quoted:
                if pair == "${":
                    depth += 1
                    text += pair
                    step = 2
                else:
                    depth -= 1 if char == "}" and depth else 0
                    quoted = not (char == '"' and not depth)
                    text += char
            elif pair == "/*":
                in_block, step = True, 2
            elif char == "#" or pair == "//":
                break
            else:
                quoted = char == '"'
                text += char
            index += step
        start = HEREDOC_START.search(text)
        heredoc = start.group(1) if start else ""
        code.append(text)
    return code


STRUCTURED_SUFFIXES = {".json", ".yaml", ".yml", ".toml"}
PATH_WORD = re.compile(r"[\w.-]*/[\w./-]*|[\w-]+\.(?:md|py|txt|json|ya?ml|toml|sh|sql|tf)\b")
LITERAL_TOKENS = {tokenize.STRING, tokenize.FSTRING_MIDDLE}


def python_literals(lines: list[str], rewrite: Callable[[str], str], comments: bool = False, drop_unread: bool = False) -> list[str]:
    """Return the Python lines with the text of each string literal (and each comment, with ``comments``) replaced by ``rewrite`` of it.

    ``rewrite`` returns text of the same length. Tokens read before a tokenizer error count, so a file that does not parse is still read as far as it goes.
    With ``drop_unread`` the text after the last token read is blanked, because a string in it could not be told from code.
    """
    rows = [list(line) for line in lines]
    kinds = LITERAL_TOKENS | ({tokenize.COMMENT} if comments else set())
    read_to = (1, 0)
    try:
        for token in tokenize.generate_tokens(io.StringIO("\n".join(lines) + "\n").readline):
            read_to = token.end
            if token.type not in kinds:
                continue
            (first, start), (last, end) = token.start, token.end
            for row in range(first, last + 1):
                begin, stop = start if row == first else 0, end if row == last else len(rows[row - 1])
                rows[row - 1][begin:stop] = list(rewrite("".join(rows[row - 1][begin:stop])))
    except (tokenize.TokenError, SyntaxError):
        if drop_unread:
            for number in range(read_to[0], len(rows) + 1):
                begin = read_to[1] if number == read_to[0] else 0
                rows[number - 1][begin:] = list(blanked("".join(rows[number - 1][begin:])))
    return ["".join(row) for row in rows]


def blanked(text: str) -> str:
    return re.sub(r"[^\n]", " ", text)


def without_paths(text: str) -> str:
    return PATH_WORD.sub(lambda match: " " * len(match.group()), text)


def python_declarations(lines: list[str]) -> set[str]:
    """Return the names Python code declares: a function, class, parameter, assignment or annotated target, or attribute store.

    Reading a name (an attribute access, a string key, a call keyword or an import) declares nothing. A file that does not parse is read by line for
    definitions and assignments, with its strings and comments blanked and the text after a tokenizer error left out.
    """
    try:
        tree = ast.parse("\n".join(lines))
    except SyntaxError:
        view = "\n".join(python_literals(lines, blanked, comments=True, drop_unread=True))
        return set(PY_DEFINITION.findall(view)) | set(PY_ASSIGNED.findall(view))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.arg):
            names.add(node.arg)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.add(node.id)
        elif isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Store):
            names.add(node.attr)
    return names


@functools.cache
def top_level_in(text: str) -> frozenset[str]:
    """``python_top_level`` of one file text, kept for the run like ``declared_in``."""
    return frozenset(PY_TOP_LEVEL.findall("\n".join(python_literals(text.split("\n"), blanked, comments=True, drop_unread=True))))


def python_top_level(lines: list[str]) -> frozenset[str]:
    """Return the functions and classes a Python file defines at module level, read without its strings, its comments and the text after a tokenizer error."""
    return top_level_in("\n".join(lines))


def hcl_declarations(lines: list[str]) -> set[str]:
    """Return the names Terraform code declares: an argument or attribute, a nested block and the labels of a declared block.

    Comments and heredocs declare none.
    """
    code = hcl_code(lines)
    names = {key for line in code if (key := config_key(line))}
    names |= {block.group(1) for line in code if (block := TF_NESTED_BLOCK.match(line))}
    return names | {label for match in TF_BLOCK.findall("\n".join(code)) for label in match[1:] if label}


@functools.cache
def blocks_in(text: str) -> frozenset[tuple[str, str, str]]:
    """``hcl_blocks`` of one file text, kept for the run like ``declared_in``."""
    return frozenset(TF_BLOCK.findall("\n".join(hcl_code(text.split("\n")))))


def hcl_blocks(lines: list[str]) -> frozenset[tuple[str, str, str]]:
    """Return the (kind, name, second name) of each block Terraform code declares, not counting a comment or a heredoc."""
    return blocks_in("\n".join(lines))


@functools.cache
def env_names_used(code: str, config: str) -> frozenset[str]:
    """The environment variables that the text ``code`` of the Python files reads or the text ``config`` of the other files uses, kept for the run."""
    return frozenset(ENV_READ.findall(code)) | {a or b for a, b in ENV_USE.findall(config)}


@functools.cache
def structured_declarations(path: str, text: str) -> tuple[frozenset[str], frozenset[str]] | None:
    """Return the keys and the ``$id`` values of a JSON, YAML or TOML document at any depth, decoded, whatever its indentation or line breaks.

    None means text that does not parse. A YAML block scalar or a JSON string that holds a key-like text declares no key.
    """
    suffix = Path(path).suffix
    yaml = importlib.import_module("yaml")
    try:
        if suffix == ".json":
            documents = [json.loads(text)]
        elif suffix in (".yaml", ".yml"):
            documents = list(yaml.safe_load_all(text))
        else:
            documents = [tomllib.loads(text)]
    except (ValueError, yaml.YAMLError, RecursionError, MemoryError):
        return None
    keys: set[str] = set()
    ids: set[str] = set()
    pending = list(documents)
    while pending:
        node = pending.pop()
        if isinstance(node, dict):
            keys |= {str(key) for key in node}
            ids |= {value for key, value in node.items() if key == "$id" and isinstance(value, str)}
            pending.extend(node.values())
        elif isinstance(node, list):
            pending.extend(node)
    return frozenset(keys), frozenset(ids)


def declared_names(path: str, lines: list[str]) -> set[str]:
    """Return every name the file declares as its own, read by the syntax of its kind.

    The one model of this check: a name is *removed* when a changed or deleted file declared it before and no version of that file after the change
    does. It is *live* when any remaining tracked file declares it as its own (this function). Every other mention in a file that describes current
    behavior is a *reference* to the removed thing. A declaration is a key or ``$id`` of a parsed JSON, YAML or TOML document
    (``structured_declarations``), an argument, nested block or block label of Terraform code without its comments and heredocs (``hcl_declarations``),
    or a function, class, parameter, assignment or field of Python code without its strings and comments (``python_declarations``). A document that
    does not parse is read by line. A written value (a dict literal key, a call keyword, a string) and a quoted example declare nothing, and a path or
    a file name that holds the word is no reference to a key (``without_paths``).
    """
    suffix = Path(path).suffix
    if suffix in STRUCTURED_SUFFIXES:
        parsed = structured_declarations(path, "\n".join(lines))
        if parsed is not None:
            return set(parsed[0] | parsed[1])
        ids = {decoded_json_string(raw) for raw in SCHEMA_ID.findall("\n".join(lines))} if suffix == ".json" else set()
        return {key for line in lines if (key := config_key(line))} | ids
    if suffix in TERRAFORM_SUFFIXES:
        return hcl_declarations(lines)
    if suffix == ".py":
        return python_declarations(lines)
    return {key for line in lines if (key := config_key(line))} if suffix in CONFIG_SUFFIXES else set()


@functools.cache
def declared_in(path: str, text: str) -> frozenset[str]:
    """``declared_names`` of one file text, kept for the run: a range of commits asks about the same unchanged files once per commit."""
    return frozenset(declared_names(path, text.split("\n")))


def live_names(files: dict[str, list[str]], names: set[str]) -> set[str]:
    """Return the ``names`` that some remaining file declares as its own (``declared_names``).

    Only a file that holds a name is read. A structured file that holds a backslash is read too: an escape can spell a name that its text does not hold.
    """
    live: set[str] = set()
    for path, lines in files.items():
        text = "\n".join(lines)
        if not any(name in text for name in names - live) and not ("\\" in text and Path(path).suffix in STRUCTURED_SUFFIXES):
            continue
        live |= declared_in(path, text) & names
    return live


def decoded_json_string(raw: str) -> str:
    """Return the value of the JSON string whose characters between the quotes are ``raw``, or ``raw`` itself when it is no valid JSON string."""
    try:
        decoded = json.loads(f'"{raw}"')
    except ValueError:
        return raw
    return decoded if isinstance(decoded, str) else raw


EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"


def diff_steps(per_commit: bool) -> list[list[str]]:
    """The diffs the check reads: the staged one, or in CI the net diff of the pushed range, or with ``per_commit`` one per commit of it.

    A merge is read against its first parent. One diff per commit sees a name that a branch adds and a later commit removes, which the net diff hides.
    It costs a pass per commit, so only hosted CI asks.
    """
    if "PRE_COMMIT_FROM_REF" not in os.environ:
        return [["--cached"]]
    start, end = os.environ["PRE_COMMIT_FROM_REF"], os.environ["PRE_COMMIT_TO_REF"]
    if not per_commit:
        return [[start, end]]
    listing = git("rev-list", "--parents", "--reverse", f"{start}..{end}").splitlines()
    return [[f"{fields[0]}^" if fields[1:] else EMPTY_TREE, fields[0]] for fields in (line.split() for line in listing)]


def changed_paths(refs: list[str]) -> list[str]:
    """Return the paths one diff modified or deleted, also when it only added lines to them."""
    return git("diff", *refs, "--name-only", "--diff-filter=MD").splitlines()


def before_texts(paths: list[str], old_ref: str) -> dict[str, list[str]]:
    """Return the lines before the change of each changed or deleted file whose syntax this check reads (structured, Terraform and Python files)."""
    before: dict[str, list[str]] = {}
    for path in paths:
        if Path(path).suffix in STRUCTURED_SUFFIXES | {".tf", ".py"}:
            data = git_blob(f"{old_ref}:{path}")
            if (codec := text_codec(data)) is not None:
                before[path] = text_lines(data.decode(codec))
    return before


def removed_declarations(before: dict[str, list[str]], files: dict[str, list[str]], deleted: list[str]) -> tuple[set[str], set[str], set[str]]:
    """Return the keys, the ``$id`` values and the paths read, for what the change took away: declared in a file before, not by the same file after.

    The keys of a deleted file are left out: they are often data fields that code still writes. A workflow or action file is not read here, because the
    names of its inputs belong to the action that takes them (``input_line_numbers``). Nor is a file whose old or new text does not parse.
    """
    keys: set[str] = set()
    ids: set[str] = set()
    read: set[str] = set()
    for path, lines in before.items():
        if Path(path).suffix not in STRUCTURED_SUFFIXES or is_workflow_file(path):
            continue
        old = structured_declarations(path, "\n".join(lines))
        now = structured_declarations(path, "\n".join(files[path])) if path in files else (frozenset[str](), frozenset[str]())
        if old is None or now is None:
            continue
        read.add(path)
        ids |= old[1] - now[1]
        keys |= old[0] - now[0] if path not in deleted else set()
    return keys, ids, read


def decoded_json_line(line: str) -> str:
    """Return a JSON line with each escaped string written out in plain characters, so a reference spelled with an escape is found."""

    def plain(match: re.Match[str]) -> str:
        value = match.group("value")
        return value if "\\" not in value else json.dumps(decoded_json_string(value[1:-1])).replace("\\n", " ")

    return JSON_STRING.sub(lambda match: plain(match) + (match.group("key") or ""), line)


def file_name_pattern(name: str) -> re.Pattern[str]:
    """Return the pattern for a whole file name or id: a longer name that begins or ends the same way, or carries a dotted suffix, is another one."""
    return re.compile(rf"(?<![\w.-]){re.escape(name)}(?![\w-]|\.\w)")


def enclosed(line: str, index: int) -> bool:
    """Whether the character at ``index`` of a shell line lies inside quotes, backquotes or parentheses, read from the start of the line."""
    quote = ""
    depth = 0
    escaped = False
    for character in line[:index]:
        if escaped:
            escaped = False
        elif character == "\\" and quote != "'":
            escaped = True
        elif quote:
            quote = "" if character == quote else quote
        elif character in "'\"`":
            quote = character
        elif character == "(":
            depth += 1
        elif character == ")":
            depth = max(depth - 1, 0)
    return bool(quote) or depth > 0


def live_path_reference(line: str, pattern: re.Pattern[str], referrer: str, tracked: set[str], deleted: set[str]) -> bool:
    """Whether every match of a removed file name in ``line`` sits in a path that resolves to one tracked file that still exists.

    The path is read from the repository root and from the folder of the referring file. A path that resolves to a deleted file is a reference to the
    removed name, even when it also resolves to a live file: which one runs depends on the folder the command starts from. Two live files make it
    ambiguous too. An absolute path, such as a path inside an image, resolves to none, so it stays a reference to the removed name. After a ``cd`` or
    ``pushd`` earlier on the line the path is read only from the folder those changes lead to (from the repository root and from the folder of the referring
    file), and a change to an absolute folder resolves it to none. A change inside quotes, backquotes or parentheses may not change the folder of the rest
    of the line, so the path after it resolves to none either.
    """
    found = list(pattern.finditer(line))
    for match in found:
        start, end = match.start(), match.end()
        while start > 0 and re.fullmatch(r"[\w./-]", line[start - 1]):
            start -= 1
        while end < len(line) and re.fullmatch(r"[\w./-]", line[end]):
            end += 1
        token = line[start:end].rstrip(".")
        found_changes = list(FOLDER_CHANGE.finditer(line[:start]))
        if any(enclosed(line, change.start()) for change in found_changes):
            return False
        folder = functools.reduce(posixpath.join, [change.group(2) for change in found_changes], "")
        if folder.startswith("/"):
            return False
        bases = ("", posixpath.dirname(referrer))
        resolved = {posixpath.normpath(posixpath.join(base, folder, token)) for base in bases}
        if token.startswith("/") or resolved & deleted or len(resolved & tracked) != 1:
            return False
    return bool(found)


def lost_flags(before: dict[str, list[str]], files: dict[str, list[str]]) -> dict[str, set[str]]:
    """Return each flag that an edited script lost, with the scripts that lost it: defined in the file before and in no definition of the same file now.

    A deleted script loses none: its file name and its module already mark every command that runs it (``deleted_module_findings``).
    """
    lost: dict[str, set[str]] = {}
    for path, lines in before.items():
        kept = files.get(path, [])
        if path.endswith(".py") and path in files:
            for flag in set(FLAG.findall("\n".join(lines))) - set(FLAG.findall("\n".join(kept))):
                lost.setdefault(flag, set()).add(path)
    return lost


def flag_pattern(flag: str, scripts: set[str]) -> re.Pattern[str]:
    """Return the pattern of a line that holds ``flag`` and names one of ``scripts``.

    A name is whole: not preceded by a word character, ``.``, ``/`` or ``-``, and not followed by a word character, ``/``, ``-`` or a dot and a word character,
    so ``run_x.py`` is not in ``prerun_x.py``, ``run_x.pyc``, ``run_x.py.bak`` or ``run_x.py/child``. A script is named by its file name (also behind ``./``),
    its repository path (also behind ``./`` or an absolute folder path) or its dotted module. The flag is whole too: not preceded by a word character or ``-``
    and not followed by a word character or ``-``, so ``--port`` is not in ``--portable`` or ``---port``. A command split over several lines is not seen. An
    absolute path with a space in a folder name, quoted or shell-escaped, is not seen (accepted limit, owner, Nov 20 2026).
    """
    paths, names = {re.escape(path) for path in scripts}, {re.escape(Path(path).name) for path in scripts}
    modules = {re.escape(path.removesuffix(".py").replace("/", ".")) for path in scripts}
    script = rf"(?:(?:\./|/(?:[\w.~-]+/)*)?(?:{'|'.join(sorted(paths))})|(?:\./)?(?:{'|'.join(sorted(names))})|{'|'.join(sorted(modules))})"
    return re.compile(rf"^(?=.*(?<![\w-]){re.escape(flag)}(?![\w-]))(?=.*(?<![\w./-]){script}(?![\w/-]|\.\w))")


class Unreadable(Exception):
    """A file, or a text of one, that a check must read cannot be read or parsed. The check names the file and blocks the commit."""


class ShellError(ValueError):
    """Shell text that does not lex: a quote or a substitution that is never closed, a here document that never ends, or nesting past its limit."""


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """The object of ``STRICT_JSON``: one that holds a key twice is no object the check can read, since a reader would see only one of the values."""
    if len({key for key, _ in pairs}) != len(pairs):
        raise ValueError("a key is repeated")
    return dict(pairs)


def refuse_constant(name: str) -> Any:
    """The constants of ``STRICT_JSON``: NaN, Infinity and -Infinity are no JSON numbers (RFC 8259), so a text that holds one is no JSON."""
    raise ValueError(f"{name} is no JSON number")


# The one decoder of every JSON text that the removed task ID check reads: the standard decoder with the two refusals above.
STRICT_JSON = json.JSONDecoder(object_pairs_hook=unique_object, parse_constant=refuse_constant)


def inventory_ids(text: str) -> frozenset[str]:
    """The task IDs of one text of the task ID inventory, ``{"dags": {<DAG ID>: [<task ID>, ...]}}``; any other shape or a text that is no strict JSON
    (``STRICT_JSON``) raises ``Unreadable``."""
    try:
        data = STRICT_JSON.decode(text)
    except (ValueError, RecursionError, MemoryError) as error:
        raise Unreadable(f"not JSON: {type(error).__name__}") from error
    dags = data.get("dags") if isinstance(data, dict) else None
    if not isinstance(dags, dict) or not all(isinstance(ids, list) and all(isinstance(task, str) for task in ids) for ids in dags.values()):
        raise Unreadable('not {"dags": {<DAG ID>: [<task ID>, ...]}}')
    return frozenset(task for ids in dags.values() for task in ids)


def removed_task_ids(refs: list[str], files: dict[str, list[str]]) -> set[str]:
    """The task IDs that the inventory of the old side of one diff lists and the inventory of the tree now lists in no DAG.

    The inventory is the only declaration the check reads: Airflow's own load of the DAGs writes it, so a removed task is a diff of the file and no source
    code is searched for a declaration. A diff that leaves the file alone, or that adds it, removes no task. A deleted file, or a version of the file that is
    not the inventory, raises ``Unreadable``: the removed tasks cannot be known.
    """
    old_ref = refs[0] if len(refs) == 2 else "HEAD"
    tree = run_command("git", ["ls-tree", old_ref, "--", TASK_INVENTORY], check=False)
    if not git("diff", *refs, "--no-renames", "--name-only", "--", TASK_INVENTORY).strip() or tree.returncode or not tree.stdout.strip():
        return set()
    if TASK_INVENTORY not in files:
        raise Unreadable("the task ID inventory was deleted, so no removed ID can be found")
    versions: dict[str, Callable[[], str]] = {
        "committed": lambda: git_blob(f"{old_ref}:{TASK_INVENTORY}").decode("utf-8"),
        "staged": lambda: "\n".join(files[TASK_INVENTORY]),
    }
    ids: dict[str, frozenset[str]] = {}
    for version, read in versions.items():
        try:
            ids[version] = inventory_ids(read())
        except (Unreadable, UnicodeDecodeError) as error:
            raise Unreadable(f"cannot be read as the task ID inventory ({version} version: {error})") from error
    return set(ids["committed"] - ids["staged"])


def merge_references(found: References, part: References, shift: int) -> None:
    """Add the references of ``part`` to ``found``, each line moved down by ``shift`` lines."""
    for token, numbers in part.items():
        found.setdefault(token, []).extend(number + shift for number in numbers)


def after_single(text: str, start: int) -> int:
    """The index after the single quote that closes the one opened just before ``start``."""
    end = text.find("'", start)
    if end < 0:
        raise ShellError("a single quote is never closed")
    return end + 1


def after_backtick(text: str, start: int) -> int:
    """The index after the backtick that closes the one opened just before ``start``."""
    index = start
    while index < len(text):
        if text[index] == "\\":
            index += 2
        elif text[index] == "`":
            return index + 1
        else:
            index += 1
    raise ShellError("a backtick is never closed")


def after_double(text: str, start: int, depth: int) -> int:
    """The index after the double quote that closes the one opened just before ``start``; a substitution inside may hold quotes of its own."""
    index = start
    while index < len(text):
        if text[index] == "\\":
            index += 2
        elif text[index] == '"':
            return index + 1
        elif text.startswith("$(", index):
            index = after_substitution(text, index + 2, depth + 1)
        elif text[index] == "`":
            index = after_backtick(text, index + 1)
        else:
            index += 1
    raise ShellError("a double quote is never closed")


def after_substitution(text: str, start: int, depth: int) -> int:
    """The index after the parenthesis that closes the ``$(`` whose body starts at ``start``."""
    if depth > SHELL_DEPTH:
        raise ShellError("command substitutions nest too deeply")
    index, parens = start, 1
    while index < len(text):
        char = text[index]
        if char == "\\":
            index += 2
        elif char == "'":
            index = after_single(text, index + 1)
        elif char == '"':
            index = after_double(text, index + 1, depth)
        elif char == "`":
            index = after_backtick(text, index + 1)
        elif char == "#" and text[index - 1 : index] in ("", " ", "\t", "\n", ";", "|", "&", "("):
            end = text.find("\n", index)
            index = len(text) if end < 0 else end
        else:
            parens += (char == "(") - (char == ")")
            index += 1
            if parens == 0:
                return index
    raise ShellError("a command substitution is never closed")


def ansi_c(body: str) -> str:
    """The text of the body of an ANSI-C quote (``$'...'``) as bash reads it: each backslash escape stands for its character, and one that stands for NUL ends
    the text, since bash passes a word as a C string."""
    out, index = [], 0
    while index < len(body):
        if body[index] != "\\" or index + 1 >= len(body):
            out.append(body[index])
            index += 1
        elif body[index + 1] in ANSI_C_ESCAPES:
            out.append(ANSI_C_ESCAPES[body[index + 1]])
            index += 2
        elif number := ANSI_C_NUMBER.match(body, index + 1):
            octal, hexa, short, long, control = number.groups()
            if control is not None:
                character = chr(ord(control.upper()) ^ 0x40) if control != "?" else "\x7f"
            else:
                code = int(octal, 8) if octal else int(hexa or short or long, 16)
                character = chr(code) if code <= 0x10FFFF else "\ufffd"
            if character == "\0":
                break
            out.append(character)
            index = number.end()
        else:
            out.append(body[index : index + 2])
            index += 2
    return "".join(out)


def shell_commands(text: str, depth: int = 0, placeholders: bool = False) -> list[tuple[int, list[str]]]:
    """The commands of a shell text as (line, words): quotes and escapes are removed from each word, as a shell does (an ANSI-C quote ``$'...'`` gives the
    characters its escapes stand for), and a command ends at ``;``, ``&``, ``|``, a parenthesis or a line end. A substitution (``$(...)`` or backticks) is
    read as commands of its own and leaves one placeholder in its word; so is a process substitution (``<(...)``, ``>(...)``). A redirection (``>file``,
    ``2>&1``, ``<<<text``) is no word: its operator, its descriptor and its target are left out, so the word after it is the next argument. The descriptor is
    the word glued before the operator only where bash reads it so (``DESCRIPTOR``): an unquoted number or ``{name}`` before an operator that does not start
    with ``&``. Any other word glued before an operator (``'123'>file``, ``123&>file``) is an argument.

    A comment, and the body of a here document, are data and give no words. A quote, a substitution or a here document that never ends, a redirection with no
    target, a here document with no delimiter and nesting past ``SHELL_DEPTH`` raise ``ShellError``: the text is never read as if it were clean. Parameter
    expansions are not resolved. With ``placeholders`` (a Markdown code span, prose that names a ``<value>``), a redirection may lack its target.
    """
    if depth > SHELL_DEPTH:
        raise ShellError("command substitutions nest too deeply")
    commands: list[tuple[int, list[str]]] = []
    words: list[str] = []
    word: list[str] = []
    state = {"open": 0, "line": 1, "begin": 1, "first": 1, "target": 0, "plain": 1}
    pending: list[tuple[str, bool]] = []

    def add(part: str, plain: bool = True) -> None:
        if not state["open"]:
            state["open"], state["begin"], state["plain"] = 1, state["line"], 1
        state["plain"] &= plain
        word.append(part)

    def end_word() -> None:
        if state["open"] and state["target"]:
            word.clear()
            state["open"] = state["target"] = 0
        elif state["open"]:
            if not words:
                state["first"] = state["begin"]
            words.append("".join(word))
            word.clear()
            state["open"] = 0

    def end_command() -> None:
        end_word()
        if state["target"] and not placeholders:
            raise ShellError("a redirection has no target")
        state["target"] = 0
        if words:
            commands.append((state["first"], list(words)))
            words.clear()

    def inner(body: str, at: int) -> None:
        commands.extend((at + number - 1, found) for number, found in shell_commands(body, depth + 1, placeholders))

    def double(body: str) -> str:
        out, index = [], 0
        while index < len(body):
            if body[index] == "\\" and body[index + 1 : index + 2] in ('"', "\\", "$", "`"):
                out.append(body[index + 1])
                index += 2
            elif body[index] == "\\" and body[index + 1 : index + 2] == "\n":
                index += 2
            elif body.startswith("$(", index):
                stop = after_substitution(body, index + 2, depth + 1)
                inner(body[index + 2 : stop - 1], state["line"] + body.count("\n", 0, index))
                out.append("\0")
                index = stop
            elif body[index] == "`":
                stop = after_backtick(body, index + 1)
                inner(body[index + 1 : stop - 1].replace("\\`", "`"), state["line"] + body.count("\n", 0, index))
                out.append("\0")
                index = stop
            else:
                out.append(body[index])
                index += 1
        return "".join(out)

    index, size = 0, len(text)
    while index < size:
        char = text[index]
        if char == "\n":
            end_command()
            state["line"] += 1
            index += 1
            while pending:
                delimiter, strip = pending.pop(0)
                while True:
                    if index >= size:
                        raise ShellError("a here document never ends")
                    end = text.find("\n", index)
                    end = size if end < 0 else end
                    row = text[index:end]
                    index = min(end + 1, size)
                    state["line"] += 1
                    if (row.lstrip("\t") if strip else row) == delimiter:
                        break
        elif char == "\\":
            if text.startswith("\n", index + 1):
                state["line"] += 1
            else:
                add(text[index + 1 : index + 2], False)
            index += 2
        elif char == "#" and not state["open"]:
            end = text.find("\n", index)
            index = size if end < 0 else end
        elif char == "'":
            end = after_single(text, index + 1)
            add(text[index + 1 : end - 1], False)
            state["line"] += text.count("\n", index, end)
            index = end
        elif char == '"':
            end = after_double(text, index + 1, depth)
            add(double(text[index + 1 : end - 1]), False)
            state["line"] += text.count("\n", index, end)
            index = end
        elif text.startswith(("$(", "<(", ">("), index):
            end = after_substitution(text, index + 2, depth)
            inner(text[index + 2 : end - 1], state["line"])
            add("\0", False)
            state["line"] += text.count("\n", index, end)
            index = end
        elif char == "`":
            end = after_backtick(text, index + 1)
            inner(text[index + 1 : end - 1].replace("\\`", "`"), state["line"])
            add("\0", False)
            state["line"] += text.count("\n", index, end)
            index = end
        elif text.startswith("$'", index):
            end = index + 2
            while end < size and text[end] != "'":
                end += 2 if text[end] == "\\" else 1
            if end >= size:
                raise ShellError("a single quote is never closed")
            add(ansi_c(text[index + 2 : end]), False)
            index = end + 1
        elif text.startswith('$"', index):
            index += 1
        elif char in "<>" or text.startswith("&>", index):
            if state["target"] and not state["open"] and not placeholders:
                raise ShellError("a redirection has no target")
            if state["open"] and state["plain"] and char != "&" and DESCRIPTOR.fullmatch("".join(word)):
                word.clear()
                state["open"] = 0
            end_word()
            if text.startswith("<<", index) and not text.startswith("<<<", index):
                begin = index + 2
                strip = text.startswith("-", begin)
                begin += strip
                while text[begin : begin + 1] in (" ", "\t") and begin < size:
                    begin += 1
                if text[begin : begin + 1] in ("'", '"') and begin < size:
                    end = text.find(text[begin], begin + 1)
                    if end < 0:
                        raise ShellError("a quote of a here document delimiter is never closed")
                    delimiter, index = text[begin + 1 : end], end + 1
                else:
                    end = begin
                    while end < size and text[end] not in SHELL_METACHARACTERS:
                        end += 1
                    if end == begin:
                        raise ShellError("a here document has no delimiter")
                    delimiter, index = text[begin:end].replace("\\", ""), end
                pending.append((delimiter, strip))
            else:
                operator = REDIRECTION.match(text, index)
                index = operator.end() if operator else index + 1
                state["target"] = 1
        elif char in ";&|()":
            end_command()
            index += 1
        elif char in SHELL_METACHARACTERS:
            end_word()
            index += 1
        else:
            add(char)
            index += 1
    end_command()
    if pending:
        raise ShellError("a here document never ends")
    return commands


def after_options(arguments: list[str], start: int, letters: str, names: frozenset[str] = frozenset()) -> int:
    """The index of the first operand among ``arguments`` from ``start``: an option starts with ``-``, ``--`` ends the options, and an option letter of
    ``letters`` that ends its word (``-u name``) or a long option of ``names`` without ``=`` takes the next word as its value."""
    index = start
    while index < len(arguments):
        word = arguments[index]
        if word == "--":
            return index + 1
        if not word.startswith("-") or word == "-":
            return index
        index += 1
        if word.startswith("--"):
            index += word in names
            continue
        for position, letter in enumerate(word[1:], 2):
            if letter in letters:
                index += position == len(word)
                break
    return index


def option_values(arguments: list[str], letter: str, names: tuple[str, ...], letters: str) -> list[str]:
    """The values of one option anywhere among ``arguments`` before ``--``: ``-c VALUE``, ``-cVALUE``, a cluster that ends in the letter (``-lc VALUE``),
    ``--name VALUE`` and ``--name=VALUE``. ``letters`` are the other option letters that take a value: one ends its cluster."""
    values, index = [], 0
    while index < len(arguments):
        word = arguments[index]
        index += 1
        if word == "--":
            break
        option, equals, value = word.partition("=")
        if option in names:
            values += [value] if equals else arguments[index : index + 1]
            index += not equals
        elif word.startswith("-") and not word.startswith("--"):
            for position, found in enumerate(word[1:], 2):
                if found == letter or found in letters:
                    attached = word[position:]
                    value_words = [attached] if attached else arguments[index : index + 1]
                    index += not attached
                    values += value_words if found == letter else []
                    break
    return values


def shell_text(arguments: list[str]) -> list[str]:
    """The text that a shell runs: with ``-c`` among its options, its first operand. ``-o`` and ``-O`` take the next word, as do ``--rcfile`` and
    ``--init-file``; ``-`` and ``--`` end the options."""
    index, runs = 0, False
    while index < len(arguments) and arguments[index][:1] in ("-", "+") and arguments[index] not in ("-", "--"):
        word = arguments[index]
        index += 1
        if word.startswith("--"):
            index += word in ("--rcfile", "--init-file")
            continue
        runs = runs or (word[0] == "-" and "c" in word[1:])
        index += ("o" in word[1:]) + ("O" in word[1:])
    index += index < len(arguments) and arguments[index] in ("-", "--")
    return arguments[index : index + 1] if runs else []


def ssh_text(arguments: list[str]) -> list[str]:
    """The remote command of ssh: the words after the host and the options, joined by spaces as ssh joins them."""
    host = after_options(arguments, 0, SSH_VALUES)
    start = after_options(arguments, host + 1, SSH_VALUES)
    return [" ".join(arguments[start:])] if start < len(arguments) else []


def flock_text(arguments: list[str]) -> list[str]:
    """The command of flock: the value of ``-c``, or the command its operands name after the lock file (``named_command``)."""
    named = named_command("flock", arguments)
    return executed_texts(named[1]) if named else option_values(arguments, "c", ("--command",), "wE")


def watch_text(arguments: list[str]) -> list[str]:
    """The command of watch: its operands joined by spaces, which watch runs with ``sh -c``, or with ``-x`` the command they name (``named_command``)."""
    named = named_command("watch", arguments)
    start = after_options(arguments, 0, "n", frozenset({"--interval"}))
    return executed_texts(named[1]) if named else [" ".join(arguments[start:])] if start < len(arguments) else []


def long_option(name: str, given: str) -> str:
    """The long option of ``name`` that ``given`` spells: itself, or the one option it abbreviates. Another spelling raises ``ShellError``."""
    options = WRAPPER_OPTIONS[name].options
    if given in options:
        return given
    matches = [option for option in options if option.startswith("--") and option.startswith(given)]
    if len(matches) != 1:
        raise ShellError("a long option of a wrapper names no option or more than one")
    return matches[0]


def split_words(text: str) -> list[str]:
    """The words of an ``env -S`` text, split at each of ``SPLIT_SEPARATORS``, single and double quotes kept together, as env splits them. A text with a
    backslash, a ``$`` or a ``#`` (an escape, a variable or a comment of env) or a quote that is never closed raises ``ShellError``."""
    if any(char in text for char in "\\$#"):
        raise ShellError("an env -S text holds an escape, a variable or a comment")
    words: list[str] = []
    position = 0
    while position < len(text):
        token = SPLIT_TOKEN.match(text, position)
        if token is None:
            raise ShellError("a quote of an env -S text is never closed")
        if token[1] is not None:
            words.append("".join("".join(part) for part in SPLIT_PART.findall(token[1])))
        position = token.end()
    return words


def read_options(name: str, arguments: list[str]) -> tuple[list[tuple[str, str]], list[str], Vector]:
    """The options of one command of ``WRAPPER_OPTIONS`` among its ``arguments``, each with its value (empty for a flag), its operands and the words it read
    as options, each with its role (``ROLE_OPTION``, or ``ROLE_VALUE`` for a value given as its own word), as getopt reads them: ``--`` ends the options,
    a cluster of letters ends at the first that takes a value, and a long option may be abbreviated to a prefix that names one. Options end at the first
    operand unless the command permutes. The value of a split option is split into words that are read in its place (``env -S 'bash -c TEXT'``), so the
    words read hold those words and not the split option. An option the command does not have, a value given to a flag, a required value that is missing
    or a split text that ``split_words`` cannot read raises ``ShellError``: the command that runs is not known."""
    wrapper = WRAPPER_OPTIONS[name]
    rest, index = list(arguments), 0
    options: list[tuple[str, str]] = []
    operands: list[str] = []
    read: Vector = []
    while index < len(rest):
        word = rest[index]
        index += 1
        if word == "--":
            return options, operands + rest[index:], read
        if (word == "-" and wrapper.dash) or (wrapper.numeric and word[1:].isdigit() and word[:1] == "-"):
            options.append((word, ""))
            read.append((ROLE_OPTION, word))
            continue
        if not word.startswith("-") or word == "-":
            operands.append(word)
            if wrapper.permute:
                continue
            return options, operands + rest[index:], read
        if word.startswith("--"):
            given, equals, value = word.partition("=")
            option = long_option(name, given)
            kind = wrapper.options[option]
            if kind == OPTION_FLAG and equals:
                raise ShellError("a flag of a wrapper is given a value")
            if kind != OPTION_SPLIT:
                read.append((ROLE_OPTION, word))
        else:
            for position, letter in enumerate(word[1:], 2):
                option, value = f"-{letter}", word[position:]
                kind = wrapper.options.get(option, "")
                if not kind:
                    raise ShellError("a wrapper is given an option it does not have")
                if kind != OPTION_FLAG:
                    break
                options.append((option, ""))
            else:
                read.append((ROLE_OPTION, word))
                continue
            equals = value
            if kind != OPTION_SPLIT or position > 2:
                read.append((ROLE_OPTION, word if kind != OPTION_SPLIT else word[: position - 1]))
        if kind == OPTION_OPTIONAL and not equals and index < len(rest):
            kind = OPTION_VALUE
        if kind in (OPTION_VALUE, OPTION_SPLIT) and not equals:
            if index == len(rest):
                raise ShellError("an option of a wrapper that takes a value is given none")
            value = rest[index]
            index += 1
            if kind != OPTION_SPLIT:
                read.append((ROLE_VALUE, value))
        options.append((option, value))
        if kind == OPTION_SPLIT:
            rest[index:index] = split_words(value)
    return options, operands, read


def named_command(name: str, arguments: list[str]) -> tuple[list[str], list[str]] | None:
    """The arguments of a command runner that names a command, split before that command: ``runuser -u`` (its options as ``read_options`` reads them,
    then ``--``), ``flock`` without ``-c`` (after the lock file) and ``watch -x``. None when the runner names no command."""
    if name == "runuser":
        options, operands, read = read_options(name, arguments)
        return ([*(word for _, word in read), "--"], operands) if any(option in ("-u", "--user") for option, _ in options) else None
    if name == "flock" and not option_values(arguments, "c", ("--command",), "wE"):
        start = after_options(arguments, 0, "wE", frozenset({"--timeout", "--wait", "--conflict-exit-code"})) + 1
        return arguments[:start], arguments[start:]
    if name == "watch":
        start = after_options(arguments, 0, "n", frozenset({"--interval"}))
        if any(word == "--exec" or (word[:1] == "-" and word[1:2] != "-" and "x" in word) for word in arguments[:start]):
            return arguments[:start], arguments[start:]
    return None


def command_words(words: list[str]) -> Vector:
    """The words of one command as the commands it names read them, each with its role (``ROLE_HEAD`` and the rest), the one argument vector that every
    later reader reads (``operand_references``): the words before the command word, then for each wrapper (``COMMAND_WRAPPERS``) the words
    ``read_options`` read as options (each split option replaced by its words), ``--`` and its operands, and for a runner that names a command
    (``named_command``) its arguments; the command that each names is rewritten the same way. The words after the command word of the command that runs
    are its arguments; ``su`` and ``runuser`` keep their options and their values apart from their operands, as ``read_options`` reads them."""
    vector: Vector = []
    while (index := command_start(words)) < len(words):
        name = Path(words[index]).name
        vector += [*((ROLE_HEAD, word) for word in words[:index]), (ROLE_COMMAND, words[index])]
        if name in COMMAND_WRAPPERS:
            _, operands, read = read_options(name, words[index + 1 :])
            skip = WRAPPER_OPTIONS[name].operands
            vector += [*read, (ROLE_OPTION, "--"), *((ROLE_OPERAND, word) for word in operands[:skip])]
            words = operands[skip:]
            continue
        named = named_command(name, words[index + 1 :])
        if named is not None:
            vector += [(ROLE_OPERAND, word) for word in named[0]]
            words = named[1]
            continue
        if name in WRAPPER_OPTIONS:
            _, operands, read = read_options(name, words[index + 1 :])
            return [*vector, *read, (ROLE_OPTION, "--"), *((ROLE_ARGUMENT, word) for word in operands)]
        return [*vector, *((ROLE_ARGUMENT, word) for word in words[index + 1 :])]
    return [*vector, *((ROLE_HEAD, word) for word in words)]


def command_start(words: list[str]) -> int:
    """The index of the command word of one command: the first word that is no variable assignment and no reserved word (``len(words)`` when none is)."""
    index = 0
    while index < len(words) and (words[index] in SHELL_KEYWORDS or ASSIGNMENT.match(words[index])):
        index += 1
    return index


def login_texts(name: str, arguments: list[str]) -> list[str]:
    """The texts that ``su`` or ``runuser`` runs: the value of each ``-c``, ``--command`` and ``--session-command``; with ``runuser -u`` (``--user``) also
    the command its operands name; otherwise the operands after the user, which go to the user's shell as its arguments (``su someone -- -c TEXT``)."""
    options, operands, _ = read_options(name, arguments)
    texts = [value for option, value in options if option in ("-c", "--command", "--session-command")]
    named = named_command(name, arguments)
    return texts + (executed_texts(named[1]) if named else shell_text(operands[1:]))


# The commands that run a text of their arguments as shell commands, each with the reader of that text.
COMMAND_RUNNERS: dict[str, Callable[[list[str]], list[str]]] = {
    **dict.fromkeys(SHELLS, shell_text),
    "eval": lambda arguments: [" ".join(arguments[arguments[:1] == ["--"] :])] if arguments else [],
    "ssh": ssh_text,
    "su": lambda arguments: login_texts("su", arguments),
    "runuser": lambda arguments: login_texts("runuser", arguments),
    "script": lambda arguments: option_values(arguments, "c", ("--command",), "EIOBTm"),
    "flock": flock_text,
    "watch": watch_text,
}


def executed_texts(words: list[str]) -> list[str]:
    """The texts that one command runs as shell commands, judged by the command word: the first word after variable assignments, reserved words and the
    options and operands of a wrapper (``COMMAND_WRAPPERS``: ``sudo``, ``env``, ``timeout``, ``xargs``, read by ``read_options``, so an option it does not
    have raises ``ShellError``). Only a command runner (``COMMAND_RUNNERS``) runs
    a text: the ``-c`` operand of a shell, the arguments of ``eval``, the remote command of ``ssh``, the ``-c`` value of ``su``. Every word of another
    command is data, whatever it holds (``printf '%s' bash 'run --task-id ID'``).
    """
    while (index := command_start(words)) < len(words):
        name = Path(words[index]).name
        if name not in COMMAND_WRAPPERS:
            reader = COMMAND_RUNNERS.get(name)
            return reader(words[index + 1 :]) if reader else []
        words = read_options(name, words[index + 1 :])[1][WRAPPER_OPTIONS[name].operands :]
    return []


def program_words(vector: Vector) -> list[str]:
    """The command words and the arguments of the command that runs, from the argument vector of ``command_words``: no option, option value or operand of
    a wrapper or a runner (the command word of a wrapper is its name, never a task option)."""
    return [word for role, word in vector if role in (ROLE_COMMAND, ROLE_ARGUMENT)]


def task_arguments(words: list[str]) -> list[str]:
    """The argument of each ``--task-id`` and ``--task_id`` option among ``words``, given as the next word or after ``=``."""
    arguments: list[str] = []
    for position, word in enumerate(words):
        option, equals, value = word.partition("=")
        if option in TASK_FLAGS:
            arguments += [value] if equals else words[position + 1 : position + 2]
    return arguments


def operand_references(words: list[str], line: int, found: References, depth: int) -> None:
    """Add to ``found`` the argument of each ``--task-id`` and ``--task_id`` option of one command, given as the next word or after ``=``.

    Each text that the command runs as shell commands (``executed_texts``) is read as commands of its own, up to ``OPERAND_DEPTH`` deep. One that does not
    lex raises ``ShellError``: it would fail where it runs, so it is never read as clean.
    """
    vector = command_words(words)
    for argument in task_arguments(program_words(vector)):
        found.setdefault(argument, []).append(line)
    texts = executed_texts([word for _, word in vector])
    if texts and depth >= OPERAND_DEPTH:
        raise ShellError("command strings nest too deeply")
    for executed in texts:
        for _, inner_words in shell_commands(executed):
            operand_references(inner_words, line, found, depth + 1)


def command_references(text: str, placeholders: bool = False) -> References:
    """The task IDs that the commands of a shell text pass as the argument of a task option, each with its lines (from 1).

    A text that does not lex raises ``Unreadable``. ``placeholders`` is for a Markdown code span (``shell_commands``).
    """
    found: References = {}
    try:
        for line, words in shell_commands(text, placeholders=placeholders):
            operand_references(words, line, found, 0)
    except (ShellError, RecursionError, MemoryError) as error:
        raise Unreadable(f"shell text does not lex: {error}") from error
    return found


def yaml_references(text: str, commands: bool = False) -> References:
    """The text of every value and every mapping key under a key named ``task_id``, ``task_ids`` or ``tasks`` of a YAML or JSON text, at any depth, with its
    line. The parser decodes each scalar, so an escape (``\\u005f``) is read as the character it stands for. With ``commands``, the value of the ``run`` key
    of each step (a mapping in the list under a ``steps`` key of a workflow or action) is a shell text too, read by ``command_references``; a ``run`` key
    anywhere else is data. A text that does not parse raises ``Unreadable``.
    """
    yaml = importlib.import_module("yaml")
    found: References = {}
    try:
        documents = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except (yaml.YAMLError, RecursionError, MemoryError, ValueError) as error:
        raise Unreadable(f"YAML does not parse: {type(error).__name__}") from error
    seen: set[tuple[int, bool, str]] = set()
    stack = [(document, False, "") for document in reversed(documents) if document is not None]
    while stack:
        node, named, role = stack.pop()
        if (id(node), named, role) in seen:
            continue
        seen.add((id(node), named, role))
        if isinstance(node, yaml.ScalarNode):
            if named:
                found.setdefault(node.value, []).append(node.start_mark.line + 1)
        elif isinstance(node, yaml.SequenceNode):
            stack.extend((item, named, "step" if role == "steps" else "") for item in reversed(node.value))
        elif isinstance(node, yaml.MappingNode):
            for key, value in reversed(node.value):
                label = key.value if isinstance(key, yaml.ScalarNode) else None
                stack.append((value, named or label in TASK_KEYS, "steps" if label == "steps" else ""))
                stack.append((key, named, ""))
                if commands and role == "step" and label == "run" and isinstance(value, yaml.ScalarNode):
                    merge_references(found, command_references(value.value), value.start_mark.line + (1 if value.style in ("|", ">") else 0))
    return found


JSON_DEPTH = 1000  # The deepest nesting read; a deeper text is unreadable, as one past the standard decoder's recursion limit is.
JSON_SPACE = " \t\n\r"


def json_references(text: str) -> References:
    """The text of every value and every key under a key named ``task_id``, ``task_ids`` or ``tasks`` of a JSON text, at any depth, as the decoder reads it,
    with the line (from 1) where it starts. A number or a literal stands as its JSON text.

    The text is read once, from left to right: objects and arrays by their brackets, commas and colons, each string, number and literal by the strict
    decoder (``STRICT_JSON.raw_decode``: no NaN, Infinity or -Infinity), so an escape (``\\u005f``) is read as the character it stands for. A text that
    does not decode, repeats a key of one object, nests deeper than ``JSON_DEPTH`` or holds more than one value raises ``Unreadable``.
    """
    found: References = {}
    decoder = STRICT_JSON
    breaks = [index for index, char in enumerate(text) if char == "\n"]
    size = len(text)
    # Each open object or array: its bracket, whether it lies under a task key, what may come next (first, after a comma, after an item) and the keys
    # of an object so far.
    stack: list[list[Any]] = []
    expected: bool | None = False
    index = 0

    def note(value: Any, at: int) -> None:
        found.setdefault(value if isinstance(value, str) else json.dumps(value), []).append(bisect.bisect_left(breaks, at) + 1)

    def skip(at: int) -> int:
        while at < size and text[at] in JSON_SPACE:
            at += 1
        return at

    try:
        while True:
            index = skip(index)
            char = text[index : index + 1]
            if expected is not None:
                named, expected = expected, None
                if char in ("{", "["):
                    if len(stack) >= JSON_DEPTH:
                        raise ValueError("nested too deeply")
                    stack.append([char, named, "first", set()])
                    index += 1
                    continue
                value, after = decoder.raw_decode(text, index)
                if named:
                    note(value, index)
                index = after
            elif char == ("}" if stack[-1][0] == "{" else "]") and stack[-1][2] != "next":
                stack.pop()
                index += 1
            elif stack[-1][2] == "after":
                if char != ",":
                    raise ValueError("a comma or a closing bracket is missing")
                stack[-1][2], index = "next", index + 1
                continue
            elif stack[-1][0] == "[":
                expected = stack[-1][1]
                continue
            else:
                if char != '"':
                    raise ValueError("a key is not a string")
                key, after = decoder.raw_decode(text, index)
                if key in stack[-1][3]:
                    raise ValueError("a key is repeated")
                stack[-1][3].add(key)
                if stack[-1][1]:
                    note(key, index)
                index = skip(after)
                if text[index : index + 1] != ":":
                    raise ValueError("a colon is missing")
                expected, index = stack[-1][1] or key in TASK_KEYS, index + 1
                continue
            if not stack:
                break
            stack[-1][2] = "after"
        if skip(index) != size:
            raise ValueError("text follows the value")
    except (ValueError, IndexError, RecursionError, MemoryError) as error:
        raise Unreadable(f"JSON does not decode: {type(error).__name__}") from error
    return found


def markdown_references(text: str) -> References:
    """The task IDs that a Markdown text names in a code span or a code block, with their lines (from 1).

    A code span names an ID when its whole text is the ID (one pair of quotes aside) or when it is a command that passes the ID to a task option. A code
    block is read by its language: shell (also none and an indented block) as commands, JSON as JSON and YAML as YAML under the task keys, any other language
    not at all.
    Prose, links and HTML are no code. A span or block of a language that is read and does not parse raises ``Unreadable``.
    """
    found: References = {}
    try:
        tokens = REFERENCE_PARSER.parse(text)
    except (RecursionError, MemoryError, ValueError) as error:
        raise Unreadable(f"Markdown does not parse: {type(error).__name__}") from error
    for token in tokens:
        start = (token.map or [0])[0]
        if token.type in ("fence", "code_block"):
            language = (token.info.split() or [""])[0].lower() if token.type == "fence" else ""
            shift = start + (1 if token.type == "fence" else 0)
            if language in SHELL_LANGUAGES:
                merge_references(found, command_references(token.content), shift)
            elif language == "json":
                merge_references(found, json_references(token.content), shift)
            elif language in ("yaml", "yml"):
                merge_references(found, yaml_references(token.content), shift)
        elif token.type == "inline":
            breaks = 0
            for child in token.children or []:
                if child.type in ("softbreak", "hardbreak"):
                    breaks += 1
                elif child.type == "code_inline":
                    line, span = start + 1 + breaks, child.content.strip()
                    quoted = len(span) > 1 and span[0] == span[-1] and span[0] in "'\""
                    found.setdefault(span[1:-1] if quoted else span, []).append(line)
                    merge_references(found, command_references(span, placeholders=True), line - 1)
    return found


def file_references(path: str, lines: list[str], exact: list[str] | None = None) -> References | None:
    """The task IDs a file names in its closed places, or None for a file that is no closed place. The closed places, each read with its own parser:

    1. Markdown in ``docs/`` and every ``README.md``: code spans and code blocks (``markdown_references``).
    2. JSON and YAML under ``config/``, ``dags/`` and ``airflow_plugins/``, and the workflows and actions of ``.github/``: the values under a task key, and
       the ``run`` commands of a workflow or action step (``json_references``, ``yaml_references``).
    3. Every shell script (a ``.sh``, ``.bash`` or ``.zsh`` file, or a file with no suffix whose first line runs a shell): command arguments.

    No other file is read: the infra/iam policy templates (``${...}`` placeholders, no JSON) and the test fixtures hold no task reference. A file inside a
    closed place that does not parse, or that meets a parser limit, raises ``Unreadable``: it is never read as clean. Any other exception of a parser stops
    the check with its traceback, which blocks the commit too.

    ``exact`` holds the lines of a shell script with every carriage return kept (``exact_lines``): the shell lexer reads those, so a carriage return is a
    character of a word or a here document delimiter, as in bash. Every other reader gets ``lines``.
    """
    reader = reference_reader(path, lines[0] if lines else "")
    if reader is command_references and exact is not None:
        return reader("\n".join(exact))
    return reader("\n".join(lines)) if reader else None


def reference_reader(path: str, first_line: str) -> Callable[[str], References] | None:
    """The parser of the closed place that ``path`` is (``file_references``), or None for a file that is no closed place. ``first_line`` decides for a file
    with no suffix."""
    suffix = Path(path).suffix.lower()
    if suffix == ".md" and (path.startswith("docs/") or Path(path).name == "README.md"):
        return markdown_references
    structured = path.startswith(STRUCTURED_PLACES) or (path.startswith(".github/") and is_workflow_file(path))
    if suffix == ".json" and structured:
        return json_references
    if suffix in (".yaml", ".yml") and structured:
        return functools.partial(yaml_references, commands=is_workflow_file(path))
    if suffix in SHELL_SUFFIXES or (not suffix and SHELL_SHEBANG.match(first_line)):
        return command_references
    return None


def task_reference_findings(
    tasks: set[str],
    files: dict[str, list[str]],
    allowed: list[tuple[str, str]],
    binary: dict[str, bytes] | None = None,
    exact: dict[str, list[str]] | None = None,
) -> list[Finding]:
    """The files that still name a removed task ID in a closed place. Each file is read once for all of ``tasks``; one that cannot be read is a finding too.

    ``binary`` holds the first bytes of each tracked file that is no text (a NUL byte): one in a closed place cannot be parsed, so it is a finding. ``exact``
    holds the lines of each shell script with its carriage returns (``reference_files``).
    """
    findings: list[Finding] = []
    exempt = [glob for kind, glob in allowed if kind == "airflow"]
    for path, head in sorted((binary or {}).items()):
        if path in files or path == TASK_INVENTORY or any(fnmatch.fnmatch(path, glob) for glob in exempt):
            continue
        if reference_reader(path, head.split(b"\n", 1)[0].decode("latin-1")):
            fix = f"repair or replace the file, or add 'airflow {path} -- <why it stays unread> -- <expiry>' to {CLEANUP_ALLOWLIST}"
            findings.append(Finding(path, "cannot be read for removed task IDs: binary data (NUL bytes)", CLEANUP_RULE, fix))
    for path, lines in files.items():
        if path == TASK_INVENTORY or any(fnmatch.fnmatch(path, glob) for glob in exempt):
            continue
        try:
            references = file_references(path, lines, (exact or {}).get(path))
        except Unreadable as error:
            fix = f"repair or replace the file, or add 'airflow {path} -- <why it stays unread> -- <expiry>' to {CLEANUP_ALLOWLIST}"
            findings.append(Finding(path, f"cannot be read for removed task IDs: {error}", CLEANUP_RULE, fix))
            continue
        if not references:
            continue
        for task in sorted(tasks & references.keys()):
            for number in references[task] or [1]:
                fix = f"remove or update the reference, or add 'airflow {path} -- <why the reference stays> -- <expiry>' to {CLEANUP_ALLOWLIST}"
                findings.append(Finding(f"{path}:{number}", f"{task} was removed but is still referenced", CLEANUP_RULE, fix))
    return findings


def removed_definitions(
    removed: dict[str, list[str]], deleted: list[str], files: dict[str, list[str]], before: dict[str, list[str]]
) -> dict[str, dict[str, re.Pattern[str]]]:
    """Find the names the change removed, by kind, each with the pattern that marks a remaining reference.

    The model is ``declared_names``: a name counts as removed only when a changed or deleted file declared it before and no remaining tracked file declares
    it as its own, whatever the format (another config key or schema property, a Terraform argument or block, a Python function, class, parameter,
    assignment or field). The top-level names of a deleted Python module are not searched as plain words: a word it shared with unrelated code (a local
    variable, a YAML column) is no leftover. The module is checked by ``deleted_module_findings``. A deleted schema is checked by its file name, and every
    ``$id`` that a deleted or changed JSON file no longer declares is a name too, not the property names.

    A flag counts as removed only for an edited script that defined it before and no longer does (``lost_flags``), and only on a line that holds the flag and
    names that script (``flag_pattern``). A command split over several lines is not seen: the flag and the script name must share one line.
    """

    def gone(found: set[str], still: Set[str]) -> set[str]:
        return {name for name in found - still if len(name) >= 3 and not (name.startswith("__") and name.endswith("__"))}

    def joined(lines_by_file: dict[str, list[str]], suffixes: set[str]) -> str:
        return "\n".join("\n".join(lines) for path, lines in lines_by_file.items() if Path(path).suffix in suffixes)

    kinds: dict[str, dict[str, re.Pattern[str]]] = {kind: {} for kind in REMOVED_KINDS}
    for path in deleted:
        if Path(path).suffix in SCRIPT_SUFFIXES:
            kinds["script"][Path(path).name] = file_name_pattern(Path(path).name)
        if path.endswith(".schema.json"):
            kinds["script"][Path(path).name] = file_name_pattern(Path(path).name)
        if path.endswith(".sql") and re.search(r"(^|/)(models|snapshots)/", path):
            stem = re.escape(Path(path).stem)
            kinds["dbt"][Path(path).stem] = re.compile(rf"""ref\(\s*["']{stem}["']\s*\)|name:\s*{stem}\b|(?<![\w.]){stem}(?![\w.])""")
    code_now, code_removed = joined(files, {".py"}), joined(removed, {".py"})
    for flag, scripts in lost_flags(before, files).items():
        kinds["flag"][flag] = flag_pattern(flag, scripts)
    env_now = env_names_used(code_now, joined(files, {".sh", ".yml", ".yaml", ".json", ".tf", ".tpl", ".j2", ""}))
    for name in gone(set(ENV_READ.findall(code_removed)), env_now):
        kinds["env"][name] = re.compile(rf"\b{name}\b")
    edited = {path: lines for path, lines in removed.items() if path not in deleted}
    python_left = gone(
        {name for path, lines in before.items() if path in files and path.endswith(".py") for name in python_top_level(lines) - python_top_level(files[path])},
        set(),
    )
    removed_keys, removed_ids, parsed = removed_declarations(before, files, deleted)
    # A changed file that does not parse on both sides is read by its removed lines.
    unparsed = {path: lines for path, lines in edited.items() if path not in parsed}
    config_removed = {key for key in removed_keys if re.search(r"[_-]|[a-z][A-Z]", key)}
    config_removed |= {found for line in text_lines(joined(unparsed, CONFIG_SUFFIXES)) if (found := config_key(line)) and re.search(r"[_-]|[a-z][A-Z]", found)}
    config_left = gone(config_removed, set())
    live = live_names(files, python_left | config_left | removed_ids)
    kinds["script"] |= {schema_id: file_name_pattern(schema_id) for schema_id in removed_ids - live}
    for name in python_left - live:
        kinds["python"][name] = re.compile(rf"(?<![\w./-]){re.escape(name)}(?![\w/-]|\.(?:md|py|txt|json|ya?ml|toml|sh|sql|tf)\b)")
    for name in config_left - live:
        kinds["config"][name] = re.compile(rf"(?<![\w-]){re.escape(name)}(?![\w-])")
    old_blocks = {block for path, lines in before.items() if path.endswith(".tf") for block in hcl_blocks(lines)}
    new_blocks = {block for path, lines in files.items() if path.endswith(".tf") for block in hcl_blocks(lines)}
    for kind, first, second in old_blocks - new_blocks:
        one, two = re.escape(first), re.escape(second)
        reference = {
            "variable": rf"\bvar\.{one}\b",
            "module": rf"\bmodule\.{one}\b",
            "output": rf"\b(?:output(?:\s+-[\w-]+)*\s+|outputs?\.){one}\b",
            "resource": rf"(?<![\w.]){one}\.{two}\b",
            "data": rf"\bdata\.{one}\.{two}\b",
        }[kind]
        kinds["terraform"][first if kind in ("variable", "module", "output") else f"{first}.{second}"] = re.compile(reference)
    for package in requirement_names(removed) - requirement_names(files):
        module = re.escape(MODULE_NAMES.get(package, package.replace("-", "_")))
        pip = rf"\bpip install\b.*(?<![\w-]){re.escape(package)}(?![\w-])"
        kinds["dependency"][package] = re.compile(rf"^\s*(?:import|from)\s+{module}\b|{pip}", re.IGNORECASE)
    return kinds


def allowed_paths(kind: str) -> tuple[list[str], list[Finding]]:
    """Return the path globs .cleanup_allowlist exempts for ``kind`` and any malformed-entry findings."""
    entries, findings = read_allowlist(CLEANUP_ALLOWLIST, REMOVED_KINDS + UNUSED_KINDS, CLEANUP_RULE, "why it stays")
    return [glob for entry_kind, glob in entries if entry_kind == kind], findings


def unused_code() -> list[Finding]:
    """No Python function, class, method or variable that nothing uses (vulture, all tracked Python at once)."""
    globs, findings = allowed_paths("unused-code")
    paths = [p for p in git("ls-files", "*.py").splitlines() if not p.startswith("e2e/") and Path(p).is_file()]
    if not paths:
        return findings
    result = run_command(str(Path(".venv/bin/vulture").resolve()), [*paths, "--min-confidence", str(VULTURE_CONFIDENCE)], timeout=300)
    if result.returncode not in (0, 3):  # 3: unused code found
        raise SystemExit(f"vulture failed ({result.returncode}): {result.stderr[-2000:]}")
    for line in result.stdout.splitlines():
        match = re.match(r"^(.+?):(\d+): (.+?) \((\d+)% confidence\)", line)
        if match and not any(fnmatch.fnmatch(match.group(1), glob) for glob in globs):
            fix = f"delete it, or add 'unused-code {match.group(1)} -- <who uses it> -- <expiry>' to {CLEANUP_ALLOWLIST}"
            findings.append(Finding(f"{match.group(1)}:{match.group(2)}", match.group(3), CLEANUP_RULE, fix))
    return findings


def load_runtimes(python_files: list[str], groups: list[str]) -> tuple[list[Runtime], list[Finding], dict[str, str], set[str]]:
    """Read the runtime map: each runtime's dependency groups, the code it runs and the packages it gets outside pip.

    The host runtime takes every tracked Python file no other runtime claims. Without a map, one host runtime reads every group, each as declared
    directly. The map also names the ``tools`` (requirements used as commands or imported dynamically, with why) and the ``direct_groups`` whose
    dependencies are declared directly in pyproject.toml; every other group is a lock, so its transitive packages count as declared and only its
    missing imports are reported. A malformed map, or a group pyproject.toml does not declare, stops the check.
    """
    from scripts.quality import lock_env

    if not Path(RUNTIME_MAP).is_file():
        return [Runtime("host", groups, python_files, {})], [], {}, set(groups)
    config = json.loads(Path(RUNTIME_MAP).read_text())
    if (
        set(config) - {"host", "runtimes", "tools", "direct_groups"}
        or not isinstance(config.get("runtimes", {}), dict)
        or "groups" not in config.get("host", {})
    ):
        raise SystemExit(f"{RUNTIME_MAP}: expected 'host' with 'groups', an optional 'runtimes' object, 'tools' and 'direct_groups'")
    runtimes, findings, claimed = [], [], set()
    for name, entry in config.get("runtimes", {}).items():
        if set(entry) - {"groups", "code", "provided", "reason"} or not entry.get("groups") or "code" not in entry:
            raise SystemExit(f"{RUNTIME_MAP}: runtime {name} needs 'groups' and 'code' and allows only 'provided' and 'reason'")
        files = []
        for pattern in entry["code"]:
            matched = [path for path in python_files if fnmatch.fnmatch(path, pattern)]
            if not matched:
                fix = f"correct or remove the pattern in {RUNTIME_MAP}"
                findings.append(Finding(RUNTIME_MAP, f"runtime {name}: {pattern} matches no tracked Python file", CLEANUP_RULE, fix))
            files += [path for path in matched if path not in files]
        claimed |= set(files)
        runtimes.append(Runtime(name, entry["groups"], files, entry.get("provided", {})))
    host = config["host"]
    if set(host) - {"groups", "provided"}:
        raise SystemExit(f"{RUNTIME_MAP}: host allows only 'groups' and 'provided'")
    runtimes.insert(0, Runtime("host", host["groups"], [path for path in python_files if path not in claimed], host.get("provided", {})))
    for runtime in runtimes:
        for group in runtime.groups:
            if group not in groups:
                raise SystemExit(f"{RUNTIME_MAP}: runtime {runtime.name} names group {group}, which pyproject.toml does not declare")
    return runtimes, findings, {lock_env.normalize(name): why for name, why in config.get("tools", {}).items()}, set(config.get("direct_groups", []))


def direct_names(group: str) -> list[str]:
    """The package names a group of pyproject.toml declares itself, with no transitive package."""
    from scripts.quality import lock_env

    specs = tomllib.loads(Path("pyproject.toml").read_text())["dependency-groups"][group]
    return sorted({lock_env.normalize(match.group(0)) for spec in specs if isinstance(spec, str) and (match := re.match(r"[A-Za-z0-9][A-Za-z0-9._-]*", spec))})


def group_names(group: str, direct: set[str]) -> list[str]:
    """The names deptry reads for one group: its own declarations when it is direct, else every package the lock pins for it."""
    from scripts.quality import lock_env

    return direct_names(group) if group in direct else sorted(lock_env.versions(lock_env.export(group, Path.cwd())))


def write_listings(folder: Path, groups: list[str], direct: set[str]) -> dict[str, str]:
    """Write one package-name file per group for deptry; return each file's path with the source it reports (pyproject.toml or uv.lock)."""
    written: dict[str, str] = {}
    for group in groups:
        listing = folder / f"requirements-{group}.txt"
        listing.write_text("\n".join(group_names(group, direct)) + "\n")
        written[listing.resolve().as_posix()] = "pyproject.toml" if group in direct else "uv.lock"
    return written


def run_deptry(runtime: Runtime, first_party: list[str], exempt: set[str], direct: set[str]) -> list[dict[str, Any]]:
    """Run deptry on one runtime's files only, copied into a scratch folder, against the packages of that runtime's groups."""
    with tempfile.TemporaryDirectory(prefix="deptry_") as scratch:
        root = Path(scratch) / "code"
        for path in runtime.files:
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_bytes(Path(path).read_bytes())
        report_path = Path(scratch) / "deptry.json"
        names = write_listings(Path(scratch), runtime.groups, direct)
        args = [str(root), "--requirements-files", ",".join(names), "--json-output", str(report_path), "--no-ansi"]
        args += [flag for name in first_party for flag in ("--known-first-party", name)]
        ignores = [f"DEP002={'|'.join(sorted(exempt))}"] if exempt else []
        if runtime.provided:
            provided = "|".join(sorted(runtime.provided))
            ignores += [f"DEP001={provided}", f"DEP003={provided}"]
        args += ["--per-rule-ignores", ",".join(ignores)] if ignores else []
        result = run_command(str(Path(".venv/bin/deptry").resolve()), args, cwd=root, timeout=300)
        if not report_path.exists():
            raise SystemExit(f"deptry failed for runtime {runtime.name} ({result.returncode}): {result.stderr[-2000:]}")
        issues: list[dict[str, Any]] = json.loads(report_path.read_text())
        for issue in issues:  # Report repository paths: the dependency lists by their source, code relative to the scratch copy.
            location = Path(issue["location"]["file"])
            absolute = location if location.is_absolute() else root / location
            if str(absolute.resolve()) in names:
                issue["location"]["file"] = names[str(absolute.resolve())]
            elif absolute.resolve().is_relative_to(root.resolve()):
                issue["location"]["file"] = absolute.resolve().relative_to(root.resolve()).as_posix()
    return issues


def unused_dependencies() -> list[Finding]:
    """Every declared dependency is imported and every imported package is declared by the runtime that runs it (deptry).

    Each runtime in the runtime map is checked on its own code with the dependency groups it names. A requirement used as
    a command or imported dynamically is listed under ``tools`` in the map. A lock group pins transitive packages too, so only its
    missing imports are reported. A direct group two runtimes share reports a package as unused only when every one of them leaves it unused.
    """
    from scripts.quality import lock_env

    globs, findings = allowed_paths("unused-dependencies")
    python_files = [p for p in git("ls-files", "*.py").splitlines() if not re.match(r"(e2e|data)/", p) and Path(p).is_file()]
    groups = lock_env.groups(Path.cwd()) if Path("pyproject.toml").is_file() else []
    if not groups:
        return findings
    runtimes, map_findings, tools, direct = load_runtimes(python_files, groups)
    findings += map_findings
    exempt = set(tools)
    # Module names, package folders and top-level folders (scripts is a namespace package with no __init__.py).
    first_party = sorted({Path(p).stem for p in python_files} | {part for p in python_files for part in Path(p).parts[:-1]})
    unused: dict[tuple[str, str], int] = {}
    readers = sum(1 for runtime in runtimes if runtime.files and direct & set(runtime.groups))
    for runtime in runtimes:
        if not runtime.files:
            continue  # A tool environment with no project code, such as the SQLFluff tools.
        for issue in run_deptry(runtime, first_party, exempt, direct):
            code, module, location = issue["error"]["code"], issue["module"], issue["location"]
            if code not in DEPTRY_CODES or any(fnmatch.fnmatch(location["file"], glob) for glob in globs):
                continue
            if code == "DEP002":
                if location["file"] == "pyproject.toml":
                    unused[(location["file"], module)] = unused.get((location["file"], module), 0) + 1
                continue
            group = runtime.groups[-1]
            fix = f"declare it in the {group} group of pyproject.toml and lock it, list it under provided in {RUNTIME_MAP}, or replace the import"
            problem = f"{module} is imported but runtime {runtime.name} does not declare it"
            findings.append(Finding(f"{location['file']}:{location['line']}", problem, f"{POLICY}: declared dependencies", fix))
    for (path, module), count in sorted(unused.items()):
        if count == readers:
            fix = f"remove it, or list it under tools in {RUNTIME_MAP} when it is not imported directly"
            findings.append(Finding(path, f"{module} is declared but nothing imports it", CLEANUP_RULE, fix))
    return findings


def orphan_files() -> list[Finding]:
    """Every tracked file is named by another tracked file (path, file name or Python import), or is well known."""
    globs, findings = allowed_paths("orphan")
    tracked = git("ls-files").splitlines()
    texts = {}
    for path in tracked:
        try:
            texts[path] = Path(path).read_text()
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue
    for path in tracked:
        name = Path(path).name
        if path.startswith(("e2e/", ".github/")) or name.startswith(".") or name in WELL_KNOWN_FILES or any(fnmatch.fnmatch(path, glob) for glob in globs):
            continue
        if re.fullmatch(r"test_.*\.py|.*_test\.py|.*\.tf|.*\.tfvars", name):  # pytest discovers tests; Terraform loads a whole folder
            continue
        patterns = [re.escape(path), rf"(?<![\w.-]){re.escape(name)}(?![\w-])"]
        parts = Path(path).parent.parts
        if len(parts) >= 2:  # A file a script loads by folder, such as policies/*.json, is used when the folder is named
            patterns.append(rf"(?<![\w-]){re.escape('/'.join(parts[-2:]))}(?![\w-])")
        if path.endswith(".py"):
            patterns.append(rf"(?<![\w-])(?:import|from|-m)\s+(?:[\w.]+\.)?{re.escape(Path(path).stem)}\b")  # \b cannot precede -m
        pattern = re.compile("|".join(patterns))
        # Every alternative of the pattern holds one of these strings as written (the path, the name, the last two folders, the module name), so a text
        # that holds none of them cannot match and is not searched.
        literals = [path, name, *(["/".join(parts[-2:])] if len(parts) >= 2 else []), *([Path(path).stem] if path.endswith(".py") else [])]
        if not any(other != path and any(literal in text for literal in literals) and pattern.search(text) for other, text in texts.items()):
            fix = f"delete it, link it from the file that uses it, or add 'orphan {path} -- <why it stays> -- <expiry>' to {CLEANUP_ALLOWLIST}"
            findings.append(Finding(path, "no other tracked file references it", CLEANUP_RULE, fix))
    return findings


DOCS_RULE = f"{POLICY}: a document reference names a tracked file"
# A docs/ path in tracked text, also written ./docs/: not preceded by a path character, so a URL or an absolute path is not read, and not followed by a glob
# or an f-string brace.
DOCS_PATH = re.compile(r"(?<![\w./~$-])(?:\./)?docs/([\w.-]+(?:/[\w.-]+)*)")


def docs_references() -> list[Finding]:
    """No tracked text file names a docs/ path that is not tracked (a deleted or never committed document)."""
    globs, findings = allowed_paths("docs-path")
    tracked = git("ls-files").splitlines()
    known = {*tracked, *(parent.as_posix() for path in tracked for parent in Path(path).parents)}
    for path in tracked:
        if any(fnmatch.fnmatch(path, glob) for glob in globs):
            continue
        try:
            text = Path(path).read_text()
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue
        for number, line in enumerate(text.splitlines(), 1):
            for match in DOCS_PATH.finditer(line):
                # Only a sentence's closing full stop is dropped; any other trailing character is part of the name it checks.
                target = "docs/" + match.group(1).rstrip(".")
                if target not in known:
                    fix = f"point it at a tracked file, remove the reference, or add 'docs-path {path} -- <why it stays>' to {CLEANUP_ALLOWLIST}"
                    findings.append(Finding(f"{path}:{number}", f"{target} is not a tracked file", DOCS_RULE, fix))
    return findings


def temporary_list() -> tuple[list[str], list[Finding]]:
    """The paths in the list of temporary files; an unreadable or malformed list is a finding."""
    try:
        entries = json.loads(Path(TEMPORARY_LIST).read_text(encoding="utf-8"))["files"]
        return [entry["path"] for entry in entries], []
    except (OSError, ValueError, KeyError, TypeError):
        fix = 'restore it: {"files": [{"path": "<file>", "why": "<reason>"}]}'
        return [], [Finding(TEMPORARY_LIST, "the list of temporary files cannot be read", TEMPORARY_RULE, fix)]


def imported_modules(path: str, tree: ast.AST) -> list[tuple[int, str]]:
    """The (line, dotted module) pairs a Python file imports, relative imports resolved from the file's package."""
    package = path.removesuffix(".py").split("/")[:-1]
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [(node.lineno, alias.name) for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = package[: len(package) - node.level + 1] if node.level else []
            module = ".".join([*base, *([node.module] if node.module else [])])
            found += [(node.lineno, module)] + [(node.lineno, f"{module}.{alias.name}") for alias in node.names]
    return found


def string_values(tree: ast.AST) -> list[tuple[int, str]]:
    """The (line, text) pairs of every string in a Python file except the docstrings, which only describe."""
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    return [
        (node.lineno, node.value) for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings
    ]


def temporary_uses(path: str, text: str, listed: list[str]) -> list[tuple[int, str]]:
    """The (line, listed file) pairs a permanent Python or shell file uses: an import, or a string or shell line that names the file."""
    modules = {item.removesuffix(".py").replace("/", "."): item for item in listed if item.endswith(".py")}
    named = {item: re.compile(rf"(?<![\w./-]){re.escape(item)}(?![\w-])|(?<![\w./-]){re.escape(Path(item).name)}(?![\w-])") for item in listed}
    dotted = {item: re.compile(rf"(?<![\w.]){re.escape(module)}(?![\w])") for module, item in modules.items()}
    found: list[tuple[int, str]] = []
    if path.endswith(".py"):
        try:
            tree = ast.parse(text)
        except SyntaxError:
            return []
        found += [(line, modules[module]) for line, module in imported_modules(path, tree) if module in modules]
        for line, value in string_values(tree):
            found += [(line, item) for item, pattern in named.items() if pattern.search(value)]
            found += [(line, item) for item, pattern in dotted.items() if pattern.search(value)]
    else:
        for number, text_line in enumerate(text.splitlines(), 1):
            found += [(number, item) for item, pattern in named.items() if pattern.search(text_line)]
    return sorted(set(found))


def temporary_code() -> list[Finding]:
    """Permanent Python and shell files never import, call or read a file in the list of temporary files, and every listed file is tracked."""
    listed, findings = temporary_list()
    tracked = git("ls-files").splitlines()
    for item in listed:
        if item not in tracked:
            findings.append(Finding(TEMPORARY_LIST, f"temporary file {item} is listed but not tracked", TEMPORARY_RULE, f"remove {item} from the list"))
    for path in tracked:
        if path in listed or not path.endswith((".py", ".sh")):
            continue
        try:
            text = Path(path).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        for line, item in temporary_uses(path, text, listed):
            fix = f"move what {path} needs from {item} into a permanent module that {item} imports (temporary code may use permanent code, not the reverse)"
            findings.append(Finding(f"{path}:{line}", f"permanent code uses the temporary file {item}", TEMPORARY_RULE, fix))
    return findings


NAME_ORDER_RULE = (
    "AWS resource names follow <project>_<component>_<environment>: no tracked file builds or quotes a name with the environment followed by more name "
    "(owner B, Dec 19 2026); config/quality/name_order_exceptions.json lists each kept form with its reason"
)
NAME_ORDER_EXCEPTIONS = "config/quality/name_order_exceptions.json"
NAME_ORDER_FORMS = (
    *["${var.project_name}_${var.environment}_", "${PROJECT_NAME}_${ENVIRONMENT}_", "${project}_${environment}_", "{project}_{environment}_", "{P}_{E}_"],
    *["{PROJECT}_{ENVIRONMENT}_", "{settings['project_name']}_{settings['environment']}_", "<project>_<environment>_", "<project>_<env>_", "name_prefix"],
)
# A stand-in name with the environment before more name, such as <stand-in>_dev_job_ or <stand-in>_prod_x, in the folders that build or quote resource names.
NAME_ORDER_STAND_IN = re.compile(r"[a-z0-9]_(?:dev|prod)_")
NAME_ORDER_FOLDERS = ("infra/", "config/aws/", ".github/", "orchestration/", "monitoring/", "scripts/", "tests/")


def name_order_exceptions() -> tuple[list[dict[str, str]], list[Finding]]:
    """The closed exception list: each entry names a tracked path, a text that the excepted line holds and the reason the form stays."""
    fix = f"give every entry of {NAME_ORDER_EXCEPTIONS} a path, the text of the excepted line and a reason"
    try:
        entries = json.loads(Path(NAME_ORDER_EXCEPTIONS).read_text(encoding="utf-8"))["exceptions"]
    except (OSError, ValueError, KeyError, TypeError) as error:
        return [], [Finding(NAME_ORDER_EXCEPTIONS, f"the exception list cannot be read: {type(error).__name__}", NAME_ORDER_RULE, fix)]
    kept: list[dict[str, str]] = []
    findings: list[Finding] = []
    for index, entry in enumerate(entries if isinstance(entries, list) else [None]):
        fields = entry if isinstance(entry, dict) else {}
        values = {key: fields.get(key) for key in ("path", "text", "reason")}
        if set(fields) != set(values) or not all(isinstance(value, str) and value.strip() for value in values.values()):
            findings.append(Finding(f"{NAME_ORDER_EXCEPTIONS} entry {index + 1}", "an entry needs exactly a path, a text and a reason", NAME_ORDER_RULE, fix))
            continue
        kept.append({key: str(value) for key, value in values.items()})
    return kept, findings


def name_order_hits(path: str, line: str) -> list[str]:
    """The name forms of the old order that one line holds."""
    hits = [form for form in NAME_ORDER_FORMS if form in line]
    if path.startswith(NAME_ORDER_FOLDERS):
        hits += [match.group(0) for match in NAME_ORDER_STAND_IN.finditer(line)]
    return hits


def name_order() -> list[Finding]:
    """No tracked file holds an AWS resource name form with the environment followed by more name, outside the closed exception list."""
    entries, findings = name_order_exceptions()
    used = [False] * len(entries)
    for path in git("ls-files").splitlines():
        try:
            text = Path(path).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        for number, line in enumerate(text.splitlines(), 1):
            hits = name_order_hits(path, line)
            if not hits:
                continue
            excepted = [index for index, entry in enumerate(entries) if entry["path"] == path and entry["text"] in line]
            for index in excepted:
                used[index] = True
            if not excepted:
                fix = f"name the resource <project>_<component>_<environment>, or add the line to {NAME_ORDER_EXCEPTIONS} with the reason it keeps its form"
                findings.append(Finding(f"{path}:{number}", f"the name form {hits[0]!r} puts the environment before more name", NAME_ORDER_RULE, fix))
    for entry, seen in zip(entries, used, strict=True):
        if not seen:
            fix = f"remove the entry from {NAME_ORDER_EXCEPTIONS}: no line of {entry['path']} holds both an old name form and {entry['text']!r}"
            findings.append(Finding(NAME_ORDER_EXCEPTIONS, f"the exception for {entry['path']} matches no line", NAME_ORDER_RULE, fix))
    return findings


def terraform_unused() -> list[Finding]:
    """No Terraform variable, local, data source or module output that nothing uses (tflint, every module)."""
    globs, findings = allowed_paths("terraform-unused")
    # One run per folder that holds a tracked .tf file: --recursive would walk every ignored folder under data/.
    folders = sorted({Path(path).parent.as_posix() for path in git("ls-files", "*.tf").splitlines()})
    root = Path.cwd().resolve()
    for folder in folders:
        args = ["--chdir", folder, "--only", "terraform_unused_declarations", "--format", "json", "--force"]
        result = run_command(str(Path(".tools/bin/tflint").resolve()), args, timeout=120)
        report = json.loads(result.stdout or "{}")
        if result.returncode or report.get("errors"):
            raise SystemExit(f"tflint failed in {folder} ({result.returncode}): {report.get('errors') or result.stderr[-2000:]}")
        for issue in report.get("issues", []):
            where = issue["range"]
            # tflint reports paths from the starting folder, not from the --chdir folder.
            path = (root / where["filename"]).resolve().relative_to(root).as_posix()
            if not any(fnmatch.fnmatch(path, glob) for glob in globs):
                fix = f"delete the declaration, or add 'terraform-unused {path} -- <who uses it> -- <expiry>' to {CLEANUP_ALLOWLIST}"
                findings.append(Finding(f"{path}:{where['start']['line']}", issue["message"], CLEANUP_RULE, fix))
    return findings


def mypy_uncovered_files() -> set[str]:
    """Return the Python files MyPy does not cover: the ``pending`` files of config/quality/mypy_runtimes.json and the files that import them."""
    from scripts.quality import typecheck  # Loaded only here: the other runners that copy this check do not copy MyPy's selector.

    def python_source(path: str) -> bytes | None:
        # Bytes, not text: the parser then reads the file as the interpreter does (UTF-8 or the codec the file declares).
        data = (typecheck.ROOT / path).read_bytes()
        return None if text_codec(data) is None else data

    config = Path("config/quality/mypy_runtimes.json")
    pending = json.loads(config.read_text())["pending"] if config.is_file() else {}
    try:
        return set(typecheck.pending_by_import(typecheck.source_files(), pending, python_source))
    except UnreadableSource as error:
        raise SystemExit(f"removed-names: cannot read the import graph of the pending files: {error}") from error


def deleted_modules_left(removed: dict[str, list[str]], deleted: list[str], files: dict[str, list[str]], allowed: list[tuple[str, str]]) -> list[Finding]:
    """Find what still refers to a Python module the change deleted (see ``deleted_module_findings``), below the import roots pyproject.toml declares."""
    from scripts.quality import typecheck_importers

    gone = [path for path in deleted if path.endswith(".py")]
    if not gone:
        return []
    try:
        roots = typecheck_importers.declared_roots(Path.cwd(), os.environ.get("PRE_COMMIT_FROM_REF", "HEAD"))
    except ValueError as error:
        raise SystemExit(f"removed-names: cannot read the import roots, so a deleted module cannot be matched by its module path: {error}") from error
    dead = {typecheck_importers.module_of(path, roots): dead_prefixes(path, PY_TOP_LEVEL.findall("\n".join(removed.get(path, []))), roots) for path in gone}
    return deleted_module_findings({module: prefixes for module, prefixes in dead.items() if prefixes}, files, roots, allowed)


DEFERRAL_FILE = "dbt/dbt_project.yml"
DEFERRAL_KEY = re.compile(r"^(\s*)deferred_models:")


def without_deferral_record(lines: list[str]) -> list[str]:
    """The project file's lines with the deferral record (the ``deferred_models`` key and everything indented under it) blanked, so the record can name the
    deferred models while a reference anywhere else in the file still counts. Line numbers stay."""
    kept, indent = [], None
    for line in lines:
        found = DEFERRAL_KEY.match(line)
        if indent is None and found:
            indent = len(found.group(1))
            kept.append("")
        elif indent is not None and (not line.strip() or len(line) - len(line.lstrip()) > indent):
            kept.append("")
        else:
            indent = None
            kept.append(line)
    return kept


def removed_names(per_commit: bool = False) -> list[Finding]:
    """A name the change removed is no longer referenced in any file that describes current behavior.

    Kinds: scripts, command-line flags, environment variables, config keys, Terraform declarations, dbt models, Airflow task IDs
    (an ID that the inventory ``TASK_INVENTORY`` lists in no DAG any more, still named in a closed place of a file, ``file_references``) and dependencies.
    Each file is read once for all the removed task IDs, and a file that cannot be read is a finding: the check fails closed. Code names
    match code and config files and only the code spans and fences of Markdown, so a removed ``main`` does not flag "the main branch" in prose.
    Python functions, classes and modules are not read as text: MyPy checks every file that imports a changed module (scripts/quality/typecheck_importers.py).
    Only the Python files MyPy does not cover keep a text check for them, until they join MyPy. The names of a deleted
    module are not part of it: only a reference to the module counts (see ``deleted_module_findings``), in any file. The known limits of that
    reading are listed in ``python_module_uses``. Unreadable import-root declarations stop the check when a Python file is deleted.
    """
    allowed, findings = read_allowlist(CLEANUP_ALLOWLIST, REMOVED_KINDS + UNUSED_KINDS, CLEANUP_RULE, "why the reference stays")
    SKIPPED.clear()
    UNREADABLE.clear()
    BLOBS.clear()
    binary: dict[str, bytes] = {}
    exact: dict[str, list[str]] = {}
    files = reference_files(record_skips=True, binary=binary, exact=exact)
    kinds: dict[str, dict[tuple[str, str], tuple[str, re.Pattern[str]]]] = {}
    declarers: dict[tuple[str, str], str] = {}
    findings += [
        Finding(path, f"cannot be read, so it was not checked for removed names: {reason}", CLEANUP_RULE, UNREADABLE_FIX) for path, reason in UNREADABLE.items()
    ]
    gone_tasks: set[str] = set()
    deleted_paths: set[str] = set()
    # Deletions are resolved against the final tree before any candidate is made (a script, a module or a dbt model): a file that one commit deletes and a later
    # one restores is not removed by the branch. What its restored text no longer declares is still found, as for an edited file (``removed_definitions``).
    final_tree = {path for path in git("ls-files").splitlines() if Path(path).is_file()}
    for refs in diff_steps(per_commit):
        # One diff at a time finds what it removed; the text of every file is searched once, for the names of all the diffs.
        removed, deleted = changed_lines_and_deletions(refs)
        deleted = [path for path in deleted if path not in final_tree]
        deleted_paths.update(deleted)
        before = before_texts(changed_paths(refs), refs[0] if len(refs) == 2 else "HEAD")
        try:
            gone_tasks |= removed_task_ids(refs, files)
        except Unreadable as error:
            findings.append(
                Finding(
                    TASK_INVENTORY,
                    str(error),
                    CLEANUP_RULE,
                    "restore the file by running scripts/orchestration/offline_checks.py --write-task-ids, which writes it from the DAGs",
                )
            )
        for kind, names in removed_definitions(removed, deleted, files, before).items():
            for name, pattern in names.items():
                kinds.setdefault(kind, {})[(name, pattern.pattern)] = (name, pattern)
        for flag, scripts in lost_flags(before, files).items():
            # One pattern for each script that lost the flag, so that a script that declared it excuses only its own lines, not a call to another script's flag.
            for script in scripts:
                scoped = flag_pattern(flag, {script})
                kinds.setdefault("flag", {})[(flag, scoped.pattern)] = (flag, scoped)
                declarers[(flag, scoped.pattern)] = script
        for key in [key for key in kinds.get("flag", {}) if key not in declarers]:
            del kinds["flag"][key]
        findings += deleted_modules_left(removed, deleted, files, allowed)
    findings += task_reference_findings(gone_tasks, files, allowed, binary, exact) if gone_tasks else []
    unchecked = mypy_uncovered_files() if kinds.get("python") else set()
    tracked = final_tree if kinds.get("script") else set()
    still_deleted = deleted_paths - tracked
    for kind, found in kinds.items():
        ordered = sorted(found.values(), key=lambda entry: entry[0])
        # The text searched in a file depends on the kind and the file, not on the name: read it once for all the names of the kind.
        views: dict[str, list[str] | None] = {}
        blobs: dict[str, str] = {}
        for name, pattern in ordered:
            for path, lines in files.items():
                if kind == "flag" and path == declarers.get((name, pattern.pattern)):
                    continue
                if path not in views:
                    view = search_view(kind, path, lines) if kind != "python" or path in unchecked else None
                    if view is not None and kind == "config":
                        view = python_literals(view, without_paths) if path.endswith(".py") else [without_paths(line) for line in view]
                    if view is not None and kind in ("dbt", "config") and path == DEFERRAL_FILE:
                        view = without_deferral_record(view)
                    if view is not None and any(entry_kind == kind and fnmatch.fnmatch(path, glob) for entry_kind, glob in allowed):
                        view = None
                    views[path] = view
                    blobs[path] = "\n".join(view) if view is not None else ""
                view = views[path]
                # Every pattern of a kind but dependency holds the removed name as written, so a file whose text lacks the name has no reference to it.
                if view is None or (kind != "dependency" and name not in blobs[path]):
                    continue
                found_at = [
                    number
                    for number, line in enumerate(view, 1)
                    if pattern.search(line) and not (kind == "script" and live_path_reference(line, pattern, path, tracked, still_deleted))
                ]
                for number in found_at:
                    fix = f"remove or update the reference, or add '{kind} {path} -- <why the reference stays> -- <expiry>' to {CLEANUP_ALLOWLIST}"
                    findings.append(Finding(f"{path}:{number}", f"{name} was removed but is still referenced", CLEANUP_RULE, fix))
    return list({(finding.location, finding.problem): finding for finding in findings}.values())


def json_task_ids(node: Any, where: str = "$") -> list[tuple[str | None, str, str]]:
    """Every object at any depth with a string ``task_id``, in key order, which is document order: its ``dag_id`` (None when it has none or not a string), the
    task and the path of the object (``$.rows[1]``)."""
    found: list[tuple[str | None, str, str]] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "task_id" and isinstance(value, str):
                found.append((node["dag_id"] if isinstance(node.get("dag_id"), str) else None, value, where))
            else:
                found += json_task_ids(value, f"{where}.{key}")
    elif isinstance(node, list):
        for index, value in enumerate(node):
            found += json_task_ids(value, f"{where}[{index}]")
    return found


def python_task_ids(tree: ast.AST, dag_at: int, task_at: int) -> list[tuple[int, str | None, str]]:
    """The line, DAG and task of every dict, keyword call and positional ``SubmissionRequest`` that holds both IDs as string literals."""

    def text(node: ast.AST) -> str | None:
        return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None

    found: list[tuple[int, str | None, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            named = {text(key): text(value) for key, value in zip(node.keys, node.values, strict=True) if key is not None}
        elif isinstance(node, ast.Call):
            named = {keyword.arg: text(keyword.value) for keyword in node.keywords}
            callee = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
            if callee == "SubmissionRequest" and len(node.args) > max(dag_at, task_at):
                named = {"dag_id": text(node.args[dag_at]), "task_id": text(node.args[task_at])}
        else:
            continue
        dag, task = named.get("dag_id"), named.get("task_id")
        if dag is not None and task is not None:
            found.append((node.lineno, dag, task))
    return found


def task_ids() -> list[Finding]:
    """A task ID written beside the ID of a shipped DAG names a task that DAG has.

    Reads the current tree: every tracked JSON object and every Python dict, call with keyword arguments or ``SubmissionRequest`` call (by its field order) that
    holds a ``dag_id`` and a ``task_id`` as string literals, an empty string included. Python source is read as bytes, so a declared encoding applies, and the
    tracked paths come from a NUL-separated list. Only the DAGs of ``orchestration.graph.GRAPH_DAGS`` are judged. A DAG outside that inventory is not: five real
    DAG files under ``dags/`` (the drift, ingestion and metadata DAGs) lie outside it, and so does a made-up fixture DAG. A value that is not a literal is not
    judged either. These files are skipped: a tracked path that cannot be read, a Python file that does not parse (Ruff blocks it at commit) and a JSON file
    that does not parse or is not UTF-8 (no other hook is guaranteed to read every JSON path: the schema hook reads only the mapped files, workflows and schema
    definitions, and a fixture may hold bad JSON on purpose). A JSON finding names the line of its ``task_id`` key. When the keys found in the text and in the
    parsed value differ in number, it names the path of the object instead, for example ``rows[1]``.
    """
    from orchestration import graph, interface

    names = [field.name for field in fields(interface.SubmissionRequest)]
    dag_at, task_at = names.index("dag_id"), names.index("task_id")
    tasks = {dag: sorted(graph.reference_graph(dag)) for dag in graph.GRAPH_DAGS}
    findings = []
    for path in sorted(name for name in git("ls-files", "-z", "*.json", "*.py").split("\0") if name):
        try:
            data = Path(path).read_bytes()
            found: list[tuple[str, str | None, str]]
            if path.endswith(".json"):
                text = data.decode("utf-8")
                pairs = json_task_ids(json.loads(text))
                lines = [text.count("\n", 0, match.start()) + 1 for match in TASK_KEY.finditer(text)]
                found = [
                    (f"{path}:{lines[index]}" if len(lines) == len(pairs) else f"{path} ({where.removeprefix('$.')})", dag, task)
                    for index, (dag, task, where) in enumerate(pairs)
                ]
            else:
                found = [(f"{path}:{line}", dag, task) for line, dag, task in python_task_ids(ast.parse(data), dag_at, task_at)]
        except (OSError, SyntaxError, ValueError, RecursionError, MemoryError):
            continue
        for location, dag, task in found:
            if dag in tasks and task not in tasks[dag]:
                fix = "name a task the DAG has, or use a DAG name that is not shipped if the fixture is not about a real DAG"
                findings.append(Finding(location, f"task '{task}' is not a task of {dag}. Its tasks are {', '.join(tasks[dag])}", TASK_IDS_RULE, fix))
    return findings


def plain_task_id(source: str, node: ast.expr) -> bool:
    """Whether ``node`` is one plain ASCII string literal as the source writes it: one pair of quotes round ASCII letters, digits, ``_``, ``-`` and ``.``, with
    no prefix, no escape, no concatenation and no f-string."""
    if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
        return False
    segment = ast.get_source_segment(source, node)
    return segment is not None and PLAIN_TASK_ID.fullmatch(segment) is not None


def task_id_literals() -> list[Finding]:
    """Each ``task_id`` argument in a tracked Python file of ``dags/`` or ``airflow_plugins/`` is one plain ASCII string literal (``plain_task_id``).

    A keyword ``task_id=`` and the ``"task_id"`` key of a dict literal (``**{"task_id": ...}``) are arguments. The rule leaves one spelling of a task ID to
    read in the source. It does not make the inventory (``TASK_INVENTORY``): Airflow's load of the DAGs does, whatever the source spells. A file that cannot
    be read or parsed (a syntax error, an expression too deep for the parser, a text that is not in its declared encoding) is a finding.
    """
    findings = []
    fix = "write the task ID as one string literal of ASCII letters, digits, '_', '-' and '.', with no escape, no f-string and no concatenation"
    for path in sorted(name for name in git("ls-files", "-z", "*.py").split("\0") if name.startswith(TASK_LITERAL_FOLDERS)):
        if not Path(path).is_file():
            continue
        try:
            data = Path(path).read_bytes()
            source = data.decode(tokenize.detect_encoding(io.BytesIO(data).readline)[0])
            tree = ast.parse(source)
        except (OSError, SyntaxError, ValueError, RecursionError, MemoryError, LookupError) as error:
            findings.append(Finding(path, f"cannot be read for the task_id rule: {type(error).__name__}", TASK_LITERAL_RULE, "repair or replace the file"))
            continue
        for node in ast.walk(tree):
            pairs: list[ast.expr] = []
            if isinstance(node, ast.keyword) and node.arg == "task_id":
                pairs.append(node.value)
            elif isinstance(node, ast.Dict):
                pairs.extend(value for key, value in zip(node.keys, node.values, strict=True) if isinstance(key, ast.Constant) and key.value == "task_id")
            findings += [
                Finding(f"{path}:{value.lineno}", "task_id is not one plain ASCII string literal", TASK_LITERAL_RULE, fix)
                for value in pairs
                if not plain_task_id(source, value)
            ]
    return findings


def missing_command_modules() -> list[Finding]:
    """A ``python -m`` command of a module of this repository names a module that exists: ``<path>.py`` or ``<path>/__main__.py``.

    Reads the current tree: the files that describe current behavior (``reference_files``) outside data/. A module is this repository's when its first name part
    is a top-level name of tracked Python code, below the project root or an import root that pyproject.toml declares. The module of another package is not
    judged, and neither is a flag of the command. The module token that itself ends in an ellipsis, in one pair of single, double or backtick quotes or in
    none, is a prefix in prose and is skipped. A quote of another word stays, so ``echo "python -m x..."; python -m "y"`` still judges ``y``. Another module
    on the same line is still judged. A command is read from the line and, outside Python files, from each
    quoted string of it (a Terraform or JSON value).
    """
    from scripts.quality import typecheck_importers

    try:
        roots = typecheck_importers.declared_roots(Path.cwd(), "HEAD")
    except ValueError as error:
        raise SystemExit(f"command-modules: cannot read the import roots, so a module cannot be matched by its path: {error}") from error
    tracked = set(git("ls-files").splitlines())
    first_party = {typecheck_importers.module_of(path, roots).split(".")[0] for path in tracked if path.endswith(".py")}
    folders = ["", *[f"{folder}/" for folder in roots]]
    findings = []
    for path, lines in sorted(reference_files().items()):
        if path.startswith("data/"):
            continue
        for number, line in enumerate(lines, 1):
            quoted = [] if path.endswith(".py") else [first or second for first, second in COMMAND_STRING.findall(line)]
            for module in dict.fromkeys(m for text in (line, *quoted) for m in command_modules(ELLIPSIS_MODULE.sub(r"\1-", text))):
                base = module.replace(".", "/")
                if module.split(".")[0] in first_party and not any(
                    f"{folder}{base}{tail}" in tracked for folder in folders for tail in (".py", "/__main__.py")
                ):
                    problem = f"python -m {module} names a module that does not exist: there is no {base}.py or {base}/__main__.py"
                    findings.append(Finding(f"{path}:{number}", problem, COMMAND_MODULES_RULE, "name a module that exists, or update the command"))
    return findings


def is_conventional(subject: str) -> bool:
    """Return whether a commit subject follows Conventional Commits.

    Accepts ``feat(infra): add a tag``, ``fix: handle an empty file`` and ``feat(infra)!: drop a stack``; rejects
    ``Update README``, ``fix:handle empty input``, ``update(infra): add a tag`` and ``docs(readme): ``. Git's default
    "Merge ..." and "Revert ..." subjects fail: ``main`` keeps a linear history, and a revert is written ``revert: <subject>``.
    """
    return CONVENTIONAL_SUBJECT.fullmatch(subject) is not None


def commit_subjects(subjects: list[tuple[str, str]]) -> list[Finding]:
    """Check (location, subject) pairs and return a finding for each non-conforming subject."""
    fix = "reword as <type>(<scope>): <description>, for example docs(readme): add setup steps"
    return [
        Finding(where, f"not a Conventional Commit: {subject!r}", f"{POLICY}: commit messages", fix)
        for where, subject in subjects
        if not is_conventional(subject)
    ]


def attribution_findings(location: str, message: str) -> list[Finding]:
    """Check the whole commit message for AI credit, preserving human co-author trailers and ordinary mentions."""
    findings = []
    for number, line in enumerate(message.splitlines(), 1):
        credit = AI_CREDIT.match(line) or AI_GENERATED.match(line)
        if AI_SESSION.match(line) or (credit and AI_NAMES.search(credit.group(1))):
            findings.append(
                Finding(
                    f"{location}:{number}",
                    "AI attribution in commit message",
                    f"{POLICY}: commit messages",
                    "remove the AI credit or session line. Keep human co-authors and factual descriptions of the change",
                )
            )
    return findings


def plan_reference_findings(location: str, message: str, *, comments: bool = False) -> list[Finding]:
    """Check each message line for internal plan references; Git's comment lines are not part of the message."""
    findings = []
    for number, line in enumerate(message.splitlines(), 1):
        if comments and line.startswith("#"):
            continue
        for form, pattern in PLAN_REFERENCES:
            if pattern.search(line):
                findings.append(
                    Finding(
                        f"{location}:{number}",
                        f"internal plan reference in commit message: {form}",
                        f"{POLICY}: commit messages",
                        "say what changed in plain words. Keep unit and lane codes, review rounds, patch hashes and snapshot IDs in the plan records",
                    )
                )
    return findings


def message_findings(location: str, message: str, *, comments: bool = False) -> list[Finding]:
    """Apply the subject, attribution and plan-reference policies without printing message bodies into check logs."""
    subject = next((line for line in message.splitlines() if not (comments and line.startswith("#"))), "")
    return commit_subjects([(location, subject)]) + attribution_findings(location, message) + plan_reference_findings(location, message, comments=comments)


def commit_message(path: str) -> list[Finding]:
    """Check the proposed message, excluding Git's edited verbose patch but preserving non-edited message bodies."""
    message = Path(path).read_text()
    if os.environ.get("GIT_EDITOR") != ":":
        comment = run_command("git", ["config", "--get", "core.commentString"])
        if comment.returncode == 1:
            comment = run_command("git", ["config", "--get", "core.commentChar"])
        if comment.returncode not in (0, 1):
            raise RuntimeError("cannot read Git's comment configuration")
        prefix = comment.stdout.strip() or "#"
        prefixes = list("#;@!$%^&|:") if prefix == "auto" else [prefix]
        for marker in (f"{item} ------------------------ >8 ------------------------" for item in prefixes):
            before, separator, after = message.partition(f"\n{marker}\n")
            if separator and any(line.startswith("diff --git ") for line in after.splitlines()):
                message = before
                break
    return message_findings(path, message, comments=True)


def commit_range(start: str, end: str) -> list[Finding]:
    """CI: check every complete commit message in ``start..end``; unreadable revisions fail closed."""
    findings = []
    for commit in git("rev-list", f"{start}..{end}").splitlines():
        message = git("show", "-s", "--format=%B", commit)
        findings.extend(message_findings(f"commit {commit}", message))
    return findings


def privacy_files() -> list[str]:
    """Every file Git does not ignore, tracked and untracked, hidden files included: the files that can reach GitHub."""
    return sorted(set(git("ls-files", "--cached", "--others", "--exclude-standard").splitlines()))


# An entry reads "<type> <key> -- <reason> -- <expiry>". The expiry field matches this exactly, with nothing before or after it.
EXPIRY_FIELD = re.compile(r"permanent|expires [0-9]{4}-[0-9]{2}-[0-9]{2}|expires-when path-absent:\S+")
PRINTABLE_ASCII = re.compile(r"[ -~]*")  # Space (0x20) through tilde (0x7E): a tab, a carriage return and any non-ASCII character are outside it.
ENTRY_SHAPE = "allowlist entry must read '<type> <key> -- <reason> -- <expiry>'"
EXPIRY_FIX = "end the entry with ' -- permanent', ' -- expires YYYY-MM-DD' or ' -- expires-when path-absent:<glob>', after the reason"
CLOCK: list[datetime.date] = []  # Holds the date --today sets; empty means the real UTC date.
PERMANENT: dict[str, dict[str, int]] = {}  # Allowlist file -> entry type -> permanent entries read in this run.


def set_today(day: str) -> None:
    """Fix the date that allowlist expiry is judged against (--today), so a test can pin it."""
    CLOCK[:] = [datetime.date.fromisoformat(day)]


def allowlist_today() -> datetime.date:
    """The UTC date an allowlist entry's expiry is judged against."""
    return CLOCK[0] if CLOCK else datetime.datetime.now(datetime.UTC).date()


@functools.cache
def tracked_paths() -> list[str]:
    """The files in the Git index; an expiry event reads this, so a deleted file is gone as soon as the deletion is staged."""
    return [path for path in git("ls-files", "-z").split("\0") if path]


def names_expiry(reason: str) -> bool:
    """Whether the reason names an expiry, in any case or width: NFKC and case folding bring lookalike forms of the words together."""
    folded = unicodedata.normalize("NFKC", unicodedata.normalize("NFKC", reason).casefold())
    return "expires" in folded or "permanent" in folded


def expiry_problems(field: str, today: datetime.date, tracked: Callable[[], list[str]]) -> list[str]:
    """Return what is wrong with an entry's expiry field: malformed, an impossible date, or already expired. The field is not trimmed."""
    if not EXPIRY_FIELD.fullmatch(field):
        return ["allowlist entry with a malformed expiry field"]
    if field.startswith("expires-when "):
        glob = field.partition(":")[2]
        return [] if any(fnmatch.fnmatchcase(path, glob) for path in tracked()) else [f"allowlist entry expired: no tracked file matches {glob}"]
    if field.startswith("expires "):
        try:
            day = datetime.date.fromisoformat(field.removeprefix("expires "))
        except ValueError:
            return ["allowlist entry with an invalid expiry date"]
        return [f"allowlist entry expired on {day.isoformat()}"] if day < today else []
    return []


def read_allowlist(name: str, kinds: list[str], rule: str, reason: str) -> tuple[list[tuple[str, str]], list[Finding]]:
    """Read ``type key -- reason -- expiry`` entries; an entry that breaks that form is itself a finding.

    Every line holds only printable ASCII (space through tilde); a line with any other character, such as a tab, a carriage
    return, a byte order mark or an invisible character, is a finding and is read no further. The line is split on exactly two
    `` -- `` separators, with no trimming and no bracket handling. The expiry field is exactly
    ``permanent`` (counted and reported by the check that read the list, when the entry has no finding), ``expires YYYY-MM-DD``
    (valid through that UTC date) or ``expires-when path-absent:<glob>`` (expired once no tracked file matches). The reason may not
    name an expiry. An entry with a finding stays in the result, so its own finding is the only one it raises.
    The expiry field is the only expiry the check reads; the reason is free text and is not interpreted. The ban on the literal words is a cheap
    guard, not a reading of the reason; a reason worded to mislead is left to review.
    """
    entries: list[tuple[str, str]] = []
    findings: list[Finding] = []
    PERMANENT.pop(name, None)
    if not Path(name).exists():
        return entries, findings
    today = allowlist_today()
    # Bytes, not text mode: text mode would turn a carriage return into a line end before the check sees it.
    for number, line in enumerate(Path(name).read_bytes().decode("utf-8", errors="replace").split("\n"), 1):
        location = f"{name}:{number}"
        if not PRINTABLE_ASCII.fullmatch(line):
            fix = "use only space through tilde; a tab, a carriage return (Windows line ends), a byte order mark and invisible characters are refused"
            findings.append(Finding(location, "allowlist lines may contain only printable ASCII", rule, fix))
            continue
        if not line.strip() or line.startswith("#"):
            continue
        parts = line.split(" -- ")
        head = re.fullmatch(r"(\S+) (\S+)", parts[0])
        if not head:
            findings.append(Finding(location, ENTRY_SHAPE, rule, "write the type and the key with one space between them"))
            continue
        if head.group(1) not in kinds:
            findings.append(Finding(location, "allowlist entry with an unknown type", rule, f"use one of: {', '.join(kinds)}"))
            continue
        if len(parts) == 1 or not parts[1].strip():
            findings.append(Finding(location, "allowlist entry without a reason", rule, f"add ' -- <{reason}> -- <expiry>'"))
            continue
        entries.append((head.group(1), head.group(2)))
        problems = []
        if names_expiry(parts[1]):
            problems.append("allowlist entry: the reason may not name an expiry; put it in the expiry field")
        if len(parts) == 2:
            problems.append("allowlist entry without an expiry")
        elif len(parts) > 3:
            problems.append("allowlist entry with more than two ' -- ' separators")
        else:
            problems.extend(expiry_problems(parts[2], today, tracked_paths))
        if len(parts) == 3 and parts[2] == "permanent" and not problems:
            counts = PERMANENT.setdefault(name, {})
            counts[head.group(1)] = counts.get(head.group(1), 0) + 1
        findings.extend(Finding(location, problem, rule, EXPIRY_FIX) for problem in problems)
    return entries, findings


def permanent_summary() -> str:
    """One line naming each allowlist read in this run that holds permanent entries, with the count per entry type."""
    parts = [
        f"{name} {sum(counts.values())} ({', '.join(f'{kind} {count}' for kind, count in sorted(counts.items()))})"
        for name, counts in sorted(PERMANENT.items())
    ]
    return f"permanent allowlist entries: {'; '.join(parts)}\n" if parts else ""


def privacy_allowlist() -> tuple[list[tuple[str, str]], list[Finding]]:
    """Privacy allowlist entries by finding type and path glob."""
    return read_allowlist(ALLOWLIST, [*PRIVACY_PATTERNS, "env-value"], PRIVACY_RULE, "why this value is intentionally public")


def env_assignments(text: str) -> tuple[list[tuple[str, str]], list[int]]:
    """Every key and value the whole .env sets, and the line numbers of statements that cannot be parsed and name an identifying key.

    The dotenv parser the renderer uses reads the whole file at once, so export prefixes, quotes, inline comments and multiline values give exactly
    the assignments the application loads; text inside a value or a comment is never read as an assignment.
    """
    from dotenv.parser import parse_stream

    pairs, unreadable = [], []
    for binding in parse_stream(io.StringIO(text)):
        if binding.error:
            line = statement_key_line(binding.original.string, binding.original.line)
            if line is not None:
                unreadable.append(line)
        elif binding.key is not None and binding.value is not None:
            pairs.append((binding.key, binding.value))
    return pairs, unreadable


def statement_key_line(statement: str, first_line: int) -> int | None:
    """The line of a statement dotenv cannot read when the key it starts with is identifying or cannot be read, else None.

    The statement's own key is read with dotenv's key grammar (export prefix, quoted or unquoted key), as the application would read it. Text after the
    key belongs to the value dotenv failed to read, so a line inside it is never taken as an assignment of its own.
    """
    from dotenv.parser import Error, Reader, _export, _multiline_whitespace, parse_key

    # dotenv's Reader drops a byte-order mark only at the start of its stream; the newline keeps one inside the file as part of the key, as the full parse does.
    reader = Reader(io.StringIO("\n" + statement))
    reader.read_regex(_multiline_whitespace)
    reader.read_regex(_export)
    line = first_line + statement[: len(statement) - len(statement.lstrip())].count("\n")
    try:
        key = parse_key(reader)
    except Error:
        return line
    if key is None:
        return None
    return line if ENV_VALUE_KEYS.search(key.upper()) else None


def project_name_prefixes(assignments: list[tuple[str, str]]) -> set[str]:
    """The lower-case name prefixes of .env's PROJECT_NAME, dashes and underscores treated alike.

    A project whose AWS profile follows its naming standard names that profile after the project prefix, so the value
    is a public name, not an environment-specific secret. Longer values, such as a bucket named after the project,
    stay checked.
    """
    segments: list[str] = []
    for key, value in assignments:
        if key.upper() == "PROJECT_NAME":
            # Only a plain one-line name is a project name; any other value exempts nothing.
            segments = value.lower().replace("_", "-").split("-") if PROJECT_NAME_VALUE.fullmatch(value) else []
    return {"-".join(segments[:count]) for count in range(1, len(segments) + 1)}


def project_profile(path: Path) -> str:
    """The project profile <project>_<environment> when the renderer accepts the whole .env, else an empty string.

    The Terraform stacks require that profile name, and it is built only from the public project name and dev or prod, so it is a public name.
    The renderer's own literal dotenv reading and validation decide it; an .env it refuses exempts nothing.
    """
    from scripts.infrastructure.render_project_config import ConfigurationError, load_configuration

    try:
        storage, _ = load_configuration(path)
    except (ConfigurationError, OSError, ValueError):
        return ""
    return storage.get("aws_profile", "")


def env_values() -> tuple[list[str], list[Finding]]:
    """Values of identifying keys in the project's .env (profile, bucket, account, host), never printed, and a finding for each identifying
    statement the parser cannot read, because a value the scan cannot read it cannot look for."""
    if not Path(".env").is_file():
        return [], []
    assignments, unreadable = env_assignments(Path(".env").read_text())
    findings = [Finding(f".env:{line}", "identifying .env line cannot be parsed", PRIVACY_RULE, ENV_PARSE_FIX) for line in unreadable]
    public = project_name_prefixes(assignments)
    profile = project_profile(Path(".env"))
    values = []
    for key, value in assignments:
        named = value.lower().replace("_", "-")
        if ENV_VALUE_KEYS.search(key.upper()) and len(value) >= 4 and named not in public:
            if "ACCOUNT" in key.upper() and value == SYNTHETIC_ACCOUNT_ID:
                continue
            if profile and key == "AWS_PROFILE" and value == profile:
                continue
            values.append(value)
    return values, findings


def reserved_domain(domain: str) -> bool:
    """Whether an email domain is reserved: below a reserved top-level domain, or equal to a reserved name or a subdomain of one."""
    return domain.endswith(RESERVED_TOP_LEVEL_DOMAINS) or any(domain == name or domain.endswith("." + name) for name in RESERVED_DOMAINS)


def exempt_match(kind: str, match: re.Match[str]) -> bool:
    """Whether a privacy match is a reserved email domain or the one synthetic account ID. No home path is exempt."""
    if kind == "email":
        return reserved_domain(match.group(1).lower())
    if kind == "aws-account":
        return (match.group(1) or match.group(2)) == SYNTHETIC_ACCOUNT_ID
    return False


def other_twelve_digits(line: str) -> bool:
    """Whether a line holds a 12-digit number other than the synthetic account ID, which an account match must not hide.

    The last group of a UUID can be 12 digits (a resource ID in an ARN), so UUIDs are not counted.
    """
    return any(number != SYNTHETIC_ACCOUNT_ID for number in TWELVE_DIGITS.findall(UUID.sub("", line)))


def unescape(text: str, quotes: bool = True) -> str:
    """Decode the backslash forms of a character (hex, Unicode, octal), an escaped slash, a pair of backslashes and, with ``quotes``, an escaped quote.

    A line keeps its escaped quotes: they are the quotes of a string around its text, so they stay out of the shell reading of the line. The text of each
    string is decoded apart, with its quotes, by ``string_contents``.
    """

    def one(match: re.Match[str]) -> str:
        if match.group(5):
            return match.group(5) if quotes or match.group(5) not in ESCAPED_QUOTES else match.group(0)
        code = int(match.group(1) or match.group(2) or match.group(3) or match.group(4), 8 if match.group(4) else 16)
        return chr(code) if code <= sys.maxunicode else match.group(0)

    return ESCAPE.sub(one, text)


def decoded_views(line: str, quotes: bool = False) -> set[str]:
    """The line and what it reads as after percent and backslash decoding, in every order up to three rounds."""
    views = {line}
    pending = [line]
    for _ in range(3):
        pending = [view for text in pending for view in (urllib.parse.unquote(text), unescape(text, quotes)) if view not in views]
        views.update(pending)
    return views


def string_contents(line: str) -> list[str]:
    """The text inside each quoted string of a line that holds a backslash, without the quotes around it (a JSON or YAML string, a Python string)."""
    return [match.group(1) if match.group(1) is not None else match.group(2) for match in STRING_LITERAL.finditer(line) if "\\" in match.group()]


def lex_words(text: str) -> list[tuple[str, list[int], str]]:
    """Split text into shell words: the value of each, with quotes and escapes resolved, the lexical segment of each character and the character before it.

    A quote (double, single or backtick) holds any character. A backslash escapes a quote, a space or a backslash outside quotes, and a quote or a backslash
    inside double quotes. Any other backslash stays, so a Windows path keeps its separators. A character that a quote or an escape puts right below a
    home root has another segment than the root. The character before a word stays with it, since a route such as (api)/users/login starts no path.
    """
    words = []
    chars: list[str] = []
    segments: list[int] = []
    lead = ""
    segment = 0
    quote = ""
    started = False
    index = 0
    while index < len(text):
        char = text[index]
        following = text[index + 1 : index + 2]
        if quote:
            if char == quote:
                quote = ""
                segment += 1
            else:
                if char == "\\" and quote == '"' and following and following in '"\\`$':
                    index += 1
                    char = following
                lead = text[index - 1 : index] if not chars else lead
                chars.append(char)
                segments.append(segment)
        elif char in SHELL_BREAKS:
            if started:
                words.append(("".join(chars), segments, lead))
                chars, segments, started = [], [], False
            segment += 1
        else:
            started = True
            if char in HOME_QUOTES:
                quote = char
                segment += 1
            elif char == "\\" and following and following in "\"'` \\" + SHELL_BREAKS:
                index += 1
                segment += 1
                lead = text[index - 1 : index] if not chars else lead
                chars.append(following)
                segments.append(segment)
                segment += 1
            else:
                lead = text[index - 1 : index] if not chars else lead
                chars.append(char)
                segments.append(segment)
        index += 1
    if started:
        words.append(("".join(chars), segments, lead))
    return words


def name_found(rest: str, root_segment: int, segments: list[int] | None, base: int) -> bool:
    """Whether the folder at the start of ``rest``, the path below a home root, is a concrete name and not a placeholder.

    Quotes that stay in the text are literal characters of a quoted reading (an escaped quote), so they are skipped. A folder that starts with an escape is
    a name unless the whole folder is a placeholder. A space is a name character only when a quote or an escape put it right below the root.
    """
    start = 0
    while start < len(rest) and rest[start] in HOME_QUOTES:
        start += 1
    if start == len(rest):
        return False
    first = rest[start]
    if first in HOME_SPACES:
        stop = start
        while stop < len(rest) and rest[stop] in " \t":
            stop += 1
        return segments is not None and stop < len(rest) and rest[stop] not in HOME_DELIMITERS and segments[base + start] != root_segment
    if first == "%":
        folder = ENCODED_FOLDER.match(rest, start)
        return bool(folder and ENCODED_PART.search(folder.group()) and not PLACEHOLDER_PART.fullmatch(folder.group()))
    return first not in HOME_DELIMITERS


def home_root_found(kind: str, root: str, rest: str, segments: list[int] | None, base: int, tail: Callable[[int], str], climbs: bool) -> bool:
    """Apply the one rule to the path below a home root.

    ``rest`` starts the path below the root, and its first folder is what counts. ``tail(offset)`` is the path from that offset in the whole token, with the
    folders that cancel each other removed, and ``climbs`` says whether the token climbs out of a folder at all. The path is a finding when its first
    folder is a concrete name, as written or after the path is normalized. The macOS Shared folder is no home, but only while the normalized path stays in it.
    """
    folder = rest.split("/", 1)[0]
    if kind == "mac" and folder.casefold() == "shared":
        resolved = posixpath.normpath("/Users/Shared/" + tail(len(folder) + 1)).casefold()
        return resolved != "/users/shared" and not resolved.startswith("/users/shared/")
    if name_found(rest, segments[base - 1] if segments else 0, segments, base):
        return True
    if not climbs:
        return False
    prefix = {"linux": "/home/", "mac": "/Users/", "windows": root[0] + ":\\Users\\"}[kind]
    normal = (ntpath if kind == "windows" else posixpath).normpath(prefix + tail(0))
    return normal.casefold().startswith(prefix.casefold()) and name_found(normal[len(prefix) :], 0, None, 0)


def folder_stand_in(folder: str) -> str:
    """A folder that the path rules read as the folder is read: a short one as written, a long one as a bounded name or a bounded non-name.

    The rules compare a folder only with the names root, Users, home and Shared, and read the first character, the quotes before it and the percent
    escapes of the rest as name_found does, so a long folder cannot equal a name and one answer from name_found stands for all of its text.
    """
    if len(folder) <= FOLDER_KEPT:
        return folder
    return ("A" if name_found(folder, 0, None, 0) else "<") * (FOLDER_KEPT + 1)


def folded_tails(text: str, starts: set[int], separators: re.Pattern[str], joiner: str) -> dict[int, str]:
    """For each start, a short path that normalizes like ``text[start:]``: the folders that climb out of the start and the first two folders that stay.

    Each start is the position after a separator. One pass from the right reads each folder once and keeps a bounded stand-in for it, so work and
    storage stay linear however many home roots the text holds and however long a folder that survives them is.
    """
    tails: dict[int, str] = {}
    if not starts:
        return tails
    first = min(starts)
    climbs = 0
    names: deque[str] = deque(maxlen=2)
    stop = len(text)
    begins = [match.end() for match in separators.finditer(text, first)]
    for begin in [*reversed(begins), first]:
        size = stop - begin
        if size == 2 and text.startswith("..", begin):
            climbs += 1
        elif size > 1 or (size == 1 and text[begin] != "."):
            if climbs:
                climbs -= 1
            else:
                names.appendleft(folder_stand_in(text[begin:stop]))
        if begin in starts:
            tails[begin] = joiner.join([".."] * min(climbs, 3) + list(names))
        stop = begin - 1
    return tails


def path_from(path: str, offset: int) -> str:
    """The path from an offset."""
    return path[offset:]


def folded_from(tails: dict[int, str], begin: int, offset: int) -> str:
    """The folded path from an offset after ``begin``."""
    return tails.get(begin + offset, "")


def file_url_found(text: str, position: int = 0) -> bool:
    """Whether a local file address from ``position``, with any host (localhost, an IP address or another name), has a home path with a user name."""
    for url in FILE_URL.finditer(text, position):
        try:
            path = urllib.parse.urlsplit(url.group().rstrip(FILE_URL_TRAIL)).path
        except ValueError:
            continue
        root = FILE_URL_ROOT.match(path)
        if root:
            rest = path[root.end() :]
            if home_root_found("mac", root.group(), rest, None, 0, functools.partial(path_from, rest), ".." in rest):
                return True
    return False


def word_has_home(value: str, segments: list[int], lead: str = "") -> bool:
    """Whether one shell word holds a home path with a user name. ``lead`` is the character before the word, which a path start must not follow."""
    probe = lead + value
    shift = len(lead)
    found = []
    posix_starts: set[int] = set()
    windows_starts: set[int] = set()
    for match in HOME_ROOT.finditer(probe, shift):
        kind = str(match.lastgroup)
        begin = match.end() - shift
        if kind == "windows":
            cut = ANY_SEPARATOR.search(value, begin)
            windows_starts.add(begin)
        else:
            cut = SLASH_SEPARATOR.search(value, begin)
            posix_starts.add(begin)
        stop = cut.start() if cut else len(value)
        if kind == "mac" and value[begin:stop].casefold() == "shared":
            posix_starts.add(stop + 1)
        found.append((kind, match.group(), begin, stop))
    if found and ".." in value:
        posix_tails = folded_tails(value, posix_starts, SLASH_SEPARATOR, "/")
        windows_tails = folded_tails(value, windows_starts, ANY_SEPARATOR, "\\")
    else:
        posix_tails = windows_tails = {}
    climbed = value.rfind("..")
    for kind, root, begin, stop in found:
        tails = windows_tails if kind == "windows" else posix_tails
        if home_root_found(kind, root, value[begin:stop], segments, begin, functools.partial(folded_from, tails, begin), climbed >= begin):
            return True
    return TILDE_NAME.search(probe, shift) is not None or file_url_found(probe, shift)


def home_path_found(line: str) -> bool:
    """Whether a line holds a home path with a user name, in its text or in any decoded reading of it.

    A local file address is also read as a whole token, up to white space, since a shell separator inside it (; ( ) & |) ends no address."""
    views = decoded_views(line) if "%" in line or "\\" in line else {line}
    for text in string_contents(line):
        views |= decoded_views(text, True)
    hinted = [view for view in views if HOME_HINT.search(view)]
    return any(word_has_home(value, segments, lead) for view in hinted for value, segments, lead in lex_words(view)) or any(
        file_url_found(view) for view in hinted
    )


def line_privacy(line: str, values: list[str]) -> list[str]:
    """Return the privacy finding types on one line."""
    kinds = []
    for kind, (_, pattern) in PRIVACY_PATTERNS.items():
        if kind == "home-path":
            if home_path_found(line):
                kinds.append(kind)
            continue
        matches = list(pattern.finditer(line))
        if any(not exempt_match(kind, match) for match in matches) or (kind == "aws-account" and matches and other_twelve_digits(line)):
            kinds.append(kind)
    if any(value in line for value in values):
        kinds.append("env-value")
    return kinds


UNREADABLE_FIX = "repair or replace the file, or review it by hand and ask the owner"
ENV_PARSE_FIX = "fix the quoting of that .env line (close every quote) so the dotenv parser reads it, then rerun the scan"


def document_findings(path: str, data: bytes, allowed: list[tuple[str, str]]) -> list[Finding]:
    """The members of an Office or PDF file that hold a user directory path, one finding each; neither the value nor a member name is reported.

    A member is named by its position and kind. An unreadable package, a package with two members of one name and an unreadable member are findings too,
    with a fixed text, so that a file the scan cannot open is never taken as clean.
    """
    description = PRIVACY_PATTERNS["home-path"][0]
    try:
        members = document_paths.members_with_user_path(data, Path(path).suffix, home_path_found)
    except document_paths.UnreadableDocument as error:
        return [Finding(path, f"unreadable document: {error}", PRIVACY_RULE, UNREADABLE_FIX)]
    except Exception:
        # Whatever else a reader raises may quote the file, so only a fixed text is reported; the file still fails the scan.
        return [Finding(path, "unreadable document: the file cannot be read", PRIVACY_RULE, UNREADABLE_FIX)]
    if any(entry_kind == "home-path" and fnmatch.fnmatch(path, glob) for entry_kind, glob in allowed):
        return []
    return [Finding(f"{path}!{member}", description, PRIVACY_RULE, PRIVACY_FIX) for member in members]


def privacy_scan() -> tuple[list[Finding], list[str]]:
    """Scan whole files, not the diff, for personal data and environment-specific values; never report the value."""
    allowed, findings = privacy_allowlist()
    values, unparsed = env_values()
    findings += unparsed
    unreviewed = []
    descriptions = {kind: description for kind, (description, _) in PRIVACY_PATTERNS.items()} | {"env-value": "value declared in .env"}
    for path in privacy_files():
        if path == ".env" or os.path.islink(path) or not os.path.isfile(path):
            continue
        data = Path(path).read_bytes()
        if Path(path).suffix.lower() in document_paths.DOCUMENT_SUFFIXES and not data.startswith(LFS_POINTER):
            findings += document_findings(path, data, allowed)
        try:
            if b"\0" in data[:8192]:
                raise UnicodeDecodeError("utf-8", data[:1], 0, 1, "binary")
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            unreviewed.append(f"{path}: unreviewed: cannot be read as text. Inspect it before publishing")
            continue
        for number, line in enumerate(text.splitlines(), 1):
            for kind in line_privacy(line, values):
                if not any(kind == entry_kind and fnmatch.fnmatch(path, glob) for entry_kind, glob in allowed):
                    findings.append(Finding(f"{path}:{number}", descriptions[kind], PRIVACY_RULE, PRIVACY_FIX))
    return findings, unreviewed


HUNK_START = re.compile(r"@@ -\S+ \+(?P<start>\d+)")


class ScanFailure(Exception):
    """A Git command of a pushed scan failed. The scan stops, because what it could not read it cannot call clean."""


@dataclass
class PushedCommit:
    sha: str
    message: str
    paths: list[str]
    added: list[tuple[int, int, str]]  # (index of the file in ``paths``, line number, text)
    binary: list[int]  # indexes of the binary files the commit adds or changes


def scan_git(*args: str) -> str:
    """Run Git for a pushed scan; a failed command raises ``ScanFailure`` naming it."""
    result = run_command("git", args, env=scan_environment(dict(os.environ)), errors="surrogateescape", keep_newlines=True)
    if result.returncode != 0:
        named = [argument for argument in args if not argument.startswith("-")]
        raise ScanFailure(f"git {named[0] if named else ''} failed (exit {result.returncode}), so the push cannot be scanned")
    return result.stdout


def pushed_scope(tips: list[str], excluded: list[str]) -> list[str]:
    """The revision arguments of what a push sends: every tip, and not what the destination already holds."""
    return [*tips, *(["--not", *excluded] if excluded else [])]


def redacted(path: str) -> str:
    """A path as a finding names it: its SHA-256 prefix and, for a known document or data suffix only, that suffix; never the name, which can hold a value."""
    extension = Path(path).suffix.lower()
    known = extension in {*STRUCTURED_SUFFIXES, *TERRAFORM_SUFFIXES, *CONFIG_SUFFIXES, *document_paths.DOCUMENT_SUFFIXES}
    return hashlib.sha256(path.encode("utf-8", "surrogateescape")).hexdigest()[:12] + (extension if known else "")


def pushed_commits(tips: list[str], excluded: list[str]) -> list[PushedCommit]:
    """Every commit a push newly sends with its message, its paths (read NUL-delimited) and the lines its patch adds.

    A merge is read against its first parent, so what only a merge introduces is seen. Each commit is read on its own, so a value that one commit adds and
    a later one removes is seen. The patch and the path list come from the same diff, in the same order, and a disagreement between them stops the scan.
    """
    if not tips:
        return []
    scope = pushed_scope(tips, excluded)
    commits: list[PushedCommit] = []
    tokens = scan_git("log", "-z", "--root", "--raw", "--no-renames", "--diff-merges=first-parent", "--format=%x01%H%x02%B", *scope, "--").split("\0")
    index = 0
    while index < len(tokens):
        token = tokens[index].lstrip("\n")
        if token.startswith("\x01"):
            sha, _, message = token[1:].partition("\x02")
            commits.append(PushedCommit(sha, message.rstrip("\n"), [], [], []))
            index += 1
        elif token.startswith(":") and commits and index + 1 < len(tokens):
            commits[-1].paths.append(tokens[index + 1])
            index += 2
        elif token == "":
            index += 1
        else:
            raise ScanFailure("git log gave an output the scan cannot read, so the push cannot be scanned")
    by_sha = {commit.sha: commit for commit in commits}
    patch = scan_git(
        "log",
        "--no-color",
        "--no-textconv",
        "--no-ext-diff",
        "--root",
        "--no-renames",
        "-p",
        "-U0",
        "--inter-hunk-context=0",
        "--diff-merges=first-parent",
        "--format=%x01%H",
        *scope,
        "--",
    )
    current: PushedCommit | None = None
    file_index, number, in_header = -1, 0, False
    for line in patch.split("\n"):  # Only LF ends a line of the patch: a Unicode line separator inside a line must not cut it.
        if line.startswith("\x01"):
            current, file_index, in_header = by_sha.get(line[1:]), -1, False
        elif current is None:
            continue
        elif line.startswith("diff --git "):
            file_index, in_header = file_index + 1, True
        elif in_header and BINARY_DIFF.fullmatch(line):
            current.binary.append(file_index)
        elif line.startswith("@@"):
            in_header = False
            number = int(hunk.group("start")) if (hunk := HUNK_START.match(line)) else 0
        elif not in_header and line.startswith("+"):
            current.added.append((file_index, number, line[1:]))
            number += 1
    for commit in commits:
        if any(entry[0] >= len(commit.paths) or entry[0] < 0 for entry in commit.added) or any(entry >= len(commit.paths) for entry in commit.binary):
            raise ScanFailure(f"the patch and the file list of commit {commit.sha[:12]} disagree, so the push cannot be scanned")
    return commits


def tag_message(tag: str) -> str:
    """The message of a tag object: the text after its header, which holds the tagger's own name and address."""
    return scan_git("cat-file", "tag", tag).partition("\n\n")[2]


def pushed_privacy_scan(tips: list[str], excluded: list[str], tags: list[str]) -> tuple[list[Finding], list[str]]:
    """Scan each commit a push sends (message and added lines) and each pushed tag message like ``privacy_scan`` scans files; never report the value.

    Known limits: the payload of a Git LFS file of an earlier commit is not read, and a file that cannot be read as text is
    listed as unreviewed without failing. A private key whose block is split into pieces (by a blank line, or across several commits of the push) and
    removed again in the same push is in no single patch, so the secret scan misses it; one E2E case documents this. GitHub push protection is the
    backstop for all three, and the checkout scan for a key still at the tip. Out of scope: a shallow or partial destination and a ref that is pruned
    while the gate runs.
    """
    allowed, findings = privacy_allowlist()
    values, unparsed = env_values()
    findings += unparsed
    descriptions = {kind: description for kind, (description, _) in PRIVACY_PATTERNS.items()} | {"env-value": "value declared in .env"}
    unreviewed: list[str] = []
    for commit in pushed_commits(tips, excluded):
        for number, line in enumerate(commit.message.splitlines(), 1):
            findings += [
                Finding(f"commit {commit.sha[:12]}:message:{number}", descriptions[kind], PRIVACY_RULE, PRIVACY_FIX) for kind in line_privacy(line, values)
            ]
        for file_index, number, line in commit.added:
            path = commit.paths[file_index]
            for kind in line_privacy(line, values):
                if not any(kind == entry_kind and fnmatch.fnmatch(path, glob) for entry_kind, glob in allowed):
                    findings.append(Finding(f"commit {commit.sha[:12]}:{redacted(path)}:{number}", descriptions[kind], PRIVACY_RULE, PRIVACY_FIX))
        unreviewed += [
            f"commit {commit.sha[:12]}:{redacted(commit.paths[entry])}: unreviewed: cannot be read as text. Inspect it before publishing"
            for entry in commit.binary
        ]
    for tag in tags:
        for number, line in enumerate(tag_message(tag).splitlines(), 1):
            findings += [Finding(f"tag {tag[:12]}:{number}", descriptions[kind], PRIVACY_RULE, PRIVACY_FIX) for kind in line_privacy(line, values)]
    return findings, unreviewed


LINK_TARGET = re.compile(r"\]\([^)\s]*\)")
URL = re.compile(r"https?://\S+")
# The name of an HTML tag as a whole: letters, digits and hyphens, and a namespace prefix before a colon (``svg:a``).
# ``code-label`` and ``code:label`` are no ``code``.
TAG_NAME = r"[A-Za-z][A-Za-z0-9-]*(?::[A-Za-z][A-Za-z0-9-]*)*"
# The markup of HTML text, found in one pass from left to right so that a quote decides where a tag ends: a comment, a processing instruction, a declaration, a
# CDATA section, or a tag with its whole name and its attributes. A quoted attribute value may hold ``>`` or ``<!--``.
HTML_MARKUP = re.compile(
    rf"<!--.*?(?:-->|\Z)|<\?.*?\?>|<!\[CDATA\[.*?\]\]>|<![A-Za-z][^>]*>|</?(?P<name>{TAG_NAME})(?=[\s/>])(?:\"[^\"]*\"|'[^']*'|[^<>\"'])*>",
    re.DOTALL,
)
CODE_ELEMENTS = {"pre", "code", "script", "style", "textarea"}
RAW_TEXT_ELEMENTS = {"script", "style", "textarea"}
CODE_TAG = re.compile(rf"<(/?)(?P<name>{TAG_NAME})(?=[\s/>])")
# A tag whose name has a namespace prefix. CommonMark reads it as text, so the parser would leave its attributes in the prose.
NAMESPACED_TAG = re.compile(rf"<{TAG_NAME}:{TAG_NAME}{html_re.attribute}*\s*/?>|</{TAG_NAME}:{TAG_NAME}\s*>")


def namespaced_tag(state: StateInline, silent: bool) -> bool:
    """The inline rule of a tag with a namespace prefix (``<svg:a href="x">``, ``</svg:a>``): an HTML tag, like the one the parser reads."""
    found = NAMESPACED_TAG.match(state.src, state.pos, state.posMax)
    if not found:
        return False
    if not silent:
        state.push("html_inline", "", 0).content = found.group()
    state.pos = found.end()
    return True


def locate(rule: Callable[[StateInline, bool], bool], kind: str, label: int = 0) -> Callable[[StateInline, bool], bool]:
    """Wrap an inline rule so that the token of ``kind`` it makes records where in the inline source it starts and ends (``span``).

    For an image, ``label`` is where its label starts after the start of the rule (``![``). A rule that makes no token of ``kind`` (a run of backticks with
    no closing run is plain text) records nothing: the last token is then an earlier one.
    """

    def located(state: StateInline, silent: bool) -> bool:
        start, count = state.pos, len(state.tokens)
        found = rule(state, silent)
        if found and not silent and len(state.tokens) > count and state.tokens[-1].type == kind:
            state.tokens[-1].meta["span"] = (start, state.pos)
            state.tokens[-1].meta["label"] = start + label
        return found

    return located


PROSE_PARSER = MarkdownIt("commonmark").enable("table").enable("strikethrough")
for rule_name, inline_rule, token_type, label_offset in (
    ("backticks", backtick_rule, "code_inline", 0),
    ("image", image_rule, "image", 2),
    ("html_inline", html_inline_rule, "html_inline", 0),
    ("newline", newline_rule, "softbreak", 0),
):
    PROSE_PARSER.inline.ruler.at(rule_name, locate(inline_rule, token_type, label_offset))
PROSE_PARSER.inline.ruler.after("html_inline", "namespaced_html", locate(namespaced_tag, "html_inline"))
CODE_BLOCKS = ("fence", "code_block")


def mask_links(line: str) -> str:
    """Replace link targets and URLs with a neutral word, so only prose is checked.

    A neutral word, not blanks: blanking would turn "`a`, `b` and `c`" into a comma followed by spaces and "and".
    """
    return URL.sub("url", LINK_TARGET.sub("]", line))


def blanked_markup(segment: str, word: str) -> str:
    """The word that replaces a piece of markup and one empty line for each line the piece covers, so no line number moves."""
    return word + "\n" * segment.count("\n")


def mask_html(text: str) -> str:
    """The visible text of HTML: comments, tags, attributes and the content of ``pre``, ``code``, ``script``, ``style`` and ``textarea`` are masked.

    The content of ``pre`` and ``code`` ends at the closing tag of that name that matches it among the parsed markup (an element of the same name inside it
    is counted, and other elements inside it are code), so a comment or an attribute that holds one does not end it. The content of ``script``, ``style``
    and ``textarea`` is raw text: it ends at the first ``</name`` that a space, ``/`` or ``>`` follows, and nothing inside it (a comment opener, a quote) is
    markup.
    """
    masked: list[str] = []
    position = 0
    while found := HTML_MARKUP.search(text, position):
        masked.append(text[position : found.start()])
        end, word = found.end(), ""
        name = (found.group("name") or "").lower()
        if name in CODE_ELEMENTS and not found.group().startswith("</") and not found.group().endswith("/>"):
            if name in RAW_TEXT_ELEMENTS:
                closing = re.compile(rf"</{name}(?=[\s/>])[^>]*>", re.IGNORECASE).search(text, end)
            else:
                closing, depth = None, 1
                for tag in HTML_MARKUP.finditer(text, end):
                    if (tag.group("name") or "").lower() != name or tag.group().endswith("/>"):
                        continue
                    depth += -1 if tag.group().startswith("</") else 1
                    if not depth:
                        closing = tag
                        break
            end, word = (closing.end() if closing else len(text)), "code"
        masked.append(blanked_markup(text[found.start() : end], word))
        position = end
    return "".join(masked) + text[position:]


def html_block_lines(lines: list[str], token: Token) -> dict[int, str]:
    """The masked lines of an HTML block by line index. The parser gives the block's text without its quote marks and list indent, which stay in the line."""
    first, last = token.map or (0, 0)
    content = token.content.split("\n")[: last - first]
    if len(content) != last - first:
        content = lines[first:last]
    shown = mask_html("\n".join(content)).split("\n")
    result: dict[int, str] = {}
    for index, (part, visible) in enumerate(zip(content, shown, strict=True), first):
        result[index] = lines[index][: max(0, len(lines[index]) - len(part))] + visible
    return result


def source_columns(source: str, content: str, cursor: int) -> tuple[list[int], int] | None:
    """Where each character of one content line of an inline token stands in its source line, and where it ends; None when it is not found.

    The parser drops the backslash of an escaped pipe in a table cell, so the match allows it.
    """
    pattern = "".join(r"\\?\|" if char == "|" else re.escape(char) for char in content)
    found = re.compile(pattern).search(source, cursor)
    if not found:
        return None
    columns: list[int] = []
    index = 0
    for char in content:
        columns.append(found.start() + index)
        index += 2 if char == "|" and found.group()[index] == "\\" else 1
    return columns, found.end()


def child_regions(children: list[Token] | None, base: int, limit: int) -> list[tuple[int, int, str]]:
    """The regions of the child tokens of an inline token or of an image label, as offsets in the text of the whole inline token.

    ``base`` is where the text of these tokens starts in it: 0 for the inline token, and for an image label the start of the label; ``limit`` is where that
    text ends. The parser makes the children of an image from the label alone, so their offsets are those of the label. An image label is shown as the text
    of its text tokens only, so a code span, a tag or a comment in it is masked, and an image in it is read the same way. A code element (``<pre>``,
    ``<code>``) is code up to the closing tag of its own name that matches it, an element of that name inside it counted, or up to ``limit`` when none does.
    """
    regions: list[tuple[int, int, str]] = []
    opened: int | None = None
    opener, depth = "", 0
    for child in children or []:
        if child.type == "code_inline" and "span" in child.meta:
            regions.append((base + child.meta["span"][0], base + child.meta["span"][1], "code"))
        elif child.type == "image":
            regions += child_regions(child.children, base + child.meta.get("label", 0), base + child.meta.get("span", (0, limit - base))[1])
        elif child.type == "html_inline" and "span" in child.meta:
            span = (base + child.meta["span"][0], base + child.meta["span"][1])
            tag = CODE_TAG.match(child.content)
            name = tag.group("name").lower() if tag else ""
            closing, single = bool(tag and tag.group(1)), child.content.endswith("/>")
            if opened is None and name in CODE_ELEMENTS and not closing and not single:
                opened, opener, depth = span[0], name, 1
            elif opened is not None and name == opener and not single:
                depth += -1 if closing else 1
                if not depth:
                    regions.append((opened, span[1], "code"))
                    opened = None
            elif opened is None:
                regions.append((*span, ""))
    if opened is not None:
        regions.append((opened, limit, "code"))
    return regions


def soft_breaks(children: list[Token] | None, base: int) -> list[int]:
    """Where the soft breaks (a line end inside a paragraph that is no hard break) of the child tokens of an inline token are in its text.

    The parser makes one for each line end that it reads as prose. A line end inside a link destination or title, an HTML tag or a code span makes none.
    """
    found: list[int] = []
    for child in children or []:
        if child.type == "softbreak" and "span" in child.meta:
            found.append(base + child.meta["span"][0])
        elif child.type == "image":
            found += soft_breaks(child.children, base + child.meta.get("label", 0))
    return found


def inline_regions(inline: Token) -> list[tuple[int, int, str]]:
    """The regions ``(start, end, replacement)`` of the content of one inline token that are not prose, outermost first and none inside another.

    A code span, also one in an image label, becomes the word ``code``. An HTML tag with its attributes, or a comment, becomes nothing. The text from
    ``<code>`` or ``<pre>`` (or ``<script>``, ``<style>``, ``<textarea>``) to its closing tag becomes the word ``code``.
    """
    regions = sorted(child_regions(inline.children, 0, len(inline.content)), key=lambda region: (region[0], -region[1]))
    kept: list[tuple[int, int, str]] = []
    for region in regions:
        if not kept or region[0] >= kept[-1][1]:
            kept.append(region)
    return kept


def inline_pieces(lines: list[str], inline: Token, cursors: dict[int, int]) -> list[tuple[int, int, int, str]]:
    """The source pieces ``(line index, start column, end column, replacement)`` of the regions of one inline token: one piece for each line a region covers."""
    if not inline.map:
        return []
    regions = inline_regions(inline)
    pieces: list[tuple[int, int, int, str]] = []
    offset = 0
    for number, content in enumerate(inline.content.split("\n")):
        index = inline.map[0] + number
        start, offset = offset, offset + len(content) + 1
        placed = source_columns(lines[index], content, cursors.get(index, 0)) if content else None
        if not placed:
            continue
        columns, cursors[index] = placed
        for first, last, word in regions:
            begin, end = max(first, start), min(last, offset - 1)
            if begin < end:
                pieces.append((index, columns[begin - start], columns[end - start] if end - start < len(columns) else cursors[index], word))
    return pieces


def prose_structure(text: str) -> tuple[list[tuple[int, str]], set[int]]:
    """Masked prose lines of a Markdown file as ``(line number, text)``, outside front matter, fenced code and indented code, and the numbers of the lines
    that the parser reads after a soft break, so they continue the line before them inside one paragraph, list item or quote.

    The CommonMark parser (markdown-it-py) decides which lines are code and where each code span starts and ends, also over several lines and in an image
    label, so a fence, an indented block, a double-backtick span or a list item is read as GitHub reads it. A code span, a link target and a URL become a
    neutral word. HTML is read as the page shows it: tags, attributes and comments are masked, the text between tags stays prose on its own line, and the
    content of ``<code>`` and ``<pre>`` is code. Every other line keeps its text, with its list marker, quote mark or heading mark.
    """
    lines = re.sub(r"\r\n?", "\n", text).split("\n")
    if lines and not lines[-1]:
        lines.pop()
    front = front_matter_length(lines)
    skipped = set(range(front))
    pieces: list[tuple[int, int, int, str]] = []
    blocks: dict[int, str] = {}
    cursors: dict[int, int] = {}
    continued: set[int] = set()
    for token in PROSE_PARSER.parse("\n".join([""] * front + lines[front:])):
        if token.type in CODE_BLOCKS and token.map:
            skipped.update(range(token.map[0], token.map[1]))
        elif token.type == "html_block" and token.map:
            blocks.update(html_block_lines(lines, token))
        elif token.type == "inline":
            pieces += inline_pieces(lines, token, cursors)
            if token.map:
                continued.update(token.map[0] + token.content.count("\n", 0, offset) + 2 for offset in soft_breaks(token.children, 0))
    masked = [blocks.get(index, line) for index, line in enumerate(lines)]
    for index, start, end, word in sorted(pieces, reverse=True):
        masked[index] = masked[index][:start] + word + masked[index][end:]
    shown = [(index + 1, mask_links(line) if line.strip() else "") for index, line in enumerate(masked) if index not in skipped]
    return shown, continued


def python_reference_lines(text: str) -> list[tuple[int, str]]:
    lines: list[tuple[int, str]] = []
    try:
        for token in tokenize.generate_tokens(io.StringIO(text).readline):
            if token.type == tokenize.COMMENT:
                lines.append((token.start[0], token.string))
    except (tokenize.TokenError, IndentationError):
        pass
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return lines
    source = text.splitlines()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) or not node.body:
            continue
        first = node.body[0]
        if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
            lines.extend((number + 1, source[number]) for number in range(first.lineno - 1, first.end_lineno or first.lineno))
    return sorted(lines)


def internal_reference_lines(path: str, text: str) -> list[tuple[int, str]]:
    suffix = Path(path).suffix
    if suffix in {".py", ".pyi", ".pyw"}:
        return python_reference_lines(text)
    if suffix == ".json":
        lines = []
        number, offset = 1, 0
        for match in JSON_STRING.finditer(text):
            number += text.count("\n", offset, match.start())
            offset = match.start()
            if not match.group("key"):
                try:
                    value = json.loads(match.group("value"))
                except json.JSONDecodeError:
                    value = match.group("value")[1:-1]
                lines.append((number, value))
        return lines
    comments = []
    if suffix in HASH_COMMENT_SUFFIXES or Path(path).name in {"Dockerfile", "Makefile", ".env.example"}:
        comments.append(r"\#[^\n]*")
    if suffix in C_COMMENT_SUFFIXES:
        comments.append(r"/\*.*?\*/|//[^\n]*")
    if suffix == ".sql":
        comments.append(r"--[^\n]*")
    if not comments:
        return list(enumerate(text.splitlines(), 1))
    pattern = rf"(?:{QUOTED_CODE})|(?P<comment>{'|'.join(comments)})"
    lines = []
    number, offset = 1, 0
    for match in re.finditer(pattern, text, re.DOTALL):
        number += text.count("\n", offset, match.start())
        offset = match.start()
        if match.group("comment"):
            lines.extend((number + index, line) for index, line in enumerate(match.group("comment").splitlines()))
    return lines


def internal_reference_findings(allowed: list[tuple[str, str]]) -> list[Finding]:
    findings = []
    for path in sorted(set(git("ls-files", "-z").split("\0")) - {"", WRITING_ALLOWLIST}):
        if not Path(path).is_file() or Path(path).is_symlink():
            continue
        if any(kind == "internal-reference" and fnmatch.fnmatch(path, glob) for kind, glob in allowed):
            continue
        data = Path(path).read_bytes()
        if b"\0" in data:
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            continue
        seen: set[tuple[int, str]] = set()
        for number, line in internal_reference_lines(path, text):
            line = re.sub(r"\b[a-z][a-z0-9+.-]*://[^\s<>\"'`]+", "url", line, flags=re.IGNORECASE)
            for pattern, expression in INTERNAL_REFERENCE_PATTERNS.items():
                if expression.search(line) and (number, pattern) not in seen:
                    seen.add((number, pattern))
                    findings.append(Finding(f"{path}:{number}", f"internal reference ({pattern})", WRITING_RULE, INTERNAL_REFERENCE_FIX))
    return findings


def line_matches(kind: str, path: str, article: bool, line: str, pattern: re.Pattern[str]) -> bool:
    """Whether a prose line holds the kind: article-only and changelog exemptions apply, and entities do not join words in the warn-first kinds."""
    if (kind in ARTICLE_ONLY and not article) or (kind == "history" and path in HISTORY_EXEMPT):
        return False
    text = re.sub(r"&#?\w+;", " ", line) if kind in WARN_FIRST else line
    if kind == "dash" and article:
        text = text.replace("\u2014", "")
    return bool(pattern.search(text))


def writing_check(articles: list[str], block: list[str]) -> tuple[list[Finding], list[Finding]]:
    allowed, findings = read_allowlist(WRITING_ALLOWLIST, [*WRITING_PATTERNS, "internal-reference", "wrap"], WRITING_RULE, "why this text is kept as is")
    warnings: list[Finding] = []
    for path in sorted(set(git("ls-files", "--cached", "--others", "--exclude-standard").splitlines())):
        article = any(fnmatch.fnmatch(path, glob) for glob in articles)
        if not (path.endswith(".md") or article) or path.startswith(DATA_FOLDERS) or not os.path.isfile(path):
            continue
        lines, continued = prose_structure(Path(path).read_text(errors="replace"))
        for index, (number, line) in enumerate(lines):
            hits = [
                (kind, description, fix) for kind, (description, pattern, fix) in WRITING_PATTERNS.items() if line_matches(kind, path, article, line, pattern)
            ]
            if number in continued and line and index and lines[index - 1][0] == number - 1 and not SENTENCE_END.search(lines[index - 1][1].rstrip()):
                hits.append(("wrap", *WRAP))
            for kind, description, fix in hits:
                if not any(kind == entry_kind and fnmatch.fnmatch(path, glob) for entry_kind, glob in allowed):
                    target = warnings if kind in WARN_FIRST and kind not in block else findings
                    target.append(Finding(f"{path}:{number}", description, WRITING_RULE, fix))
    target = findings if "internal-reference" in block else warnings
    target.extend(internal_reference_findings(allowed))
    return findings, warnings


FRONT_RULE = "bundle standards/documents.md#3-metadata (sections 3.1, 3.2): document front matter"
# Well-known files and .github templates need no front matter; READMEs and E2E records are out of scope.
WELL_KNOWN = {"AGENTS.md", "CLAUDE.md", "CONTRIBUTING.md", "CHANGELOG.md", "SECURITY.md", "CODE_OF_CONDUCT.md", "SUPPORT.md", "LICENSE.md"}
DESCRIPTION_LIMIT = 120
ISO_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


def load_yaml(text: str) -> object:
    """Parse YAML with PyYAML's safe loader; PyYAML ships no type hints, so it is imported by name."""
    yaml = importlib.import_module("yaml")
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ValueError(str(error).splitlines()[0]) from error


def exempt_from_front_matter(path: str) -> bool:
    """Return whether a Markdown file needs no front matter: a README, a well-known file or a .github template."""
    name = os.path.basename(path)
    return name in WELL_KNOWN or name.startswith("README") or path.startswith(".github/")


def first_h1(text: str) -> str | None:
    """The first level-one heading outside fenced code blocks."""
    fenced = False
    for line in text.splitlines():
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
        elif not fenced and line.startswith("# "):
            return line[2:].strip()
    return None


def front_matter_problems(text: str) -> list[str]:
    """Problems with one document's front matter: valid YAML with title (equal to the H1), description and last_updated."""
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        return ["no front matter: start the file with --- title, description and last_updated ---"]
    if "---" not in (line.strip() for line in lines[1:]):
        return ["front matter is not closed with a --- line"]
    end = next(number for number, line in enumerate(lines[1:], 1) if line.strip() == "---")
    try:
        data = load_yaml("\n".join(lines[1:end]))
    except ValueError as error:
        return [f"front matter is not valid YAML ({error}). Quote values that contain ': '"]
    if not isinstance(data, dict):
        return ["front matter is not valid YAML: expected key: value lines"]
    problems = []
    title, description, updated = data.get("title"), data.get("description"), data.get("last_updated")
    if not isinstance(title, str) or title != first_h1(text):
        problems.append("title does not match the H1")
    if not isinstance(description, str) or not description.strip():
        problems.append("description is missing")
    elif len(description) > DESCRIPTION_LIMIT:
        problems.append(f"description over {DESCRIPTION_LIMIT} characters ({len(description)})")
    if not (isinstance(updated, datetime.date) or (isinstance(updated, str) and ISO_DAY.fullmatch(updated))):
        problems.append("last_updated is not a YYYY-MM-DD date")
    return problems


def front_matter() -> list[Finding]:
    """Every in-scope Markdown document has valid front matter with title, description and last_updated."""
    findings = []
    for path in sorted(git("ls-files", "--cached", "--others", "--exclude-standard").splitlines()):
        if not path.endswith(".md") or path.startswith(DATA_FOLDERS) or exempt_from_front_matter(path) or not os.path.isfile(path):
            continue
        for problem in front_matter_problems(Path(path).read_text(errors="replace")):
            findings.append(
                Finding(
                    f"{path}:1",
                    problem,
                    FRONT_RULE,
                    "add or fix the front matter: title equal to the H1, description of at most 120 characters, last_updated YYYY-MM-DD",
                )
            )
    return findings


LINK_RULE = "bundle standards/conventional_docs.md section 8.9: relative repository links with no broken targets or anchors"
LINK_FIX = "link a tracked file or an existing heading, or remove the link; ignored, untracked and deleted files count as missing"


def link_findings() -> list[Finding]:
    """Every relative link of a tracked Markdown file reaches a tracked file or folder, and its #anchor a heading or HTML anchor there."""
    return [Finding(location, problem, LINK_RULE, LINK_FIX) for location, problem in check_links(git("ls-files", "-s", "-z", "--cached"), DATA_FOLDERS)]


def collector_code_versions() -> list[Finding]:
    """The code closure of each collector is in its committed code-version list (scripts/quality/committed_lists.py), as the hosted acquisition job checks."""
    from scripts.quality import committed_lists

    rule = "scripts/acquisition/tests/test_committed_code_versions.py: a collector refuses to fetch unless its committed list holds its code as it is on disk"
    fix = "add the reviewed code version of the changed closure to each affected config/acquisition/*_code_versions.json, or undo the collector change"
    return [Finding(location, problem, rule, fix) for location, problem in committed_lists.collector_problems()]


def launcher_list() -> list[Finding]:
    """config/quality/launcher_inputs.json equals what the launcher suite needs (scripts/quality/committed_lists.py), as the hosted checks require."""
    from scripts.quality import committed_lists

    rule = "scripts/quality/launcher_inputs.py: the committed list names each file the launcher suite imports or reads, and each file under its folders"
    fix = "run .venv/bin/python -m scripts.quality.launcher_inputs --write and stage config/quality/launcher_inputs.json, then review each new inventory read"
    return [Finding(location, problem, rule, fix) for location, problem in committed_lists.launcher_problems()]


def layer_glossary() -> list[Finding]:
    """Every bronze, silver and gold table and column name can be read: descriptions, the glossary and the plain words (scripts/quality/layer_glossary.py)."""
    from scripts.quality import layer_glossary as glossary

    rule = (
        "scripts/quality/layer_glossary.py: each table, declared column and column of the silver and gold column contracts, "
        "and each staging column that the bronze consumer contract names plus the two label-hold columns, is described, "
        "and each short form is explained in its publisher's words or listed"
    )
    fix = (
        "add the description, add a short form to config/lakehouse/glossary.json with the line of its publisher's page that states its meaning word for word, "
        "or add an ordinary word to config/lakehouse/glossary_plain_words.txt; "
        "after a dbt description change run .venv/bin/python -m scripts.quality.layer_glossary --write"
    )
    return [Finding(location, problem, rule, fix) for location, problem in glossary.problems(Path.cwd())]


def manifest_reads() -> list[Finding]:
    """No module on a pinned silver path opens a declaration file: the run manifest is the only input (scripts/quality/manifest_reads.py)."""
    from scripts.quality import manifest_reads as reads

    rule = "scripts/quality/manifest_reads.py: the pin writer, launcher, Airflow steps, replay and acceptance of a silver run read its run manifest only"
    fix = "read the value from the run manifest (orchestration/run_manifest.py); only scripts/lakehouse/manifest_source.py reads declaration files, to make it"
    return [Finding(item.split(": ", 1)[0], item.split(": ", 1)[1], rule, fix) for item in reads.findings()]


def warn(findings: list[Finding]) -> int:
    """Report findings without failing: the warn period before a check blocks."""
    for finding in findings:
        sys.stderr.write(f"WARN {finding.location}: {finding.problem}\n  rule: {finding.rule}\n  fix: {finding.fix}\n")
    return 0


def main() -> int:
    """Run the named check and report its findings, then count the permanent allowlist entries it read."""
    checks = [
        "credential-files",
        "data-files",
        "suppressions",
        "subprocess-imports",
        "lint-settings",
        "env-example",
        "removed-names",
        "task-ids",
        "task-id-literals",
        "command-modules",
    ]
    checks += ["unused-code", "unused-dependencies", "orphan-files", "terraform-unused", "temporary-code", "collector-code-versions", "launcher-list"]
    checks += ["layer-glossary", "name-order", "manifest-reads"]
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "check", choices=[*checks, "commit-msg", "commit-range", "privacy-scan", "writing-check", "front-matter", "docs-references", "markdown-links"]
    )
    parser.add_argument("paths", nargs="*")
    parser.add_argument("--all", action="store_true", help="privacy-scan: every file Git does not ignore (the default scope). Ignored files are never scanned")
    parser.add_argument(
        "--tip", action="append", default=[], metavar="SHA", help="privacy-scan: scan the lines added by the commits a push sends, up to this tip"
    )
    parser.add_argument("--exclude-file", metavar="FILE", help="privacy-scan with --tip: the object IDs the destination holds, one per line")
    parser.add_argument("--tag-object", action="append", default=[], metavar="SHA", help="privacy-scan: scan the message of this pushed tag object")
    parser.add_argument("--per-commit", action="store_true", help="removed-names: read one diff per commit of the range, not its net diff (hosted CI)")
    parser.add_argument("--warn", action="store_true", help="report findings without failing: a check's warn period before it blocks")
    parser.add_argument("--articles", action="append", default=[], metavar="GLOB", help="writing-check: files that hold article text (em dashes)")
    parser.add_argument(
        "--block", action="append", default=[], choices=sorted(WARN_FIRST - REVIEWED_BY_HAND), help="writing-check: make a warn-first kind block"
    )
    parser.add_argument("--today", metavar="YYYY-MM-DD", help="judge allowlist expiry against this UTC date instead of today's")
    args = parser.parse_args()
    if args.today:
        try:
            set_today(args.today)
        except ValueError:
            parser.error("--today must be a valid YYYY-MM-DD date")
    code = run(args)
    for notice in SKIPPED.values():
        sys.stderr.write(f"{notice}\n")
    sys.stdout.write(permanent_summary())
    return code


def run(args: argparse.Namespace) -> int:
    """Run the check ``args`` names."""
    if args.check == "writing-check":
        findings, warnings = writing_check(args.articles, args.block)
        if args.warn:
            return warn(findings + warnings)
        warn(warnings)
        return report(findings)
    if args.check == "privacy-scan":
        try:
            excluded = Path(args.exclude_file).read_text(encoding="utf-8").split() if args.exclude_file else []
            findings, unreviewed = pushed_privacy_scan(args.tip, excluded, args.tag_object) if args.tip or args.tag_object else privacy_scan()
        except ScanFailure as failure:
            sys.stderr.write(f"privacy scan: {failure}\n")
            return 2
        for line in unreviewed:
            sys.stderr.write(f"{line}\n")
        return warn(findings) if args.warn else report(findings)
    runners: dict[str, Callable[[], list[Finding]]] = {
        "credential-files": lambda: credential_files(args.paths),
        "data-files": lambda: data_files(args.paths),
        "suppressions": lambda: suppressions(args.paths),
        "subprocess-imports": lambda: subprocess_imports(args.paths),
        "lint-settings": lint_settings,
        "env-example": env_example,
        "removed-names": lambda: removed_names(args.per_commit),
        "task-ids": lambda: task_ids() + task_id_literals(),
        "task-id-literals": task_id_literals,
        "command-modules": missing_command_modules,
        "unused-code": unused_code,
        "unused-dependencies": unused_dependencies,
        "orphan-files": orphan_files,
        "terraform-unused": terraform_unused,
        "temporary-code": temporary_code,
        "collector-code-versions": collector_code_versions,
        "launcher-list": launcher_list,
        "layer-glossary": layer_glossary,
        "name-order": name_order,
        "manifest-reads": manifest_reads,
        "front-matter": front_matter,
        "docs-references": docs_references,
        "markdown-links": link_findings,
        "commit-msg": lambda: commit_message(args.paths[0]),
        "commit-range": lambda: commit_range(args.paths[0], args.paths[1]),
    }
    findings = runners[args.check]()
    return warn(findings) if args.warn else report(findings)


if __name__ == "__main__":
    sys.exit(main())
