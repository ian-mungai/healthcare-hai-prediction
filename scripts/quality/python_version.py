"""The project's one Python version, the check that every other Python pin in the repository names it, and the probe of an interpreter's version.

Run from the repository root:

    .venv/bin/python -m scripts.quality.python_version
    .venv/bin/python -m scripts.quality.python_version --environment <virtual environment folder>

``requires-python = "==X.Y.*"`` in ``pyproject.toml`` is the single source; ``version`` reads it. Host code that needs the version calls ``version``.
Every other place that must spell the version out is a pin that this check reads. Each file kind is read with its own parser, so every spelling its
syntax allows is a pin: TOML files, ``uv.lock`` and ``Pipfile`` (``requires-python``, ``target-version``, ``python_version``, uv's ``python-version``,
Pipfile's ``python_full_version`` and Poetry's ``python`` dependency), YAML files (every ``python-version`` or ``python_version`` value), INI files
(``python_version`` of a ``mypy`` section), Dockerfiles (each ``FROM`` image named ``python``) and the version files that uv, pyenv and asdf read
(``.python-version`` and ``.python-versions``: exactly one request line; ``.tool-versions``: exactly one ``python`` line of one version). A version file
must be a regular file (not a link) whose lines, blank and comment lines aside, are exactly that one request. A version file anywhere in the tree is read
even when Git ignores it, because uv and asdf read it from the folder they run in and its parents then too; the folders ``.venv``, ``.venvs``,
``.tools`` and ``.git`` and nested checkouts (a folder with its own ``.git``) are not part of the tree, and a folder the check cannot list is a finding.
Every setup-python step must set a literal ``python-version``; the check reads no file a workflow
names, so every ``python-version-file`` input is a finding. A TOML value that is
not a table where a table is expected holds no pin. A parsed pin must name the version in the exact form its key requires (a version file line ``X.Y`` or
``X.Y.Z``); any other value is a finding. Every file is also read line by line for the closed forms in ``PIN_FORMS`` (scripts, documents, JSON, Compose
files and comments). A file that cannot be read (no permission, a broken link, a file of a parsed kind, a version file among them, that holds a NUL
byte or is not UTF-8, at the line of its first NUL or bad byte) or that its parser cannot read is a finding; other text that is not UTF-8 is read with
each bad byte replaced, and a binary file (it holds a NUL byte) of no parsed kind is never scanned and holds no pin. Diagnostics name the version a pin
names, never a value of another form. Exit 0 when every pin names the project version, 1 with one ``path:line`` line per finding, and 2 when the
source cannot be read.

``--environment`` runs ``<folder>/bin/python --version`` and exits 0 when it reports the project version, 1 when it reports another one or none.
``environment_version`` is the same probe for host code: an environment is trusted by the version its python reports, not by its name or path.
``create_environment`` builds a virtual environment for host code at its final path, ``<destination>-<key>`` (``-r2``, ``-r3`` for a rebuild of the same
inputs), where the key hashes its inputs, and links the destination to it by one rename; nothing is moved or rewritten after the build. A new generation
folder holds a marker (``GENERATION_MARKER``) that names the run which created it and the folder's own identity; only that run ever removes it.
``create_generation`` makes the folder and writes the marker in one call and nothing else writes one, so an existing folder is never claimed. Its one
builder is configured (``HAI_PYTHON_BUILDER``, else ``config/python_builder.txt``), never searched for on PATH, and must report the project Python from
outside every environment folder and every place the system visits on the way to it, in the system's own order (a ``..`` after a link leaves the folder the
link leads to); a refusal names the setting, never its value. An environment is current only when its installed distributions equal the hashed requirements
files it was built from, both ways, counting only the lines whose markers hold here (``distribution_problems``). A linked worktree builds, switches and
removes nothing in the owner checkout's ``.venv``, ``.venvs`` or ``.tools``: it uses them as they are or stops.
Nothing removes a prior generation: owner decision A, Dec 11 2026, rule 42. ``report`` is the install run's last step. It changes nothing: it lists every
entry of ``.venvs`` and ``.tools`` and says which generation folders (``.venvs/py313-<key>[-rN]``, ``.tools/<tool>-<key>[-rN]`` for a tool of
``config/quality_tools.json``) a link in the checkout root, ``.venvs`` or ``.tools`` reaches, by filesystem identity with every link on the way followed, and
which no link reaches (``unreferenced``); when a place cannot be read it says ``cannot tell`` and calls none unreferenced. It prints no command that deletes.
A failed install run puts every prior public link back (``snapshot_links`` before the first step, ``restore_links`` on any way out with a failure).
The command line does the rest for ``scripts/install.sh``, which runs it with the configured builder: ``--run-token`` creates a random run token,
``--check-journals LINK...`` refuses when a pending switch journal sits beside a link or beside one it leads through (a linked worktree leads through the
owner's), ``--resolve-journal LINK keep-current|keep-old`` resolves one of this checkout without deleting any generation folder and refuses a ``keep-old``
that would leave a public link or alias unresolvable, ``--create-generation FOLDER --token TOKEN`` makes a folder that must not exist and records that
the run created it, ``--discard FOLDER --token TOKEN`` removes a folder that run created unless a public link or alias names it, ``--switch LINK TARGET
[--token TOKEN]`` replaces a link by one rename, ``--check-builder`` checks the configured builder (exit 0 and its banner, else the named refusal),
``--inside PATH`` exits 0 when a path reaches an environment folder, ``--contained PATH`` exits 0 when a path resolves to a place inside the checkout,
``--installed ENVIRONMENT REQUIREMENTS...`` names each distribution that differs from the lock (the environment's own interpreter lists what it sees),
``--report`` runs ``report``, ``--rollback LINK... --token TOKEN`` and ``--confirm LINK... --token TOKEN`` roll back or confirm only journals matching the
run token. A confirmation that cannot read or remove one puts every link of the run back, from the switches it holds in memory, and fails; a journal it
cannot read or remove is named by its path. A ``--rollback`` that cannot read a journal names it and changes nothing.
``--snapshot FILE`` and ``--restore FILE`` write down and put back the public links. A public link or alias
is ``.venv``, any link directly in the checkout root and any link in ``.venvs`` or ``.tools``; no run removes a folder that one names, or one it cannot
prove unnamed. ``--create-generation``, ``--switch``, ``--rollback``, ``--confirm``, ``--discard`` and ``--resolve-journal`` change nothing outside the
checkout they run in. Every link switch makes the one temporary name ``<link>.switch-link``, and the next start or rollback removes a link of that name
that a kill left.
"""

from __future__ import annotations

import argparse
import configparser
import contextlib
import hashlib
import importlib
import json
import os
import platform
import re
import secrets
import shlex
import shutil
import stat
import sys
import tomllib
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any, NamedTuple

from scripts.command_flags import Once
from scripts.process import TimeoutExpired, run_command

ROOT = Path(__file__).resolve().parents[2]
SOURCE = "pyproject.toml"
SOURCE_FORM = re.compile(r"==(?P<version>3\.\d+)\.\*")
# Each form captures the version as dotted (3.13) or as a wheel or Ruff tag (313). The tag form does not apply to uv.lock, whose abi3 wheels name the
# oldest CPython they support, not the project's.
PIN_FORMS = (
    re.compile(r"requires-python\s*=\s*\"==(?P<dotted>\d+\.\d+)\.\*\""),
    re.compile(r"python[-_]version\W{1,4}(?P<dotted>\d+\.\d+)\b"),
    re.compile(r"(?<![\w])python@?(?P<dotted>3\.\d+)(?![\d])", re.IGNORECASE),
    re.compile(r"\bpython:(?P<dotted>\d+\.\d+)(?![\d])"),
    re.compile(r"\bconstraints-(?P<dotted>\d+\.\d+)\.txt"),
    re.compile(r"\"python\":\s*\"(?P<dotted>\d+\.\d+)\""),
    re.compile(r"\bpython3(?:-venv)?=(?P<dotted>\d+\.\d+)\."),
    re.compile(r"\bPython (?P<dotted>3\.\d+)\b"),
    re.compile(r"(?<![A-Za-z])(?:cp|py)(?P<tag>3\d{2})(?!\d)"),
)
TAG_FORM = PIN_FORMS[-1]
TAG_EXEMPT = {"uv.lock"}
SKIPPED_FOLDER = "data"  # Local records and copies of recorded evidence (any folder of this name), which keep the version they recorded.
DOTTED = re.compile(r"(?P<version>3\.\d+)")
RUFF_TARGET = re.compile(r"py(?P<major>3)(?P<minor>\d+)")
DOCKER_TAG = re.compile(r"(?P<version>\d+\.\d+)(?![\d])")
INTERPRETER_FORM = re.compile(r"Python (?P<version>3\.\d+)\.\d+\S*")
INTERPRETER_SECONDS = 60
YAML_KEYS = {"python-version", "python_version"}
VERSION_FILES = {".python-version", ".python-versions"}
TOOL_VERSIONS = ".tool-versions"
OUTSIDE_TREE = {".git", ".venv", ".venvs", ".tools"}
VERSION_FILE_KEY = "python-version-file"
SETUP_PYTHON = "actions/setup-python"
REQUEST = re.compile(r"(?P<version>3\.\d+)(?:\.\d+)?")
BUILDER_CONFIG = "config/python_builder.txt"
BUILDER_VARIABLE = "HAI_PYTHON_BUILDER"
ENVIRONMENT_FOLDERS = (".venv", ".venvs", ".tools")
KEY_LENGTH = 16
FAMILY = re.compile(rf"(?P<prefix>.+)-(?P<key>[0-9a-f]{{{KEY_LENGTH}}})(?:-r(?P<generation>\d+))?")
SWITCH = ".switch"  # the new link beside a destination, renamed over it, has one fixed name: <name>.switch-link
SWITCH_LINK = f"{SWITCH}-link"
SWITCH_JOURNAL = ".switch-journal"  # the journal beside a destination, written before a switch and removed when confirmed
REMOVING = ".removing"  # the name an earlier design gave a folder it was about to delete; a folder of that name is only listed
GENERATION_MARKER = ".generation-run"  # in a new generation folder: the run token that created it and the folder's own identity
TOOL_MANIFEST = "config/quality_tools.json"
LINT_INSTALLER = "scripts/quality/install_lint_tools.py"
HOP_LIMIT = 40  # links followed on the way to a builder before the chain is refused as a loop
OWN_DISTRIBUTIONS = {"pip"}  # installed by venv itself, never in a lock


class VersionError(ValueError):
    """The single source of the Python version cannot be read."""


class UnreadableFileError(ValueError):
    """A file cannot be read, or its own parser cannot read it, so its Python pins cannot be checked; ``line`` is where the reading stopped."""

    def __init__(self, reason: str, line: int = 1) -> None:
        super().__init__(reason)
        self.line = line


class FileReadError(UnreadableFileError):
    """A file cannot be read at all (before any parser): no permission, a link where a regular file must be, a broken link or text that is not UTF-8."""


class Pin(NamedTuple):
    location: str
    version: str | None  # None: the pin names no Python version in the form its key requires
    text: str  # what the finding shows: the quoted match of a line form, or the key or instruction of a parsed pin
    problem: str | None = None  # a finding of the file's form itself (a second request, a python-version-file input), shown instead of the version


def version(root: Path = ROOT) -> str:
    """The project's Python version (``3.13``) from ``requires-python`` in pyproject.toml, which must be exactly ``==X.Y.*``."""
    try:
        declared = table_value(tomllib.loads((root / SOURCE).read_text(encoding="utf-8")), "project", "requires-python")
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        raise VersionError(f"{SOURCE}:1: cannot read [project] requires-python ({type(error).__name__})") from None
    match = SOURCE_FORM.fullmatch(declared) if isinstance(declared, str) else None
    if not match:
        found = "it is missing" if declared is None else "its value has another form"
        raise VersionError(f'{SOURCE}:1: [project] requires-python must be exactly "==X.Y.*" (one Python minor release); {found}')
    return match.group("version")


def table_value(document: Any, *keys: str) -> Any:
    """The value at ``keys`` in nested TOML tables; None when a key is missing or a value on the way is not a table."""
    for key in keys:
        if not isinstance(document, dict):
            return None
        document = document.get(key)
    return document


def interpreter_banner(python: str | Path) -> str | None:
    """What ``<python> --version`` prints when it is the full form ``Python X.Y.Z`` (an optional suffix such as a release candidate's); None when it does
    not run, fails or prints another form. A probe whose process cleanup is not confirmed raises ``LaunchesNotStopped`` for the caller to name."""
    try:
        result = run_command(str(python), ["--version"], timeout=INTERPRETER_SECONDS)
    except (OSError, TimeoutExpired):
        return None
    banner = result.stdout.strip()
    return banner if result.returncode == 0 and INTERPRETER_FORM.fullmatch(banner) else None


def interpreter_version(python: str | Path) -> str | None:
    """The ``X.Y`` that ``<python> --version`` reports; None when it does not run, fails or reports no version."""
    match = INTERPRETER_FORM.fullmatch(interpreter_banner(python) or "")
    return match.group("version") if match else None


def environment_version(environment: Path) -> str | None:
    """The ``X.Y`` that ``<environment>/bin/python --version`` reports, as ``interpreter_version``."""
    return interpreter_version(environment / "bin/python")


def link_chain(path: str | Path) -> list[Path]:
    """Every place the system visits resolving ``path``, in the system's own order: each name is looked up where the links before it lead, and a ``..``
    goes to the parent of the place reached, not of the link's own name (``alias/..`` with ``alias`` a link to ``store/lib`` is ``store``). The places
    are each folder and link on the way, a link's target as it is followed, and the real path at the end. A path that reaches more than ``HOP_LIMIT``
    links is refused as a loop."""
    named = os.fspath(path)
    pending = (named if os.path.isabs(named) else os.path.join(os.getcwd(), named)).split("/")[::-1]
    resolved: list[str] = []
    steps: list[Path] = []
    hops = 0
    while pending:
        part = pending.pop()
        if part in {"", "."}:
            continue
        if part == "..":
            if resolved:
                resolved.pop()
            steps.append(Path("/", *resolved))
            continue
        resolved.append(part)
        here = Path("/", *resolved)
        steps.append(here)
        if here.is_symlink():
            hops += 1
            if hops > HOP_LIMIT:
                raise SystemExit(f"a path reaches more than {HOP_LIMIT} links in a row (a loop); nothing was changed")
            resolved.pop()
            target = os.readlink(here)
            if target.startswith("/"):
                resolved.clear()
            pending.extend(target.split("/")[::-1])
    return steps


def owner_cache_inodes(root: Path) -> set[tuple[int, int]]:
    """File identities (device, inode) in the owner checkout's pre-commit cache when ``root`` is a linked worktree."""
    candidates: list[Path] = []
    if linked_worktree(root):
        try:
            first = (root / ".git").read_text(encoding="utf-8").splitlines()[0]
            raw_git = first.split("gitdir:", 1)[1].strip()
            git_dir = Path(os.path.realpath(raw_git if os.path.isabs(raw_git) else root / raw_git))
        except (OSError, UnicodeDecodeError, IndexError):
            git_dir = None
        if git_dir is not None and git_dir.parent.name == "worktrees" and git_dir.parent.parent.name == ".git":
            owner_root = git_dir.parent.parent.parent
            candidates.extend([owner_root / ".tools/pre_commit_cache", owner_root / ".pre_commit_cache"])
    if (root / ".tools").is_symlink():
        candidates.append(Path(os.path.realpath(root / ".tools")) / "pre_commit_cache")
    found: set[tuple[int, int]] = set()
    for folder in candidates:
        if not folder.is_dir():
            continue
        for top, _, names in os.walk(folder, followlinks=False):
            for entry in names:
                try:
                    info = os.lstat(Path(top, entry))
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    found.add((info.st_dev, info.st_ino))
    return found


def contained(path: str | Path, root: Path) -> bool:
    """Whether ``path`` resolves, with every link followed (a name that does not exist yet up to its last existing part), to a place inside the checkout at
    ``root``, itself resolved, and, when it is a folder, whether every link inside it resolves inside the checkout and every regular file is unshared
    (``st_nlink == 1`` and not matching any file in the owner checkout's cache); a place that cannot be listed or inspected refuses."""
    real_root = Path(os.path.realpath(root))
    real = Path(os.path.realpath(path))
    if not real.is_relative_to(real_root):
        return False
    owner_inodes = owner_cache_inodes(root)
    if os.path.lexists(real):
        try:
            root_info = os.lstat(real)
        except OSError:
            return False
        if stat.S_ISREG(root_info.st_mode):
            return root_info.st_nlink == 1 and (root_info.st_dev, root_info.st_ino) not in owner_inodes
        if not stat.S_ISDIR(root_info.st_mode):
            return False
    unreadable: list[OSError] = []
    for top, folders, names in os.walk(real, onerror=unreadable.append) if real.is_dir() else ():
        for entry in folders + names:
            candidate = Path(top, entry)
            try:
                info = os.lstat(candidate)
            except OSError:
                return False
            if stat.S_ISLNK(info.st_mode):
                if not Path(os.path.realpath(candidate)).is_relative_to(real_root):
                    return False
                try:
                    target_info = os.stat(candidate)
                except OSError:
                    target_info = None
                if (
                    target_info is not None
                    and stat.S_ISREG(target_info.st_mode)
                    and (target_info.st_nlink > 1 or (target_info.st_dev, target_info.st_ino) in owner_inodes)
                ):
                    return False
            elif stat.S_ISREG(info.st_mode):
                if info.st_nlink > 1 or (info.st_dev, info.st_ino) in owner_inodes:
                    return False
            elif not stat.S_ISDIR(info.st_mode):
                return False
    return not unreadable


def identities(places: Iterable[str | Path]) -> set[tuple[int, int]]:
    """The device and inode of each place that exists (links followed): the filesystem's own answer to whether two names are one folder, whatever their
    spelling (case, links, dot-dot)."""
    found = set()
    for place in places:
        try:
            status = os.stat(place)
        except OSError:
            continue
        found.add((status.st_dev, status.st_ino))
    return found


def reaches(path: str | Path, folders: Iterable[Path]) -> bool:
    """Whether any step of the chain from ``path`` to its real path lies in one of ``folders``, as named, with every link resolved or as the filesystem
    identifies it (another spelling or case of the same folder). A builder is checked at every hop, because the switch replaces the folder an alias
    passes through and leaves the alias dangling."""
    places = [place for folder in folders for place in {Path(os.path.abspath(folder)), Path(os.path.realpath(folder))}]
    folder_ids = identities(places)
    steps = [*link_chain(path), Path(os.path.realpath(path))]
    return any(step.is_relative_to(place) for step in steps for place in places) or any(
        identities([place]) & folder_ids for step in steps for place in (step, *step.parents)
    )


def create_generation(folder: Path, token: str) -> os.stat_result:
    """Make the new generation folder ``folder`` and record in it that the run of ``token`` created it; nothing else writes that record, so no other folder
    is ever claimed. One exclusive ``mkdir`` refuses any path that exists (a folder, a link or a file) with ``FileExistsError``. A record that cannot be
    written takes the new folder away again."""
    if not token:
        raise SystemExit("a run token is required to create a generation folder")
    os.mkdir(folder)
    try:
        info = os.lstat(folder)
        with (folder / GENERATION_MARKER).open("x", encoding="utf-8") as marker:
            marker.write(json.dumps({"identity": [info.st_dev, info.st_ino], "token": token}, sort_keys=True) + "\n")
    except BaseException:
        with contextlib.suppress(OSError):
            (folder / GENERATION_MARKER).unlink(missing_ok=True)
            folder.rmdir()
        raise
    return info


def fresh_folder(destination: Path, key: str, token: str) -> tuple[Path, os.stat_result]:
    """Make a new generation folder ``<destination>-<key>`` (``-r2``, ``-r3`` when that name is taken by anything at all, a link included) beside
    the destination for the run of ``token`` (``create_generation``) and give it with its identity, so a name that is occupied is never used, replaced or
    emptied; the store must be a real folder, never a link to another place."""
    store = destination.parent
    if store.is_symlink() or (os.path.lexists(store) and not store.is_dir()):
        raise SystemExit(f"{store} is not a real folder, so no environment is built in it; nothing was changed")
    store.mkdir(parents=True, exist_ok=True)
    for number in range(1, 10_000):
        folder = destination.with_name(f"{destination.name}-{key}" + ("" if number == 1 else f"-r{number}"))
        try:
            return folder, create_generation(folder, token)
        except FileExistsError:
            continue
    raise SystemExit(f"every generation name of {destination.name}-{key} is taken; nothing was changed")


def checkout_of(path: Path) -> Path:
    """The checkout that holds a public link or a generation folder: beside it, or above its ``.venvs`` or ``.tools``."""
    return path.parent.parent if path.parent.name in {".venvs", ".tools"} else path.parent


def place_of(link: Path) -> Path:
    """Where a link itself lies: its folder with every link followed, then its own name (never what it names)."""
    return Path(os.path.realpath(link.parent)) / link.name


def own_place(link: Path, root: Path) -> bool:
    """Whether the link itself lies inside the checkout at ``root``, every link on the way to its folder followed."""
    return place_of(link).parent.is_relative_to(Path(os.path.realpath(root)))


def named_by_links(folder: Path, root: Path, links: Sequence[Path] = ()) -> bool:
    """Whether a link in the checkout root, in ``.venvs`` or in ``.tools``, or one of ``links`` names ``folder`` or anything in it; True also when one
    of those places cannot be read, so nothing is called unnamed without proof."""
    found, unlisted = reference_links(root)
    reached, broken = reached_identities([*found, *(item for item in links if item.is_symlink())])
    return bool(unlisted or broken) or identity_of(folder) in reached


def created_by(folder: Path, token: str) -> bool:
    """Whether the marker in ``folder`` names the run of ``token`` and this very folder (a copied marker names another one)."""
    data = read_record(folder / GENERATION_MARKER)
    return bool(token) and data is not None and data.get("token") == token and data.get("identity") == list(identity_of(folder) or ())


def keep_folder(folder: Path, reason: str) -> None:
    sys.stderr.write(f"kept {os.path.abspath(folder)}: {reason}\n")


def discard_generation(folder: Path, root: Path, token: str, links: Sequence[Path] = ()) -> None:
    """Remove a generation folder only when the run of ``token`` created it and no public link or alias names it (``named_by_links``); a kept folder is
    reported."""
    if folder.is_symlink() or not folder.is_dir():
        return
    if not created_by(folder, token):
        keep_folder(folder, "this run did not create it")
    elif named_by_links(folder, root, links):
        keep_folder(folder, "a public link or alias names it, or one of them could not be read")
    else:
        shutil.rmtree(folder, ignore_errors=True)


def discard_own(folder: Path, made: os.stat_result, token: str, links: Sequence[Path] = ()) -> None:
    """Remove the folder that this run made and still holds, only when it is still that same folder (same identity, not a link), as
    ``discard_generation``."""
    try:
        now = os.lstat(folder)
    except OSError:
        return
    if stat.S_ISDIR(now.st_mode) and os.path.samestat(now, made):
        discard_generation(folder, checkout_of(folder), token, links)


def environment_folders(destination: Path, root: Path) -> tuple[Path, ...]:
    """Every folder that holds an environment: the destination, the folder its environments are built in, and the checkout's ``.venv``, ``.venvs`` and
    ``.tools``. The builder and the interpreter an environment runs on must lie outside all of them."""
    return (destination, destination.parent, *(root / name for name in ENVIRONMENT_FOLDERS))


def configured_builder(root: Path) -> tuple[str, str]:
    """The setting that names the one interpreter that builds environments, and its value: ``HAI_PYTHON_BUILDER`` when set (CI sets the setup-python
    interpreter), else the first line of ``config/python_builder.txt``; an empty value when neither names one. Only the setting is ever shown."""
    named = os.environ.get(BUILDER_VARIABLE, "")
    if named:
        return BUILDER_VARIABLE, named
    try:
        lines = (root / BUILDER_CONFIG).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return BUILDER_CONFIG, ""
    return BUILDER_CONFIG, lines[0].strip() if lines else ""


def checked_builder(destination: Path, expected: str, root: Path) -> tuple[Path, str]:
    """The configured builder and what it reports, after checking that it is an absolute path to a program, that no step of the chain of links from it to
    its real path lies in an environment folder and that it reports the project Python. Any problem stops with the setting named (never its value) and
    nothing changed."""
    source, named = configured_builder(root)
    fix = f"set the absolute path of a Python {expected} interpreter in {BUILDER_CONFIG} or {BUILDER_VARIABLE} and run again; nothing was changed"
    if not named:
        raise SystemExit(f"the Python builder is not configured ({BUILDER_CONFIG} and {BUILDER_VARIABLE} name none); {fix}")
    builder = Path(named)
    if not builder.is_absolute():
        raise SystemExit(f"the Python builder ({source}) is not an absolute path; {fix}")
    if not (builder.is_file() and os.access(builder, os.X_OK)):
        raise SystemExit(f"the Python builder ({source}) is missing or cannot run; {fix}")
    for folder in environment_folders(destination, root):
        if reaches(builder, [folder]):
            raise SystemExit(f"the Python builder ({source}) reaches the environment folder {folder} (itself or through a link), which builds replace; {fix}")
    banner = interpreter_banner(builder)
    match = INTERPRETER_FORM.fullmatch(banner or "")
    reported = match.group("version") if match else None
    if banner is None or reported != expected:
        runs = f"reports Python {reported}" if reported else "reports no readable Python version"
        raise SystemExit(f"the Python builder ({source}) {runs}, not the project Python {expected} ({SOURCE} requires-python); {fix}")
    return builder, banner


def environment_key(builder: Path, banner: str, inputs: Sequence[Path]) -> str:
    """The hash that names an environment folder: of the builder's path, the banner it prints and each input file's name and bytes, in order."""
    digest = hashlib.sha256()
    for name, data in [("builder", os.fsencode(builder)), ("version", banner.encode()), *((path.name, path.read_bytes()) for path in inputs)]:
        digest.update(f"{name} {len(data)}\n".encode())
        digest.update(data)
    return digest.hexdigest()[:KEY_LENGTH]


def base_interpreter(environment: Path) -> Path | None:
    """The folder of the interpreter a virtual environment runs on (``home`` in its ``pyvenv.cfg``); None when there is none or it cannot be read."""
    try:
        lines = (environment / "pyvenv.cfg").read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    homes = [value.strip() for key, _, value in (line.partition("=") for line in lines) if key.strip() == "home"]
    return Path(homes[0]) if len(homes) == 1 and homes[0] else None


def made(folder: Path, destination: Path, expected: str, root: Path) -> None:
    """Check the environment built at ``folder``: its own python reports the project Python and the interpreter it runs on (the ``home`` of its
    ``pyvenv.cfg``) lies outside every environment folder."""
    reported = environment_version(folder)
    if reported != expected:
        runs = f"runs Python {reported}" if reported else "reports no readable Python version"
        raise SystemExit(f"the new environment {folder} {runs}, not the project Python {expected} ({SOURCE} requires-python); it was removed")
    home = base_interpreter(folder)
    if home is None or reaches(home, environment_folders(destination, root)):
        raise SystemExit(f"the new environment {folder} runs on an interpreter that is not outside the environment folders (or names none); it was removed")


def environment_family(name: str) -> tuple[str, str, int] | None:
    """The prefix, key and generation of an environment folder name ``<prefix>-<key>`` or ``<prefix>-<key>-r<generation>``; None for any other name."""
    match = FAMILY.fullmatch(name)
    return (match["prefix"], match["key"], int(match["generation"] or 1)) if match else None


def linked(link: Path, prefix: str | None = None) -> Path | None:
    """The environment folder ``link`` names: ``link`` is a link whose text is exactly ``<prefix>-<key>[-r<n>]`` (a folder beside it) or
    ``.venvs/<prefix>-<key>[-r<n>]`` (a real ``.venvs`` folder beside it), the name of ``link`` being the prefix when ``prefix`` is given; None otherwise.
    The text is read as written and never normalized: a ``..`` or ``.`` part, an absolute path or a further part is no generation of this design, because
    the system would walk it through whatever links its parts name. A missing folder is still named."""
    if not link.is_symlink():
        return None
    parts = os.readlink(link).split("/")
    if len(parts) == 2 and parts[0] == ".venvs":
        store = link.parent / ".venvs"
        if store.is_symlink() or not store.is_dir():
            return None
        folder = store
    elif len(parts) == 1:
        folder = link.parent
    else:
        return None
    family = environment_family(parts[-1])
    if family is None or (prefix is not None and family[0] != prefix):
        return None
    return folder / parts[-1]


def linked_worktree(root: Path) -> bool:
    """Whether ``root`` is a linked worktree: its ``.git`` is a file that names a folder inside a ``worktrees`` folder of the owner checkout."""
    git = root / ".git"
    try:
        if git.is_symlink() or not git.is_file():
            return False
        first = git.read_text(encoding="utf-8").splitlines()[:1]
    except (OSError, UnicodeDecodeError):
        return False
    return bool(first) and first[0].startswith("gitdir:") and "/worktrees/" in first[0]


MARKER_VARIABLES: dict[str, Callable[[], str]] = {
    "sys_platform": lambda: sys.platform,
    "platform_machine": platform.machine,
    "implementation_name": lambda: sys.implementation.name,
    "platform_python_implementation": platform.python_implementation,
    "os_name": lambda: os.name,
    "platform_system": platform.system,
}
MARKER_TOKENS = re.compile(r"\(|\)|==|!=|'[^']*'|\"[^\"]*\"|[A-Za-z_][A-Za-z_0-9.]*|\S")
REQUIREMENT_LINE = re.compile(r"(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)==(?P<version>[^\s;\\]+)(?:\s*;\s*(?P<marker>.*?))?\s*\\?")


def marker_holds(marker: str) -> bool:
    """Whether a requirement marker holds on this machine. It reads the closed form a lock export uses: ``==`` and ``!=`` between one of
    ``MARKER_VARIABLES`` and a quoted text, joined by ``and`` and ``or`` with brackets. Any other form stops with a refusal; nothing is evaluated."""
    tokens = MARKER_TOKENS.findall(marker)
    position = 0

    def refuse() -> bool:
        raise SystemExit(
            "a requirement marker of the lock has a form that the check does not read (the closed form is == and != between a known marker variable and a "
            "quoted text, joined by and, or and brackets); nothing was changed"
        )

    def peek() -> str | None:
        return tokens[position] if position < len(tokens) else None

    def take() -> str | None:
        nonlocal position
        word = peek()
        position += 1
        return word

    def expression() -> bool:
        value = term()
        while peek() == "or":
            take()
            value = term() or value
        return value

    def term() -> bool:
        value = factor()
        while peek() == "and":
            take()
            value = factor() and value
        return value

    def factor() -> bool:
        word = take()
        if word == "(":
            value = expression()
            return value if take() == ")" else refuse()
        if word is None or word not in MARKER_VARIABLES:
            return refuse()
        operator, literal = take(), take()
        if operator not in ("==", "!=") or literal is None or len(literal) < 2 or literal[0] not in "'\"" or literal[-1] != literal[0]:
            return refuse()
        equal = MARKER_VARIABLES[word]() == literal[1:-1]
        return equal if operator == "==" else not equal

    value = expression()
    return value if position == len(tokens) else refuse()


def canonical(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def locked_distributions(files: Sequence[Path]) -> dict[str, set[str]]:
    """What hashed requirements files lock on this machine: each name whose line has no marker or a marker that holds here, with its pinned versions."""
    applies: dict[str, set[str]] = {}
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            match = REQUIREMENT_LINE.fullmatch(line)
            if match and (match["marker"] is None or marker_holds(match["marker"])):
                applies.setdefault(canonical(match["name"]), set()).add(match["version"])
    return applies


PROBE = 'import importlib.metadata as m; print(*(f"{d.metadata[\'Name\']}\\t{d.version}" for d in m.distributions()), sep="\\n")'


def installed_distributions(folder: Path) -> list[tuple[str, str]] | None:
    """The name and version of each distribution that the environment's own interpreter sees (``importlib.metadata`` run by ``<folder>/bin/python`` in
    isolated mode, without writing bytecode). Metadata that is in the folder but outside the interpreter's own ``site-packages`` is not installed. None
    when the interpreter cannot answer."""
    try:
        result = run_command(str(folder / "bin/python"), ["-I", "-B", "-c", PROBE], timeout=INTERPRETER_SECONDS)
    except (OSError, TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    found = []
    for line in result.stdout.splitlines():
        name, _, installed = line.partition("\t")
        if name and installed and name != "None":
            found.append((canonical(name), installed))
    return found


def distribution_problems(folder: Path, files: Sequence[Path]) -> list[str]:
    """Each way the distributions installed in ``folder`` differ from the hashed requirements ``files``, in both directions: a locked package that is
    missing, installed twice or at another version, and a package that no line applies to here, one whose only lines have a marker that does not hold
    on this machine included (the installer's own ``pip`` aside). Empty when they are equal."""
    applies = locked_distributions(files)
    visible = installed_distributions(folder)
    if visible is None:
        return ["the interpreter of the environment cannot list its installed distributions"]
    seen: dict[str, list[str]] = {}
    for name, installed in visible:
        seen.setdefault(name, []).append(installed)
    found = []
    for name, versions in sorted(applies.items()):
        have = seen.get(name, [])
        if not have:
            found.append(f"{name} {'/'.join(sorted(versions))} is locked but not installed")
        elif len(have) > 1 or have[0] not in versions:
            found.append(f"{name} is installed as {'/'.join(sorted(have))}, but the lock pins {'/'.join(sorted(versions))}")
    found += [
        f"{name} {'/'.join(have)} is installed but no lock line applies to it here"
        for name, have in sorted(seen.items())
        if name not in applies.keys() | OWN_DISTRIBUTIONS
    ]
    return found


def current_environment(folder: Path, destination: Path, expected: str, root: Path, inputs: Sequence[Path], verify: Callable[[Path], bool] | None) -> bool:
    """Whether the environment at ``folder`` still passes every check of a new build: it runs the project Python on an interpreter outside every
    environment folder, its installed distributions equal the locked ``inputs`` and ``verify`` (the tool's own check) accepts it."""
    try:
        made(folder, destination, expected, root)
    except SystemExit:
        return False
    if inputs and distribution_problems(folder, inputs):
        return False
    return verify is None or verify(folder)


def switch_temporary(link: Path) -> Path:
    """The one name of the new link that a switch of ``link`` makes beside it."""
    return link.with_name(f"{link.name}{SWITCH_LINK}")


def clear_temporary_link(link: Path, root: Path | None = None) -> None:
    """Remove the temporary link that an interrupted switch of ``link`` left (a kill between its creation and its rename): that exact name, only when it
    is a symbolic link and, given ``root``, only inside that checkout. A folder or file of that name is left as it is."""
    temporary = switch_temporary(link)
    if not temporary.is_symlink() or (root is not None and not own_place(temporary, root)):
        return
    temporary.unlink(missing_ok=True)
    sys.stderr.write(f"removed {os.path.abspath(temporary)}: a temporary link that an interrupted switch left\n")


def replace_link(link: Path, target: str) -> None:
    """Make ``link`` name ``target`` in one rename: a new link of one fixed name (``<link>.switch-link``) is made beside it and renamed over it, which is
    atomic on every platform and calls no other program. A failure removes the new link and leaves the old one."""
    temporary = switch_temporary(link)
    clear_temporary_link(link)
    try:
        os.symlink(target, temporary)
    except FileExistsError:
        raise SystemExit(f"{temporary} is not a link and is in the way of switching {link}; nothing was changed") from None
    try:
        os.replace(temporary, link)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def switch_link(link: Path, target: str) -> None:
    """Make ``link`` name ``target`` (a folder, named from the link's own folder) in one rename (``replace_link``). A real folder or file at ``link`` is
    named and kept."""
    if not (link.parent / target).is_dir():
        raise SystemExit(f"{link} cannot name {target}, which is not a folder; nothing was changed")
    if os.path.lexists(link) and not link.is_symlink():
        raise SystemExit(f"{link} is not a link, so it is not replaced; nothing was changed")
    replace_link(link, target)


def new_run_token() -> str:
    """Generate a random 16-byte hexadecimal run token."""
    return secrets.token_hex(16)


def active_run_token() -> tuple[str, bool]:
    """Return ``(token, defer_confirm)``: the token of the install run that started this installer, which confirms or rolls back its journals itself,
    else a new token that this installer confirms."""
    inherited = os.environ.get("HAI_INSTALL_RUN_TOKEN", "")
    return (inherited, True) if inherited else (new_run_token(), False)


def read_record(journal: Path, *, strict: bool = False) -> dict[str, Any] | None:
    """The content of a switch journal or generation marker, or None when there is none or it is not a readable regular file holding one JSON object. Such
    a journal carries no run token, so no run rolls it back or confirms it. With ``strict`` a read that fails raises its ``OSError``: what a confirmation
    or rollback cannot read is not proven to be another run's."""
    if journal.is_symlink() or not journal.is_file():
        return None
    try:
        data = json.loads(journal.read_text(encoding="utf-8"))
    except OSError:
        if strict:
            raise
        return None
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def write_switch_journal(link: Path, old_target: str | None, new_target: str, token: str, switched: list[Switched] | None = None) -> Path:
    """Write a synced switch journal beside ``link`` using exclusive creation before renaming ``link``. It records the old link text and whether it led to a
    folder, and the new generation folder's path and identity. Once the journal is this run's, the same switch is added to ``switched``, which confirms or
    undoes it without reading the journal's content as its source."""
    if not isinstance(token, str) or not token:
        raise SystemExit("a run token is required to write a switch journal")
    journal = journal_of(link)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    try:
        descriptor = os.open(journal, flags, 0o600)
    except FileExistsError:
        raise SystemExit(f"{journal} already exists (an unconfirmed switch was interrupted); resolve it before switching {link}") from None
    try:
        generation = link.parent / new_target
        identity = identity_of(generation)
        entry = Switched(link, old_target, new_target, link.is_dir(), None if identity is None else list(identity))
        if switched is not None:
            switched.append(entry)
        record: dict[str, Any] = {"link": str(link), "old": old_target, "new": new_target, "token": token, "resolved": entry.resolved}
        record |= {"generation": str(generation), "identity": entry.identity}
        payload = json.dumps(record, sort_keys=True) + "\n"
        os.write(descriptor, payload.encode("utf-8"))
        os.fsync(descriptor)
    except BaseException:
        os.close(descriptor)
        journal.unlink(missing_ok=True)
        raise
    os.close(descriptor)
    try:
        dir_fd = os.open(link.parent, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return journal
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)
    return journal


def journaled_switch(link: Path, target: str, token: str, switched: list[Switched] | None = None) -> Path:
    """Record ``link``'s old target, new target and run token in a synced journal beside ``link``, then rename ``link`` to ``target``; ``switched`` gets
    the switch (``write_switch_journal``)."""
    if not (link.parent / target).is_dir():
        raise SystemExit(f"{link} cannot name {target}, which is not a folder; nothing was changed")
    if os.path.lexists(link) and not link.is_symlink():
        raise SystemExit(f"{link} is not a link, so it is not replaced; nothing was changed")
    old_target = os.readlink(link) if link.is_symlink() else None
    journal = write_switch_journal(link, old_target, target, token, switched)
    replace_link(link, target)
    return journal


def journal_of(link: Path) -> Path:
    """The switch journal beside ``link``."""
    return link.with_name(f"{link.name}{SWITCH_JOURNAL}")


def link_text(link: Path) -> str | None:
    """What ``link`` holds; None when it is not a link."""
    return os.readlink(link) if link.is_symlink() else None


def resolve_under(link: Path, changes: Mapping[Path, str]) -> Path:
    """Where ``link`` would lead if every link of ``changes`` (by ``place_of``) held its new text and every other link stayed as it is."""
    stats: dict[tuple[int, int], str] = {}
    for place, text in changes.items():
        try:
            info = os.lstat(place)
        except OSError:
            continue
        if stat.S_ISLNK(info.st_mode):
            stats[(info.st_dev, info.st_ino)] = text
    place = place_of(link)
    return resolve_saved_target(place, changes[place] if place in changes else os.readlink(link), changes, stats)


class Switched(NamedTuple):
    link: Path
    old: str | None
    new: str
    resolved: bool  # whether the old link led to a folder before the switch
    identity: Any  # the new generation folder's [device, inode] as journaled


def journal_entry(link: Path, token: str) -> Switched | None:
    """The switch that the journal beside ``link`` records for ``token``; None when there is none for this run. A journal that cannot be read raises
    ``OSError``."""
    journal = journal_of(link)
    data = read_record(journal, strict=True)
    if data is None or data.get("token") != token:
        return None
    old_target, new_target = data.get("old"), data.get("new")
    if not isinstance(new_target, str) or (old_target is not None and not isinstance(old_target, str)):
        raise SystemExit(f"{journal} is malformed; {link} was left as it is")
    return Switched(link, old_target, new_target, data.get("resolved") is not False, data.get("identity"))


def put_back(entries: Sequence[Switched], links: Sequence[Path], root: Path, token: str) -> list[str]:
    """Undo ``entries``. Every switched link gets its recorded text back first, a dangling one included, and one that led to a folder is judged against the
    topology with all of them back, because one old target can run through another link. Only then is each switch reconciled: the new generation folder is
    removed when its link no longer names it, it is the folder the journal names and ``discard_generation`` allows it, and the journal is removed. Gives
    what could not be done."""
    errors: list[str] = []
    mine = list(entries)
    back = [entry for entry in mine if link_text(entry.link) == entry.new and entry.old != entry.new]
    while True:
        changes = {place_of(entry.link): entry.old for entry in back if entry.old is not None}
        stuck = [entry for entry in back if entry.old is not None and entry.resolved and not resolve_under(entry.link, changes).is_dir()]
        if not stuck:
            break
        errors += [f"{entry.link} cannot be put back to {entry.old}, which is no longer a folder" for entry in stuck]
        back = [entry for entry in back if entry not in stuck]
        mine = [entry for entry in mine if entry not in stuck]
    for entry in back:
        try:
            if entry.old is None:
                entry.link.unlink()
            else:
                replace_link(entry.link, entry.old)
        except (OSError, SystemExit) as error:
            errors.append(str(error))
            mine.remove(entry)
    for entry in mine:
        folder = entry.link.parent / entry.new
        try:
            if link_text(entry.link) != entry.new:
                if entry.identity == list(identity_of(folder) or ()):
                    discard_generation(folder, root, token, links)
                elif folder.is_dir():
                    keep_folder(folder, "it is not the folder that the switch journal names")
        except (OSError, SystemExit) as error:
            errors.append(str(error))
        try:
            journal_of(entry.link).unlink(missing_ok=True)
        except OSError as error:
            errors.append(f"{journal_of(entry.link)} could not be removed ({type(error).__name__}); resolve it before the next run")
    return errors


def undo_switches(entries: Sequence[Switched], links: Sequence[Path], root: Path, token: str) -> list[str]:
    """Undo ``entries`` (``put_back``) after clearing each temporary link; a link that is no longer a link is left as it is. Gives what could not be
    done."""
    errors: list[str] = []
    mine: list[Switched] = []
    for entry in entries:
        try:
            clear_temporary_link(entry.link, root)
            if os.path.lexists(entry.link) and not entry.link.is_symlink():
                raise SystemExit(f"{entry.link} is not a link, so it cannot be rolled back")
        except (OSError, SystemExit) as error:
            errors.append(str(error))
            continue
        mine.append(entry)
    return errors + put_back(mine, links, root, token)


def ensure_own_switches(root: Path, action: str, links: Sequence[Path], entries: Sequence[Switched], token: str) -> None:
    """``ensure_own`` for ``--confirm`` and ``--rollback``: each link's own place and, for each of ``entries``, the new generation folder that undoing the
    switch could remove."""
    places = [(link, place_of(link)) for link in links]
    places += [(entry.link, Path(os.path.realpath(entry.link.parent / entry.new))) for entry in entries]
    ensure_own(root, action, places, ["--token", token])


def roll_back(links: Sequence[Path], root: Path, token: str, *, all_or_none: bool = False) -> None:
    """Undo the switches whose journal beside one of ``links`` records ``token`` (``undo_switches``). Each journal is read once, and that read is what
    ownership is checked with and what is undone. A journal that cannot be read is named and its link is left as it is; with ``all_or_none`` nothing at
    all is changed then."""
    if not isinstance(token, str) or not token:
        raise SystemExit("a run token is required to roll back a switch journal")
    errors: list[str] = []
    mine: list[Switched] = []
    unswitched: list[Path] = []
    unread = False
    for link in links:
        try:
            entry = journal_entry(link, token)
        except OSError as error:
            errors.append(f"{journal_of(link)} cannot be read ({type(error).__name__}), so {link} was left as it is")
            unread = True
            continue
        except SystemExit as error:
            errors.append(str(error))
            continue
        if entry is None:
            unswitched.append(link)
        else:
            mine.append(entry)
    ensure_own_switches(root, "--rollback", links, mine, token)
    if unread and all_or_none:
        raise SystemExit("; ".join([*errors, "nothing was changed"]))
    for link in unswitched:
        try:
            clear_temporary_link(link, root)
        except OSError as error:
            errors.append(str(error))
    errors += undo_switches(mine, links, root, token)
    if errors:
        raise SystemExit("; ".join(errors))


def confirm_switches(entries: Sequence[Switched], links: Sequence[Path], root: Path, token: str) -> None:
    """Remove the journals of ``entries``, the switches held in memory, all or none. Each journal is read before it goes and must still record its switch.
    Any error, an interrupt included, undoes every one of ``entries`` (``undo_switches``), so no journal of the run is left to block the next one, apart
    from one that itself cannot be removed, which is named."""
    journal: Path | None = None
    try:
        for entry in entries:
            journal = journal_of(entry.link)
            if journal_entry(entry.link, token) != entry:
                raise SystemExit(f"{journal} no longer records the switch of {entry.link}")
            journal.unlink(missing_ok=True)
    except BaseException as error:
        errors = undo_switches(entries[::-1], links, root, token)
        if not isinstance(error, (OSError, SystemExit)):
            sys.stderr.writelines(f"{problem}\n" for problem in errors)
            raise
        cause = str(error) if isinstance(error, SystemExit) else f"a switch journal could not be read or removed ({type(error).__name__}: {journal})"
        raise SystemExit("; ".join([f"{cause}, so the switches of this run were undone", *errors])) from error


def confirm_links(links: Sequence[Path], root: Path, token: str) -> None:
    """Confirm the switches whose journal beside one of ``links`` records ``token`` (``confirm_switches``): the confirmation of a run whose switches were
    made by other processes. When a journal cannot be read, every switch that can be is rolled back and nothing is confirmed."""
    if not isinstance(token, str) or not token:
        raise SystemExit("a run token is required to confirm a switch journal")
    entries: list[Switched] = []
    for link in links:
        try:
            entry = journal_entry(link, token)
        except OSError as error:
            ensure_own_switches(root, "--confirm", links, entries, token)
            unread = f"{journal_of(link)} could not be read ({type(error).__name__}), so no switch is confirmed and this run's switches are rolled back"
            try:
                roll_back(links[::-1], root, token)
            except SystemExit as problem:
                raise SystemExit(f"{unread}; {problem}") from error
            raise SystemExit(unread) from error
        if entry is not None:
            entries.append(entry)
    ensure_own_switches(root, "--confirm", links, entries, token)
    confirm_switches(entries, links, root, token)


def rollback_links(links: Sequence[Path], root: Path, token: str, *, all_or_none: bool = False) -> None:
    """Roll back together the switch journals of ``links``, and of any other link directly in ``.tools``, whose token equals ``token``."""
    targets = list(links)
    if (root / ".tools").is_dir() and not (root / ".tools").is_symlink():
        seen = {os.path.abspath(item) for item in targets}
        for journal in sorted((root / ".tools").glob(f"*{SWITCH_JOURNAL}")):
            candidate = journal.with_name(journal.name[: -len(SWITCH_JOURNAL)])
            if os.path.abspath(candidate) not in seen:
                targets.append(candidate)
                seen.add(os.path.abspath(candidate))
    roll_back(targets, root, token, all_or_none=all_or_none)


def public_places(link: Path) -> list[Path]:
    """``link`` and every other link on the way to what it names, each once. A linked worktree's ``.venv`` and ``.tools`` name the owner checkout's,
    whose journals sit beside the owner's links."""
    places = {place_of(link): link}
    for step in link_chain(link):
        if step.is_symlink():
            places.setdefault(place_of(step), step)
    return list(places.values())


def resolve_command(link: Path, root: Path, choice: str) -> str:
    """The command that resolves the journal beside ``link``, run in the checkout that holds it."""
    if own_place(link, root):
        label, folder = link.relative_to(root).as_posix() if link.is_relative_to(root) else str(link), ""
    else:
        place = place_of(link)
        owner = checkout_of(place)
        label, folder = place.relative_to(owner).as_posix(), f"cd {shlex.quote(str(owner))} && "
    return f"{folder}python -m scripts.quality.python_version --resolve-journal {shlex.quote(label)} {choice}"


def label_in(path: Path, checkout: Path) -> str:
    return path.relative_to(checkout).as_posix() if path.is_relative_to(checkout) else str(path)


def ensure_own(root: Path, action: str, places: Sequence[tuple[Path, Path]], rest: Sequence[str]) -> None:
    """Refuse, with nothing changed, when a place that a mutating command would touch lies outside the checkout at ``root``. ``places`` pairs each command
    argument with a place it leads to (where a link itself lies, or a generation folder's real path). The refusal prints the command to run in the checkout
    that holds it."""
    real_root = Path(os.path.realpath(root))
    outside = [(argument, place) for argument, place in places if not place.parent.is_relative_to(real_root)]
    if not outside:
        return
    owner = checkout_of(outside[0][1])
    words = shlex.join([action, *dict.fromkeys(label_in(place_of(argument), owner) for argument, _ in outside), *rest])
    raise SystemExit(
        f"{outside[0][1]} belongs to another checkout, so nothing was changed; run it there: cd {shlex.quote(str(owner))} && "
        f"python -m scripts.quality.python_version {words}"
    )


def journal_targets(journal: Path) -> str:
    data = read_record(journal)
    old_label = "(unreadable)" if data is None else str(data.get("old") or "(none)")
    new_label = "(unreadable)" if data is None else str(data.get("new") or "(none)")
    return f"journal old target: {old_label}; journal new target: {new_label}"


def stale_journal_messages(links: Sequence[Path], root: Path) -> list[str]:
    """Describe any existing switch journal beside ``links``, and beside each link they lead through, without modifying links, folders or journals."""
    messages: list[str] = []
    seen: set[Path] = set()
    for link in (place for item in links for place in public_places(item)):
        journal = journal_of(link)
        if place_of(link) in seen or not os.path.lexists(journal):
            continue
        seen.add(place_of(link))
        link_label = link.relative_to(root).as_posix() if link.is_relative_to(root) else str(link)
        now_target = os.readlink(link) if link.is_symlink() else "(not a link)" if os.path.lexists(link) else "(missing)"
        messages.append(
            f"{link_label}: pending switch journal {journal} blocks start (nothing was changed); "
            f"{journal_targets(journal)}; "
            f"link now names: {now_target}; "
            f"resolve with: {resolve_command(link, root, 'keep-current|keep-old')}"
        )
    return messages


def ensure_no_stale_journals(links: Sequence[Path], root: Path) -> None:
    """Refuse to start when any pending switch journal exists beside ``links``. A temporary link that an interrupted switch of this checkout left is
    removed first."""
    for link in links:
        clear_temporary_link(link, root)
    messages = stale_journal_messages(links, root)
    if messages:
        raise SystemExit("\n".join(messages))


def complete_generation(folder: Path, destination: Path, root: Path) -> bool:
    """Whether ``folder`` is a complete generation directory running the project Python on an external interpreter."""
    if folder.is_symlink() or not folder.is_dir():
        return False
    expected = version(root)
    if environment_version(folder) != expected:
        return False
    home = base_interpreter(folder)
    forbidden = (folder, destination, *(root / name for name in ENVIRONMENT_FOLDERS))
    return home is not None and not reaches(home, forbidden)


def links_broken_by(root: Path, changes: Mapping[Path, str]) -> list[Path]:
    """Each public link or alias (every link in the checkout root, ``.venvs`` and ``.tools``) that resolves now and would not with ``changes``."""
    found, unlisted = reference_links(root)
    if unlisted:
        raise SystemExit(f"{', '.join(unlisted)} cannot be read, so the aliases cannot be checked; nothing was changed")
    return [item for item in found if item.exists() and not resolve_under(item, changes).exists()]


def resolve_journal(link: Path, choice: str, root: Path) -> str:
    """Explicitly resolve a switch journal with ``keep-current`` or ``keep-old`` without deleting any generation folder. Only a journal and link of this
    checkout are changed; ``keep-old`` also refuses when a public link or alias that resolves now would stop resolving."""
    if choice not in {"keep-current", "keep-old"}:
        raise SystemExit(f"unknown journal resolution {choice!r}; expected keep-current or keep-old")
    journal = journal_of(link)
    pending = [link] if os.path.lexists(journal) else [place for place in public_places(link) if os.path.lexists(journal_of(place))]
    for place in pending:
        if not own_place(place, root):
            raise SystemExit(
                f"{journal_of(place)} belongs to another checkout, so nothing was changed; resolve it there with: {resolve_command(place, root, choice)}"
            )
    if not os.path.lexists(journal):
        raise SystemExit(f"no switch journal exists beside {link}; nothing was changed")
    if journal.is_symlink() or not journal.is_file():
        raise SystemExit(f"{journal} is not a regular journal file; {link} was left as it is")
    clear_temporary_link(link, root)
    if choice == "keep-current":
        journal.unlink()
        return f"resolved {link}: kept current link and removed {journal}"
    data = read_record(journal)
    if data is None:
        raise SystemExit(f"{journal} cannot be read as a switch journal; {link} was left as it is (keep-current removes the journal)")
    old_target = data.get("old")
    if not isinstance(old_target, str) or not old_target:
        raise SystemExit(f"{journal} has no old generation target; {link} was left as it is")
    if os.path.lexists(link) and not link.is_symlink():
        raise SystemExit(f"{link} is not a link, so it is not replaced; nothing was changed")
    old_path = link.parent / old_target
    if not complete_generation(old_path, link, root):
        raise SystemExit(f"{link} cannot be put back to {old_target}, which is not a complete generation; nothing was changed")
    broken = links_broken_by(root, {place_of(link): old_target})
    if broken:
        named = ", ".join(f"{item.relative_to(root).as_posix()} -> {os.readlink(item)}" for item in broken)
        raise SystemExit(
            f"keep-old would point {link} at {old_target} and leave these unresolvable: {named}. Resolve or repoint them first (one with its own switch "
            "journal is resolved with --resolve-journal), or use keep-current; nothing was changed"
        )
    replace_link(link, old_target)
    journal.unlink()
    return f"resolved {link}: pointed link back to {old_target} and removed {journal}"


def tool_manifest(root: Path) -> dict[str, Any]:
    """The tools of ``config/quality_tools.json`` by name."""
    tools: dict[str, Any] = json.loads((root / TOOL_MANIFEST).read_text(encoding="utf-8"))["tools"]
    return tools


def tool_environments(tools: dict[str, Any]) -> list[str]:
    """The tools that have an environment of their own in ``.tools`` (``check_tools.lock_environments`` names the same): SQLFluff, DVC and each tool whose
    installer is the lint-tool script."""
    return ["sqlfluff", "dvc", *(name for name, entry in tools.items() if entry.get("installer") == LINT_INSTALLER)]


def identity_of(path: Path) -> tuple[int, int] | None:
    try:
        status = os.stat(path)
    except OSError:
        return None
    return status.st_dev, status.st_ino


def reference_links(root: Path) -> tuple[list[Path], list[str]]:
    """Every link directly in the checkout root (``.venv``, a linked ``.venvs`` or ``.tools`` and any alias) and every link inside ``.venvs`` and
    ``.tools`` at any depth (none followed), plus any paths that could not be listed or inspected."""
    found: list[Path] = []
    unlisted: list[str] = []
    try:
        with os.scandir(root) as entries:
            found = sorted(Path(entry.path) for entry in entries if entry.is_symlink())
    except OSError as error:
        unlisted.append(str(error.filename or root))

    def unlistable(error: OSError) -> None:
        unlisted.append(str(error.filename or "?"))

    for name in (".venvs", ".tools"):
        store = root / name
        try:
            if store.is_symlink() or not store.is_dir():
                continue
        except OSError as error:
            unlisted.append(str(error.filename or store))
            continue
        for top, folders, names in os.walk(store, onerror=unlistable):
            for entry in folders + names:
                candidate = Path(top, entry)
                try:
                    if candidate.is_symlink():
                        found.append(candidate)
                except OSError as error:
                    unlisted.append(str(error.filename or candidate))
    return found, unlisted


def reached_identities(links: Sequence[Path]) -> tuple[set[tuple[int, int]], list[str]]:
    """The identity of every folder that a link passes through or ends in, excluding a link's own ancestors so symlinks inside a generation folder do not
    count as references to that generation. Links that loop or hit ``OSError`` / ``PermissionError`` are named."""
    reached: set[tuple[int, int]] = set()
    broken: list[str] = []
    for link in links:
        try:
            steps = [*link_chain(link), Path(os.path.realpath(link))]
        except (SystemExit, OSError) as error:
            detail = getattr(error, "filename", None)
            broken.append(f"{link} -> {detail}" if detail and str(detail) != str(link) else str(link))
            continue
        link_reached = identities(place for step in steps for place in (step, *step.parents))
        reached |= link_reached - identities(link.parents)
    return reached, broken


def report(root: Path) -> list[str]:
    """Say what ``.venvs`` and ``.tools`` hold and which generation folders a link reaches; remove, rename and change nothing. One line for each entry
    of the two folders (and of ``.venv``'s leftovers): ``in use`` (a link reaches it, by filesystem identity), ``unreferenced`` (no link does, and every
    place a link could be in was read), ``cannot tell`` / ``uncertain`` (a place could not be listed or followed, so no folder is called unreferenced)
    or ``kept`` (any other entry). A linked worktree reports nothing: the folders are the owner's."""
    if linked_worktree(root):
        return ["a linked worktree reports nothing about the owner checkout's folders"]
    lines: list[str] = []
    expected = f"py{version(root).replace('.', '')}"
    try:
        tools = set(tool_environments(tool_manifest(root)))
    except (OSError, ValueError, KeyError, AttributeError):
        tools = set()
        lines.append(f"kept {TOOL_MANIFEST}: cannot be read, so no tool environment in .tools is judged")

    def pending(journal: Path) -> str:
        link = journal.with_name(journal.name.removesuffix(SWITCH_JOURNAL))
        return f"kept {journal}: pending switch journal of link {label_in(link, root)}; {journal_targets(journal)}"

    for path in sorted(root.glob(f".venv{SWITCH}-*")):
        left = f"kept {path}: a new link that an interrupted switch left; look at it yourself"
        lines.append(pending(path) if path.name.endswith(SWITCH_JOURNAL) else left)
    links, unlisted = reference_links(root)
    reached, broken = reached_identities(links)
    blind = unlisted + broken
    for name, prefixes in ((".venvs", {expected}), (".tools", tools)):
        parent = root / name
        if not os.path.lexists(parent):
            continue
        if parent.is_symlink() or not parent.is_dir():
            lines.append(f"kept {parent}: not a real folder of this checkout, so nothing in it is judged")
            continue
        try:
            entries = sorted(parent.iterdir())
        except OSError as error:
            lines.append(f"cannot tell {parent}: uncertain, it could not be listed ({type(error).__name__}: {parent})")
            continue
        for path in entries:
            family = environment_family(path.name)
            try:
                is_link = path.is_symlink()
                is_dir = path.is_dir()
            except OSError as error:
                lines.append(f"cannot tell {path}: uncertain ({type(error).__name__}: {path})")
                continue
            if path.name.endswith(SWITCH_JOURNAL):
                lines.append(pending(path))
            elif REMOVING in path.name or SWITCH in path.name:
                lines.append(f"kept {path}: left by an earlier run or an interrupted switch; look at it yourself")
            elif is_link:
                lines.append(f"kept {path}: a link to {os.readlink(path)}")
            elif family is None or family[0] not in prefixes or not is_dir:
                lines.append(f"kept {path}: not a generation folder of this design")
            elif blind:
                places = ", ".join(sorted(set(blind)))
                lines.append(f"cannot tell {path}: uncertain because a reference could not be read ({places}), so no verdict is given")
            else:
                ident = identity_of(path)
                if ident is None:
                    lines.append(f"cannot tell {path}: uncertain because its identity could not be read, so no verdict is given")
                elif ident in reached:
                    lines.append(f"in use {path}: a link leads to it")
                else:
                    lines.append(f"unreferenced {path}: no link in the checkout root, .venvs or .tools leads to it; kept as it is, nothing was changed")
    return lines


def snapshot_links(root: Path, record: Path) -> None:
    """Write down ``.venv`` and every link directly in ``.tools`` (its text, and whether it led to a folder), so ``restore_links`` can put them back."""
    found: dict[str, dict[str, Any]] = {}
    candidates = [root / ".venv"]
    if (root / ".tools").is_dir() and not (root / ".tools").is_symlink():
        candidates += sorted((root / ".tools").iterdir())
    for link in candidates:
        if link.is_symlink():
            found[link.relative_to(root).as_posix()] = {"text": os.readlink(link), "folder": link.is_dir()}
    record.write_text(json.dumps(found), encoding="utf-8")


def resolve_saved_target(place: Path, target: str, saved_targets: Mapping[Path, str], saved_stats: Mapping[tuple[int, int], str]) -> Path:
    """Resolve ``target`` from the folder of the link at ``place`` against a saved or proposed link topology, substituting its texts for public links."""
    start = place.parent
    resolved = [part for part in start.parts if part != "/"]
    pending = target.split("/")[::-1]
    if target.startswith("/"):
        resolved.clear()
    hops = 0
    while pending:
        part = pending.pop()
        if part in {"", "."}:
            continue
        if part == "..":
            if not Path("/", *resolved).is_dir():
                return Path("/", *resolved, "..")  # the system cannot leave a name that is no folder, so this leads nowhere
            if resolved:
                resolved.pop()
            continue
        resolved.append(part)
        here = Path("/", *resolved)
        replacement = saved_targets.get(here)
        if replacement is None:
            try:
                info = os.lstat(here)
            except OSError:
                info = None
            if info is not None and stat.S_ISLNK(info.st_mode):
                replacement = saved_stats.get((info.st_dev, info.st_ino)) or os.readlink(here)
        if replacement is not None:
            hops += 1
            if hops > HOP_LIMIT:
                raise SystemExit(f"{place} cannot be put back to {target}, which loops; nothing was changed")
            resolved.pop()
            if replacement.startswith("/"):
                resolved.clear()
            pending.extend(replacement.split("/")[::-1])
    return Path("/", *resolved)


def restore_links(root: Path, record: Path) -> None:
    """Put every link of the record back as it was, each by one rename, and take away only a link that the record does not hold (one that the failed run
    made). All checks come first, resolving saved aliases against the saved link topology rather than the failed run's links."""
    saved: dict[str, dict[str, Any]] = json.loads(record.read_text(encoding="utf-8"))
    candidates = [root / ".venv"]
    if (root / ".tools").is_dir() and not (root / ".tools").is_symlink():
        candidates += sorted((root / ".tools").iterdir())
    resolved_root = Path(os.path.realpath(root))
    saved_targets = {resolved_root / name: entry["text"] for name, entry in saved.items()}
    saved_stats: dict[tuple[int, int], str] = {}
    for name, entry in saved.items():
        try:
            info = os.lstat(resolved_root / name)
        except OSError:
            continue
        if stat.S_ISLNK(info.st_mode):
            saved_stats[(info.st_dev, info.st_ino)] = entry["text"]
    for name, entry in saved.items():
        link = root / name
        if os.path.lexists(link) and not link.is_symlink():
            raise SystemExit(f"{link} is not a link, so the old link is not put back; nothing was changed")
        if entry["folder"] and not resolve_saved_target(resolved_root / name, entry["text"], saved_targets, saved_stats).is_dir():
            raise SystemExit(f"{link} cannot be put back to {entry['text']}, which is no longer a folder; nothing was changed")
    for name, entry in saved.items():
        link = root / name
        if not (link.is_symlink() and os.readlink(link) == entry["text"]):
            replace_link(link, entry["text"])
    for link in candidates:
        if link.is_symlink() and link.relative_to(root).as_posix() not in saved:
            link.unlink()


def build_environment(
    destination: Path,
    seconds: float,
    inputs: Sequence[Path] = (),
    install: Callable[[Path], None] | None = None,
    verify: Callable[[Path], bool] | None = None,
    root: Path | None = None,
    *,
    token: str,
) -> tuple[Path, os.stat_result] | None:
    """Build and verify a new generation folder, marked as created by the run of ``token``, beside ``destination`` without switching ``destination``.
    Returns ``(folder, stat)`` when built, or None when the currently linked environment is already current."""
    root = ROOT if root is None else root
    expected = version(root)
    if os.path.lexists(destination) and not destination.is_symlink():
        raise SystemExit(
            f"{destination} is not a link: environments are built beside it and it links to one. Run the upgrade script (the configured builder with "
            "-m scripts.quality.upgrade_environments --apply), which moves each environment folder aside, and run the command again; nothing was changed"
        )
    if linked_worktree(root) and reaches(destination, [root / name for name in ENVIRONMENT_FOLDERS]):
        owned = linked(destination, destination.name)
        if owned is not None and os.path.lexists(owned) and current_environment(owned, destination, expected, root, inputs, verify):
            return None
        raise SystemExit(
            f"the environment {destination.name} is missing or not current in the owner checkout, and this linked worktree never builds, switches or removes "
            "an environment there; run the installer in the owner checkout and then here again; nothing was changed"
        )
    builder, banner = checked_builder(destination, expected, root)
    key = environment_key(builder, banner, inputs)
    old = linked(destination, destination.name)
    family = environment_family(old.name) if old is not None else None
    reusable = old is not None and family is not None and family[1] == key and os.path.lexists(old)
    if reusable and old is not None and current_environment(old, destination, expected, root, inputs, verify):
        return None
    folder, made_here = fresh_folder(destination, key, token)
    try:
        run_command(str(builder), ["-m", "venv", str(folder)], timeout=seconds, check=True)
        made(folder, destination, expected, root)
        if install is not None:
            install(folder)
        made(folder, destination, expected, root)
        wrong = distribution_problems(folder, inputs) if inputs else []
        if wrong:
            raise SystemExit(f"the new environment {folder} does not hold exactly the locked distributions ({wrong[0]}); it was removed")
        if verify is not None and not verify(folder):
            raise SystemExit(f"the new environment {folder} does not run its tools at their pinned versions; it was removed")
    except BaseException:
        discard_own(folder, made_here, token)
        raise
    return folder, made_here


def publish_environments(batches: Sequence[tuple[Path, Path, os.stat_result]], *, defer_confirm: bool = False, token: str | None = None) -> None:
    """Switch every built environment's public link through a switch journal owned by ``token``, then confirm them all. If any switch or confirmation
    fails or is interrupted, undo this run's switches together from what this run holds in memory (another run's journal is never touched) and remove
    every new folder that this run created and no public link or alias names."""
    run_token = new_run_token() if token is None else token
    destinations = [destination for destination, _, _ in batches]
    switched: list[Switched] = []
    try:
        for destination, folder, _ in batches:
            journaled_switch(destination, folder.name, run_token, switched)
    except BaseException as error:
        try:
            errors = undo_switches(switched[::-1], destinations, checkout_of(destinations[0]), run_token)
        finally:
            for _, folder, made_here in batches:
                discard_own(folder, made_here, run_token, destinations)
        if errors:
            raise SystemExit("; ".join(errors)) from error
        raise
    if switched and not defer_confirm:
        confirm_switches(switched, destinations, checkout_of(destinations[0]), run_token)


def create_environment(
    destination: Path,
    seconds: float,
    inputs: Sequence[Path] = (),
    install: Callable[[Path], None] | None = None,
    verify: Callable[[Path], bool] | None = None,
    root: Path | None = None,
) -> bool:
    """Build a virtual environment for host code at its final path and link ``destination`` to it; True when it built one, False when the linked one is
    current. Refuses at start when a stale journal exists beside ``destination``."""
    root = ROOT if root is None else root
    token, defer = active_run_token()
    ensure_no_stale_journals([destination], root)
    built = build_environment(destination, seconds, inputs, install, verify, root, token=token)
    if built is None:
        return False
    publish_environments([(destination, built[0], built[1])], defer_confirm=defer, token=token)
    return True


def is_version_file(path: str) -> bool:
    return PurePosixPath(path).name in VERSION_FILES | {TOOL_VERSIONS}


def version_files(root: Path) -> tuple[set[str], list[str]]:
    """Every ``.python-version``, ``.python-versions`` and ``.tool-versions`` in the tree (files, links or folders of that name), ignored or not, outside
    ``OUTSIDE_TREE`` and nested checkouts; and one finding per folder the walk cannot list, which may hold one."""
    found, unlisted = set(), []

    def unlistable(error: OSError) -> None:
        folder = Path(str(error.filename)).relative_to(root).as_posix() if error.filename else "."
        unlisted.append(f"{folder}:1: cannot be listed ({type(error).__name__}), so a Python version file in it cannot be checked")

    for top, folders, names in os.walk(root, onerror=unlistable):
        if top != str(root) and ".git" in folders + names:
            folders[:] = []
            continue
        folders[:] = [name for name in folders if name not in OUTSIDE_TREE]
        found |= {Path(top, name).relative_to(root).as_posix() for name in folders + names if is_version_file(name)}
    return found, unlisted


def files(root: Path) -> tuple[list[str], list[str]]:
    """Every path Git tracks or would add (not ignored), outside every folder named ``data``, and every version file in the tree, ignored or not; and the
    findings of the folders the walk cannot list."""
    listed = run_command("git", ["ls-files", "--cached", "--others", "--exclude-standard", "-z"], cwd=root, check=True).stdout
    named, unlisted = version_files(root)
    return sorted({path for path in listed.split("\0") if path and SKIPPED_FOLDER not in path.split("/")[:-1]} | named), unlisted


def read(root: Path, path: str) -> str | None:
    """The text of one listed path; None when it is gone from the tree (Git still tracks it), is a folder (a submodule, or a link to a folder) or is a
    binary file (it holds a NUL byte, whatever else it holds) of no parsed kind, which is never scanned for pins. Text of no parsed kind that is not
    UTF-8 (a preserved source in another encoding) is read with each bad byte replaced, so its line forms are still checked. Raises ``FileReadError``
    when a version file is not a regular file, when the path is no regular file or cannot be read, and when a file of a parsed kind (a version file
    among them) holds a NUL byte or is not UTF-8 (at the line of its first NUL or bad byte)."""
    full = root / path
    try:
        mode = os.lstat(full).st_mode
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        raise FileReadError(type(error).__name__) from None
    if is_version_file(path) and not stat.S_ISREG(mode):
        raise FileReadError(f"a Python version file must be a regular file; this is {'a link' if stat.S_ISLNK(mode) else 'not one'}")
    try:
        target = os.stat(full).st_mode  # through a link
        data = full.read_bytes() if stat.S_ISREG(target) else None
    except (OSError, ValueError) as error:
        raise FileReadError(type(error).__name__) from None
    if data is None:
        if stat.S_ISDIR(target):
            return None
        raise FileReadError("not a regular file")
    if b"\0" in data:
        if parser_of(path) is not None:
            raise FileReadError("it holds a NUL byte, so it is not text", data[: data.index(b"\0")].count(b"\n") + 1)
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as error:
        if parser_of(path) is not None:
            raise FileReadError("not UTF-8 text", data[: error.start].count(b"\n") + 1) from None
    return data.decode("utf-8", errors="replace")


def line_pins(path: str, text: str) -> list[Pin]:
    """Every match of a closed line form in one file's text, in line order."""
    found = []
    for number, line in enumerate(text.splitlines(), 1):
        for form in PIN_FORMS:
            if form is TAG_FORM and path in TAG_EXEMPT:
                continue
            for match in form.finditer(line):
                named = match.group("dotted") if "dotted" in form.groupindex else f"{match.group('tag')[0]}.{match.group('tag')[1:]}"
                found.append(Pin(f"{path}:{number}", named, repr(match.group(0))))
    return found


def key_lines(text: str, key: str, separators: str = "=") -> Iterator[int]:
    """The line numbers where ``key`` is assigned, in order, then line 1 for any further value."""
    form = re.compile(rf"^\s*[\"']?{re.escape(key)}[\"']?\s*[{separators}]")
    yield from (number for number, line in enumerate(text.splitlines(), 1) if form.match(line))
    while True:
        yield 1


def toml_values(document: Any, key: str) -> Iterator[Any]:
    """Every value of ``key`` anywhere in a parsed TOML document, in document order; a list value gives each of its items."""
    if isinstance(document, dict):
        for name, value in document.items():
            if name == key:
                yield from value if isinstance(value, list) else [value]
            else:
                yield from toml_values(value, key)
    elif isinstance(document, list):
        for item in document:
            yield from toml_values(item, key)


def requires_python(value: Any) -> str | None:
    match = SOURCE_FORM.fullmatch(value) if isinstance(value, str) else None
    return match.group("version") if match else None


def ruff_target(value: Any) -> str | None:
    match = RUFF_TARGET.fullmatch(value) if isinstance(value, str) else None
    return f"{match.group('major')}.{match.group('minor')}" if match else None


def dotted(value: Any) -> str | None:
    match = DOTTED.fullmatch(value.strip()) if isinstance(value, str) else None
    return match.group("version") if match else None


def request(value: Any) -> str | None:
    match = REQUEST.fullmatch(value) if isinstance(value, str) else None
    return match.group("version") if match else None


TOML_KEYS: dict[str, Callable[[Any], str | None]] = {
    "requires-python": requires_python,
    "target-version": ruff_target,
    "python_version": dotted,
    "python-version": dotted,
    "python_full_version": request,
}


def toml_pins(path: str, text: str) -> list[Pin]:
    """``requires-python`` (``==X.Y.*``), ``target-version`` (``pyXY``), ``python_version`` and ``python-version`` (the string ``X.Y``) and
    ``python_full_version`` (``X.Y.Z``) wherever they appear, and the ``python`` of ``[tool.poetry.dependencies]`` (``==X.Y.*``)."""
    try:
        document = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise UnreadableFileError(type(error).__name__) from None
    found = []
    for key, read in TOML_KEYS.items():
        for value, number in zip(toml_values(document, key), key_lines(text, key), strict=False):
            found.append(Pin(f"{path}:{number}", read(value), key))
    poetry = table_value(document, "tool", "poetry", "dependencies")
    if isinstance(poetry, dict) and "python" in poetry:
        found.append(Pin(f"{path}:{next(key_lines(text, 'python'))}", requires_python(poetry["python"]), "tool.poetry.dependencies python"))
    return found


def request_lines(text: str) -> list[tuple[int, str]]:
    """Each line of a version file by number, stripped, except blank lines and comment lines (``#`` first); a comment after a request stays on its line."""
    return [(number, line.strip()) for number, line in enumerate(text.splitlines(), 1) if line.strip() and not line.strip().startswith("#")]


def one_request(path: str, requests: list[tuple[int, str]], what: str) -> list[Pin]:
    """The pin of the one request a version file holds, a finding at line 1 when it holds none and one at each further request."""
    if not requests:
        return [Pin(f"{path}:1", None, what, f"holds no {what}; it must hold exactly one, naming Python X.Y or X.Y.Z")]
    (number, value), *further = requests
    found = [Pin(f"{path}:{number}", request(value), what)]
    return found + [Pin(f"{path}:{line}", None, what, f"is a second {what}; the file must hold exactly one") for line, _ in further]


def version_file_pins(path: str, text: str) -> list[Pin]:
    """``.python-version`` or ``.python-versions`` holds exactly one request line, ``X.Y`` or ``X.Y.Z``."""
    return one_request(path, request_lines(text), "version request")


def tool_versions_pins(path: str, text: str) -> list[Pin]:
    """``.tool-versions`` holds exactly one ``python`` line, of exactly one version ``X.Y`` or ``X.Y.Z``."""
    lines = [(number, line.split()) for number, line in request_lines(text)]
    return one_request(path, [(number, " ".join(words[1:])) for number, words in lines if words[0] == "python"], "python line")


def yaml_mappings(text: str) -> list[dict[str, tuple[Any, Any]]]:
    """Every mapping anywhere in a YAML file, in document order, as its scalar keys to their key and value nodes."""
    yaml = importlib.import_module("yaml")  # PyYAML ships no type hints; also --environment runs on a bare hosted python before it is installed

    found = []
    seen: set[int] = set()

    def walk(node: Any) -> None:
        if id(node) in seen:
            return
        seen.add(id(node))
        if isinstance(node, yaml.MappingNode):
            found.append({key.value: (key, value) for key, value in node.value if isinstance(key, yaml.ScalarNode)})
            for _, value in node.value:
                walk(value)
        elif isinstance(node, yaml.SequenceNode):
            for item in node.value:
                walk(item)

    try:
        documents = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except yaml.YAMLError as error:
        raise UnreadableFileError(type(error).__name__) from None
    for document in documents:
        if document is not None:
            walk(document)
    return found


def yaml_pins(path: str, text: str) -> list[Pin]:
    """Every ``python-version`` or ``python_version`` value (a scalar or each item of a list) must be the string ``X.Y``. Every setup-python step must set
    a literal ``python-version`` (one scalar), and every ``python-version-file`` input is a finding: the check reads no file a workflow names."""
    yaml = importlib.import_module("yaml")  # PyYAML ships no type hints
    found = []
    for mapping in yaml_mappings(text):
        for key in sorted(YAML_KEYS & mapping.keys()):
            value = mapping[key][1]
            for item in value.value if isinstance(value, yaml.SequenceNode) else [value]:
                named = dotted(item.value) if isinstance(item, yaml.ScalarNode) else None
                found.append(Pin(f"{path}:{item.start_mark.line + 1}", named, key))
        if VERSION_FILE_KEY in mapping:
            problem = "is an input the check does not read; use a literal python-version naming the project Python"
            found.append(Pin(f"{path}:{mapping[VERSION_FILE_KEY][0].start_mark.line + 1}", None, VERSION_FILE_KEY, problem))
        uses = mapping.get("uses", (None, None))[1]
        if isinstance(uses, yaml.ScalarNode) and isinstance(uses.value, str) and uses.value.lower().split("@", 1)[0] == SETUP_PYTHON:
            inputs = mapping.get("with", (None, None))[1]
            pinned = inputs.value if isinstance(inputs, yaml.MappingNode) else []
            versions = [value for key, value in pinned if isinstance(key, yaml.ScalarNode) and key.value == "python-version"]
            if len(versions) != 1 or not isinstance(versions[0], yaml.ScalarNode):
                problem = "a setup-python step must set one literal python-version naming the project Python"
                found.append(Pin(f"{path}:{uses.start_mark.line + 1}", None, "setup-python step", problem))
    return found


def ini_pins(path: str, text: str) -> list[Pin]:
    """``python_version`` of a ``mypy`` section must be ``X.Y``."""
    parser = configparser.ConfigParser(interpolation=None)
    try:
        parser.read_string(text)
    except configparser.Error as error:
        raise UnreadableFileError(type(error).__name__) from None
    lines = key_lines(text, "python_version", "=:")
    return [
        Pin(f"{path}:{next(lines)}", dotted(parser[name]["python_version"]), "python_version")
        for name in parser.sections()
        if name == "mypy" and "python_version" in parser[name]
    ]


def docker_instructions(text: str) -> Iterator[list[tuple[int, str]]]:
    """Each instruction of a Dockerfile as its words with their line numbers, continuation lines joined and comment lines dropped."""
    words: list[tuple[int, str]] = []
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        continued = stripped.endswith("\\")
        words += [(number, word) for word in (stripped[:-1] if continued else stripped).split()]
        if not continued:
            yield words
            words = []
    if words:
        yield words


def docker_pins(path: str, text: str) -> list[Pin]:
    """Each ``FROM`` image named ``python`` (any registry) must have a tag that starts with ``X.Y``."""
    found = []
    for words in docker_instructions(text):
        if words[0][1].upper() != "FROM":
            continue
        arguments = [(number, word) for number, word in words[1:] if not word.startswith("--")]
        if not arguments:
            raise UnreadableFileError("FROM without an image")
        number, image = arguments[0]
        name, _, tag = image.split("@", 1)[0].rpartition("/")[2].partition(":")
        if name.lower() != "python":
            continue
        match = DOCKER_TAG.match(tag)
        found.append(Pin(f"{path}:{number}", match.group("version") if match else None, "FROM python"))
    return found


def parser_of(path: str) -> tuple[str, Callable[[str, str], list[Pin]]] | None:
    """The parser of a file kind, by its name: a version file, Dockerfile, TOML (and uv.lock and Pipfile), YAML or INI."""
    name = PurePosixPath(path).name
    if name in VERSION_FILES:
        return "a Python version file", version_file_pins
    if name == TOOL_VERSIONS:
        return "an asdf tool versions file", tool_versions_pins
    if name == "Dockerfile" or name.startswith("Dockerfile.") or name.endswith(".Dockerfile"):
        return "a Dockerfile", docker_pins
    if name in {"uv.lock", "Pipfile"} or name.endswith(".toml"):
        return "TOML", toml_pins
    if name.endswith((".yml", ".yaml")):
        return "YAML", yaml_pins
    if name.endswith((".ini", ".cfg")):
        return "INI", ini_pins
    return None


def pins(path: str, text: str, kind: tuple[str, Callable[[str, str], list[Pin]]] | None = None) -> list[Pin]:
    """Every pin in one file: its parsed pins first (by ``kind``, else by its name), then the line forms on lines that no parsed pin names."""
    kind = kind or parser_of(path)
    parsed = kind[1](path, text) if kind else []
    named = {pin.location for pin in parsed}
    return parsed + [pin for pin in line_pins(path, text) if pin.location not in named]


def finding(pin: Pin, expected: str) -> str:
    if pin.problem is not None:
        return f"{pin.location}: {pin.text} {pin.problem}; the project Python is {expected} ({SOURCE} requires-python)"
    if pin.version is None:
        return f"{pin.location}: {pin.text} names no Python version in the form it requires; the project Python is {expected} ({SOURCE} requires-python)"
    return f"{pin.location}: {pin.text} names Python {pin.version}; the project Python is {expected} ({SOURCE} requires-python)"


def problems(root: Path = ROOT) -> list[str]:
    """One ``path:line: problem`` line per pin that does not name the project Python, per file that cannot be read and per folder that cannot be listed."""
    expected = version(root)
    paths, found = files(root)
    for path in paths:
        kind = parser_of(path)
        try:
            text = read(root, path)
            if text is not None:
                found += [finding(pin, expected) for pin in pins(path, text, kind) if pin.version != expected]
        except UnreadableFileError as error:
            label = f" as {kind[0]}" if kind and not isinstance(error, FileReadError) else ""
            found.append(f"{path}:{error.line}: cannot be read{label} ({error}), so its Python pins cannot be checked; the project Python is {expected}")
    return found


def check_environment(root: Path, environment: Path) -> int:
    expected = version(root)
    reported = environment_version(environment)
    if reported == expected:
        sys.stdout.write(f"python version: {environment} runs Python {expected}\n")
        return 0
    runs = f"runs Python {reported}" if reported else "reports no readable Python version"
    sys.stderr.write(f"{environment} {runs}, not the project Python {expected} ({SOURCE} requires-python)\n")
    return 1


def main() -> int:
    """Check every Python pin against the single source, or with ``--environment`` the version one environment's python reports, or do one of the
    environment tasks that ``scripts/install.sh`` runs with the configured builder."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--environment", type=Path, help="check the version this virtual environment's python reports instead of the pins")
    choice.add_argument("--switch", action=Once, nargs=2, metavar=("LINK", "TARGET"), help="make LINK name the folder TARGET in one rename")
    choice.add_argument("--check-builder", action="store_true", help="check the configured builder and print the banner it reports")
    choice.add_argument("--inside", type=Path, help="exit 0 when this path, or a link on the way to it, lies in .venv, .venvs or .tools")
    choice.add_argument("--contained", type=Path, help="exit 0 when this path resolves to a place inside the checkout, links followed")
    choice.add_argument(
        "--installed", action=Once, nargs="+", metavar="ENVIRONMENT_OR_REQUIREMENTS", help="ENVIRONMENT then the requirements files: name each difference"
    )
    choice.add_argument("--report", action="store_true", help="list what .venvs and .tools hold and which generation folders a link reaches; changes nothing")
    choice.add_argument("--snapshot", type=Path, metavar="FILE", help="write down .venv and the links directly in .tools")
    choice.add_argument("--restore", type=Path, metavar="FILE", help="put the links written by --snapshot back, and take away a link that was not there")
    choice.add_argument("--run-token", action="store_true", help="print a random run token for switch journals")
    choice.add_argument("--check-journals", action=Once, nargs="+", metavar="LINK", help="refuse if any pending switch journal exists beside LINKs")
    choice.add_argument(
        "--resolve-journal",
        action=Once,
        nargs=2,
        metavar=("LINK", "CHOICE"),
        help="resolve a pending switch journal beside LINK with keep-current or keep-old without deleting any folder",
    )
    choice.add_argument("--rollback", action=Once, nargs="+", metavar="LINK", help="roll back pending switch journals for LINKs matching --token in order")
    choice.add_argument("--create-generation", type=Path, metavar="FOLDER", help="make this folder, which must not exist, as one the run of --token created")
    choice.add_argument("--discard", type=Path, metavar="FOLDER", help="remove a folder the run of --token created, unless a public link or alias names it")
    choice.add_argument(
        "--confirm", action=Once, nargs="+", metavar="LINK", help="remove pending switch journals for LINKs matching --token after install succeeds"
    )
    parser.add_argument("--token", help="run token recorded in switch journals and generation markers")
    arguments = parser.parse_args()
    root = Path.cwd()
    try:
        if arguments.environment is not None:
            return check_environment(root, arguments.environment)
        if arguments.run_token:
            sys.stdout.write(new_run_token() + "\n")
            return 0
        if arguments.check_journals:
            ensure_no_stale_journals([Path(item) for item in arguments.check_journals], root)
            return 0
        if arguments.resolve_journal:
            sys.stdout.write(resolve_journal(Path(arguments.resolve_journal[0]), arguments.resolve_journal[1], root) + "\n")
            return 0
        if arguments.switch:
            link, target = Path(arguments.switch[0]), arguments.switch[1]
            token = new_run_token() if arguments.token is None else arguments.token
            places = [(link, place_of(link)), (link, Path(os.path.realpath(link.parent / target)))]
            ensure_own(root, "--switch", places, [target, "--token", token])
            journaled_switch(link, target, token)
            return 0
        if arguments.rollback or arguments.confirm:
            action = "--rollback" if arguments.rollback else "--confirm"
            if not arguments.token:
                raise SystemExit(f"{action} requires --token")
            links = [Path(item) for item in arguments.rollback or arguments.confirm]
            if arguments.rollback:
                rollback_links(links, root, arguments.token, all_or_none=True)
            else:
                confirm_links(links, root, arguments.token)
            return 0
        if arguments.create_generation is not None or arguments.discard is not None:
            create = arguments.create_generation is not None
            action = "--create-generation" if create else "--discard"
            if not arguments.token:
                raise SystemExit(f"{action} requires --token")
            folder = arguments.create_generation if create else arguments.discard
            ensure_own(root, action, [(folder, place_of(folder) if create else Path(os.path.realpath(folder)))], ["--token", arguments.token])
            if not create:
                discard_generation(folder, root, arguments.token)
                return 0
            try:
                create_generation(folder, arguments.token)
            except FileExistsError:
                raise SystemExit(f"{folder} already exists (a folder, a link or a file), so it is not taken; nothing was changed") from None
            except OSError as error:
                raise SystemExit(f"{folder} cannot be created ({type(error).__name__}); nothing was changed") from None
            return 0
        if arguments.check_builder:
            sys.stdout.write(checked_builder(root / ".venvs" / "host", version(root), root)[1] + "\n")
            return 0
        if arguments.inside is not None:
            try:
                return int(not reaches(arguments.inside, environment_folders(root / ".venvs" / "host", root)))
            except SystemExit as error:
                sys.stderr.write(f"{error}\n")
                return 2
        if arguments.contained is not None:
            return int(not contained(arguments.contained, root))
        if arguments.installed:
            found = distribution_problems(Path(arguments.installed[0]), [Path(name) for name in arguments.installed[1:]])
            sys.stderr.writelines(f"{problem}\n" for problem in found)
            return int(bool(found))
        if arguments.report:
            sys.stdout.writelines(f"report: {line}\n" for line in report(root))
            return 0
        if arguments.snapshot is not None:
            snapshot_links(root, arguments.snapshot)
            return 0
        if arguments.restore is not None:
            restore_links(root, arguments.restore)
            return 0
        found = problems(root)
    except VersionError as error:
        sys.stderr.write(f"{error}\n")
        return 2
    for problem in found:
        sys.stderr.write(f"{problem}\n")
    if found:
        sys.stderr.write(f"Fix: name Python {version(root)} in each pin above, or change {SOURCE} requires-python and every pin together.\n")
        return 1
    sys.stdout.write(f"python version: every pin names Python {version(root)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
