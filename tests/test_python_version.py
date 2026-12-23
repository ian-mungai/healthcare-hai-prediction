"""Every Python pin of the repository names the one version that ``requires-python`` in pyproject.toml declares.

Each case runs the real check (``python -m scripts.quality.python_version``) in the repository or in a new Git repository that holds only the case's
files: one file per pin form, at the project version (passes) and at another version (fails and names that file and line).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from scripts.process import CompletedProcess, run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "3.13"
OTHER = "3.12"
# One line per pin form of scripts/quality/python_version.py, written with {v} (dotted) and {t} (tag) for the version.
FORMS = {
    "ruff.toml": 'target-version = "py{t}"\n',
    "config/mypy.ini": "[mypy]\npython_version = {v}\n",
    "scripts/download.py": 'ARGUMENTS = ["download", "--python-version", "{v}"]\n',
    ".github/workflows/ci.yml": '      - uses: actions/setup-python\n        with:\n          python-version: "{v}"\n',
    "scripts/install.sh": "python{v} -m venv .venv\n",
    "scripts/hook.py": 'HOME = "/opt/homebrew/opt/python@{v}/bin"\n',
    "services/one/Dockerfile": "FROM python:{v}-slim-bookworm@sha256:{digest}\n",
    "services/compose.yaml": "      - ./constraints-{v}.txt:/opt/constraints.txt:ro\n",
    "config/platform.json": '{{"airflow": {{"python": "{v}"}}}}\n',
    "services/spark/Dockerfile": "RUN apt-get install python3={v}.3-0ubuntu2.1\n",
    "README.md": "Prerequisites: Python {v}, Git 2.54 or later.\n",
    "scripts/locks.py": 'TAGS = {{"py3", "cp{t}"}}\n',
}
DIGEST = "0" * 64
OLDEST_ABI3 = "310"


def written(minor: str) -> dict[str, str]:
    return {path: text.format(v=minor, t=minor.replace(".", ""), digest=DIGEST) for path, text in FORMS.items()}


def repository(folder: Path, files: dict[str, str], requires: str = f"=={PROJECT}.*") -> Path:
    """A new Git repository with pyproject.toml declaring ``requires`` and the given files."""
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "pyproject.toml").write_text(f'[project]\nname = "case"\nrequires-python = "{requires}"\n')
    for path, text in files.items():
        (folder / path).parent.mkdir(parents=True, exist_ok=True)
        (folder / path).write_text(text)
    run_command("git", ["init", "--quiet"], cwd=folder, check=True)
    return folder


def run(folder: Path) -> CompletedProcess[str]:
    environment = {"PATH": os.environ["PATH"], "PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"}
    return run_command(sys.executable, ["-m", "scripts.quality.python_version"], cwd=folder, env=environment, timeout=120)


def test_repository_pins_name_one_python() -> None:
    result = run(ROOT)
    check(result.returncode == 0, f"a pin names another Python than requires-python:\n{result.stderr[-4000:]}")
    check(f"every pin names Python {PROJECT}" in result.stdout, f"the repository must declare Python {PROJECT}: {result.stdout!r}")


def test_every_form_at_the_project_version_passes(tmp_path: Path) -> None:
    result = run(repository(tmp_path, written(PROJECT)))
    check(result.returncode == 0, f"a pin at the project version was refused:\n{result.stderr}")


@pytest.mark.parametrize("path", sorted(FORMS))
def test_each_form_at_another_version_is_named(tmp_path: Path, path: str) -> None:
    files = written(PROJECT) | {path: written(OTHER)[path]}
    result = run(repository(tmp_path, files))
    line = next(number for number, text in enumerate(files[path].splitlines(), 1) if OTHER in text or OTHER.replace(".", "") in text)
    check(result.returncode == 1, f"{path}: a pin of Python {OTHER} must fail the check: {result.returncode} {result.stderr}")
    named = [entry for entry in result.stderr.splitlines() if " names Python " in entry]
    check(named == [entry for entry in named if entry.startswith(f"{path}:{line}: ")] and len(named) == 1, f"only {path}:{line} is named: {named}")


def test_the_source_moves_every_expectation(tmp_path: Path) -> None:
    """Raising requires-python alone makes every old pin a finding: the pins follow the source, not a constant of the check."""
    result = run(repository(tmp_path, written(PROJECT), requires="==3.14.*"))
    check(result.returncode == 1, f"pins of {PROJECT} under a 3.14 source must fail: {result.stderr}")
    check(sum(f" names Python {PROJECT};" in line for line in result.stderr.splitlines()) == len(FORMS), result.stderr)


def test_lock_wheel_tags_are_not_pins(tmp_path: Path) -> None:
    """uv.lock lists abi3 wheels by the oldest CPython they support; its pin is requires-python."""
    wheel = f"pkg-1.0-cp{OLDEST_ABI3}-abi3-manylinux_2_28_aarch64.whl"
    lock = f'requires-python = "=={PROJECT}.*"\nwheels = [{{ url = "https://example.invalid/{wheel}" }}]\n'
    passed = run(repository(tmp_path, {"uv.lock": lock}))
    check(passed.returncode == 0, f"an abi3 wheel tag in uv.lock is not a pin: {passed.stderr}")
    elsewhere = run(repository(tmp_path / "elsewhere", {"uv.lock": lock, "scripts/wheels.txt": f"{wheel}\n"}))
    check(elsewhere.returncode == 1 and "scripts/wheels.txt:1: " in elsewhere.stderr, f"the same tag outside uv.lock is a pin: {elsewhere.stderr}")


@pytest.mark.parametrize("requires", ["", ">=3.13", "==3.13.1", "==3.*"])
def test_an_unreadable_source_stops_the_check(tmp_path: Path, requires: str) -> None:
    result = run(repository(tmp_path, {}, requires=requires))
    check(result.returncode == 2 and "requires-python must be exactly" in result.stderr, f"{requires!r}: {result.returncode} {result.stderr}")


MARKER = "SYNTHETIC_REVIEW_MARKER"


def test_a_malformed_source_is_named_without_its_value(tmp_path: Path) -> None:
    result = run(repository(tmp_path, {}, requires=MARKER))
    output = result.stdout + result.stderr
    check(result.returncode == 2 and "requires-python must be exactly" in output, f"{result.returncode} {output}")
    check(MARKER not in output, f"the diagnostic must not repeat the value it refused: {output}")


# Each file kind is read with its own parser, so every spelling its syntax allows is a pin: a Dockerfile FROM line, a workflow's YAML value, a TOML
# string in either quote style. {v} is the version; {t} is the tag form.
SYNTAX_FORMS = {
    "bare official Docker tag": ("services/one/Dockerfile", "FROM python:{v}\n"),
    "Docker tag with a platform flag and a stage name": ("services/one/Dockerfile", "FROM --platform=linux/arm64 python:{v} AS base\n"),
    "Docker image of a registry": ("services/one/Dockerfile", "FROM docker.io/library/python:{v}-slim\n"),
    "Docker FROM continued on the next line": ("services/one/Dockerfile", "FROM \\\n  python:{v}-slim\n"),
    "multiline workflow pin": (".github/workflows/ci.yml", 'jobs:\n  job:\n    steps:\n      - with:\n          python-version:\n            "{v}"\n'),
    "flow-style workflow pin": (
        ".github/workflows/ci.yml",
        "jobs:\n  job:\n    steps:\n      - {{uses: actions/setup-python, with: {{python-version: '{v}'}}}}\n",
    ),
    "workflow pin list": (".github/workflows/ci.yml", 'jobs:\n  job:\n    strategy:\n      matrix:\n        python-version: ["{v}"]\n'),
    "TOML single-quoted lock version": ("uv.lock", "version = 1\nrequires-python = '=={v}.*'\n"),
    "TOML single-quoted Ruff target": ("ruff.toml", "target-version = 'py{t}'\n"),
    "TOML MyPy version in pyproject": ("pyproject.toml", "[tool.mypy]\npython_version = '{v}'\n"),
    "INI MyPy version continued": ("setup.cfg", "[mypy]\npython_version =\n    {v}\n"),
    # Every file that uv, pyenv or asdf reads for a Python version.
    "uv and pyenv version file": (".python-version", "{v}\n"),
    "version file with a comment and a patch release": (".python-version", "# the project Python\n{v}.4\n"),
    "uv version file of several requests": (".python-versions", "{v}\n"),
    "version file in a subfolder": ("services/one/.python-version", "{v}\n"),
    "asdf tool versions": (".tool-versions", "nodejs 22.3.0\npython {v}.4\n"),
    "Pipfile full version": ("Pipfile", '[requires]\npython_full_version = "{v}.4"\n'),
    "Pipfile minor version": ("Pipfile", "[requires]\npython_version = '{v}'\n"),
    "uv pip settings": ("uv.toml", "[pip]\npython-version = '{v}'\n"),
    "Poetry python dependency": ("pyproject.toml", "[tool.poetry.dependencies]\npython = '=={v}.*'\n"),
}


def syntax_case(tmp_path: Path, form: str, minor: str) -> CompletedProcess[str]:
    path, text = SYNTAX_FORMS[form]
    body = text.format(v=minor, t=minor.replace(".", ""))
    if path == "pyproject.toml":
        tmp_path.mkdir(parents=True, exist_ok=True)
        repository(tmp_path, {})
        (tmp_path / path).write_text(f'[project]\nname = "case"\nrequires-python = "=={PROJECT}.*"\n\n{body}')
        return run(tmp_path)
    return run(repository(tmp_path, {path: body}))


@pytest.mark.parametrize("form", sorted(SYNTAX_FORMS))
def test_each_syntax_form_of_another_version_is_named(tmp_path: Path, form: str) -> None:
    path = SYNTAX_FORMS[form][0]
    passed = syntax_case(tmp_path / "project", form, PROJECT)
    check(passed.returncode == 0, f"{form}: the project version must pass: {passed.returncode} {passed.stderr}")
    failed = syntax_case(tmp_path / "other", form, OTHER)
    named = [entry for entry in failed.stderr.splitlines() if entry.startswith(f"{path}:")]
    check(failed.returncode == 1 and len(named) == 1, f"{form}: Python {OTHER} must be named once in {path}: {failed.returncode} {failed.stderr}")
    check(f"names Python {OTHER};" in named[0], f"{form}: the finding names the version it found: {named}")


@pytest.mark.parametrize(
    ("path", "text"),
    [
        ("services/one/Dockerfile", "FROM python:latest\n"),
        ("services/one/Dockerfile", "FROM python\n"),
        (".github/workflows/ci.yml", f"jobs:\n  job:\n    steps:\n      - with:\n          python-version: {MARKER}\n"),
        ("uv.lock", f'requires-python = "{MARKER}"\n'),
        ("ruff.toml", f'target-version = "{MARKER}"\n'),
        (".python-version", f"{MARKER}\n"),
        (".python-version", "cpython@3.13\n"),
        (".tool-versions", f"python {MARKER}\n"),
        ("Pipfile", f'[requires]\npython_full_version = "{MARKER}"\n'),
    ],
)
def test_a_pin_that_names_no_version_is_named_without_its_value(tmp_path: Path, path: str, text: str) -> None:
    result = run(repository(tmp_path, {path: text}))
    named = [entry for entry in result.stderr.splitlines() if entry.startswith(f"{path}:")]
    check(result.returncode == 1 and len(named) == 1, f"{path}: a pin that names no Python version is a finding: {result.returncode} {result.stderr}")
    check(MARKER not in result.stderr, f"the diagnostic must not repeat the value: {result.stderr}")


@pytest.mark.parametrize(
    ("path", "text"),
    [
        (".github/workflows/ci.yml", "jobs: [unclosed\n"),
        ("uv.lock", "requires-python = \n"),
    ],
)
def test_a_file_its_parser_cannot_read_is_named(tmp_path: Path, path: str, text: str) -> None:
    result = run(repository(tmp_path, {path: text}))
    check(result.returncode == 1 and f"{path}:" in result.stderr and "cannot be read" in result.stderr, f"{path}: {result.returncode} {result.stderr}")


def test_recorded_evidence_under_a_data_folder_is_not_a_pin(tmp_path: Path) -> None:
    """A copy of recorded evidence (any folder named data) keeps the version it recorded; the same line elsewhere is a pin."""
    line = written(OTHER)["README.md"]
    result = run(repository(tmp_path, {"config/plan_inputs/data/e2e/report.md": line, "notes/report.md": line}))
    named = [entry for entry in result.stderr.splitlines() if " names Python " in entry]
    check(result.returncode == 1 and [entry.split(": ", 1)[0] for entry in named] == ["notes/report.md:1"], f"only notes/report.md is a pin: {named}")


def test_a_version_file_that_git_ignores_is_still_a_pin(tmp_path: Path) -> None:
    """uv and pyenv read a root .python-version whether or not Git ignores it (a global ignore file often does), so the check reads it too."""
    folder = repository(tmp_path, {".gitignore": ".python-version\n.tool-versions\n", ".python-version": f"{OTHER}\n", ".tool-versions": f"python {OTHER}.1\n"})
    result = run(folder)
    named = sorted(entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if " names Python " in entry)
    check(result.returncode == 1 and named == [".python-version:1", ".tool-versions:1"], f"both ignored version files must be named: {result.stderr}")


SETUP_STEP = "jobs:\n  job:\n    steps:\n      - uses: actions/setup-python\n        with:\n          python-version-file: {target}\n"
# The check reads no file a workflow names: every python-version-file input is a finding at its line, whatever it names (a version file, a TOML file
# whose pin sits outside setup-python's sections, a symbolic link, an expression, a path with an escaped NUL, a file nobody may read, a missing file).
FILE_INPUTS = {
    "plain version file": ("config/version.txt", {"config/version.txt": f"{PROJECT}\n"}),
    "comment-only version file": ("config/version.txt", {"config/version.txt": "# deliberately empty\n"}),
    "TOML pin outside setup-python's sections": ("config/pyproject.toml", {"config/pyproject.toml": f'[tool.other]\nrequires-python = "=={PROJECT}.*"\n'}),
    "Pipfile that is a symbolic link": ("config/Pipfile.ci", {"config/version.txt": f"{PROJECT}\n"}),
    "workflow expression path": ("'${{ env.VERSION_FILE }}'", {"${{ env.VERSION_FILE }}": f"{PROJECT}\n"}),
    "escaped NUL": ('"invalid\\0path"', {}),
    "file nobody may read": ("version.txt", {"version.txt": f"{PROJECT}\n"}),
    "missing file": ("missing.txt", {}),
}


@pytest.mark.parametrize("kind", sorted(FILE_INPUTS))
def test_every_python_version_file_input_is_a_finding(tmp_path: Path, kind: str) -> None:
    target, files = FILE_INPUTS[kind]
    folder = repository(tmp_path, {".github/workflows/stage.yml": SETUP_STEP.format(target=target)} | files)
    if kind == "Pipfile that is a symbolic link":
        (folder / "config/Pipfile.ci").symlink_to("version.txt")
    if kind == "file nobody may read":
        (folder / "version.txt").chmod(0)
    try:
        result = run(folder)
    finally:
        if kind == "file nobody may read":
            (folder / "version.txt").chmod(0o600)
    named = [entry for entry in result.stderr.splitlines() if entry.startswith(".github/workflows/stage.yml:6: python-version-file")]
    check(result.returncode == 1 and len(named) == 1 and "use a literal python-version" in named[0], f"{kind}: {result.returncode} {result.stderr}")
    check("Traceback" not in result.stderr and "env.VERSION_FILE" not in result.stderr, f"{kind}: a finding, never a traceback or the value: {result.stderr}")


SETUP_INPUTS = {
    "literal": ('python-version: "{v}"\n', 0),
    "no python-version": ("cache: pip\n", 1),
    "a list of versions": ('python-version: ["{v}"]\n', 1),
    "an expression": ("python-version: ${{{{ matrix.python }}}}\n", 1),
}


@pytest.mark.parametrize("case", sorted(SETUP_INPUTS))
def test_every_setup_python_step_sets_a_literal_python_version(tmp_path: Path, case: str) -> None:
    """A setup-python step without its own literal python-version would read a file or a matrix value the check does not read."""
    inputs, status = SETUP_INPUTS[case]
    step = "jobs:\n  job:\n    steps:\n      - uses: actions/setup-python@ece7cb06caefa5fff74198d8649806c4678c61a1\n        with:\n          " + inputs
    result = run(repository(tmp_path, {".github/workflows/stage.yml": step.format(v=PROJECT)}))
    named = [entry for entry in result.stderr.splitlines() if entry.startswith(".github/workflows/stage.yml:")]
    check(result.returncode == status and len(named) == status, f"{case}: {result.returncode} {result.stderr}")


# A version file must be a regular file whose lines, blank and comment lines aside, are exactly one version request (X.Y or X.Y.Z); a .tool-versions
# file must hold exactly one python line with one version.
VERSION_FILE_FORMS = {
    "comment-only version file": (".python-version", "# the project Python\n\n", ".python-version:1"),
    "empty version file": (".python-versions", "", ".python-versions:1"),
    "second version request": (".python-version", "{v}\n{v}.4\n", ".python-version:2"),
    "inline comment": (".python-version", "{v} # the project Python\n", ".python-version:1"),
    "tool versions with no python line": (".tool-versions", "nodejs 22.3.0\n", ".tool-versions:1"),
    "second python line": (".tool-versions", "python {v}.4\npython {v}.5\n", ".tool-versions:2"),
    "python line of two versions": (".tool-versions", "python {v}.4 system\n", ".tool-versions:1"),
    "comment-only tool versions": ("services/one/.tool-versions", "# python {v}\n", "services/one/.tool-versions:1"),
}


@pytest.mark.parametrize("form", sorted(VERSION_FILE_FORMS))
def test_a_version_file_must_hold_exactly_one_version(tmp_path: Path, form: str) -> None:
    path, text, location = VERSION_FILE_FORMS[form]
    result = run(repository(tmp_path, {path: text.format(v=PROJECT)}))
    named = [entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if entry.startswith(f"{path}:")]
    check(result.returncode == 1 and named == [location], f"{form}: only {location} is named: {result.returncode} {result.stderr}")


@pytest.mark.parametrize("kind", ["link to a version file", "link to another file", "link to nothing", "folder"])
def test_a_version_file_that_is_not_a_regular_file_is_a_finding(tmp_path: Path, kind: str) -> None:
    folder = repository(tmp_path, {"config/version.txt": f"{PROJECT}\n", "services/.python-version": f"{PROJECT}\n"})
    version_file = folder / "services/one/.python-version"
    version_file.parent.mkdir(parents=True)
    if kind == "folder":
        version_file.mkdir()
    else:
        version_file.symlink_to({"link to a version file": "../.python-version", "link to another file": "../../config/version.txt"}.get(kind, "missing"))
    result = run(folder)
    named = [entry for entry in result.stderr.splitlines() if entry.startswith("services/one/.python-version:")]
    check(result.returncode == 1 and len(named) == 1 and "regular file" in named[0], f"{kind}: {result.returncode} {result.stderr}")
    check("Traceback" not in result.stderr, f"{kind}: {result.stderr}")


def test_a_file_nobody_may_read_is_a_finding(tmp_path: Path) -> None:
    folder = repository(tmp_path, {"services/one/Dockerfile": f"FROM python:{PROJECT}\n", "notes/.python-version": f"{PROJECT}\n"})
    locked = [folder / "services/one/Dockerfile", folder / "notes/.python-version"]
    for path in locked:
        path.chmod(0)
    try:
        result = run(folder)
    finally:
        for path in locked:
            path.chmod(0o600)
    named = sorted(entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if "cannot be read (PermissionError)" in entry)
    check(result.returncode == 1 and named == ["notes/.python-version:1", "services/one/Dockerfile:1"], f"{result.returncode} {result.stderr}")
    check("Traceback" not in result.stderr, result.stderr)


def test_a_folder_nobody_may_list_is_a_finding(tmp_path: Path) -> None:
    """A folder the check cannot list may hold a version file, so it is named instead of skipped."""
    folder = repository(tmp_path, {".gitignore": "cache/\n", "cache/.python-version": f"{OTHER}\n"})
    (folder / "cache").chmod(0)
    try:
        result = run(folder)
    finally:
        (folder / "cache").chmod(0o700)
    named = [entry for entry in result.stderr.splitlines() if entry.startswith("cache:")]
    check(result.returncode == 1 and len(named) == 1 and "cannot be listed (PermissionError)" in named[0], f"{result.returncode} {result.stderr}")


def test_text_that_is_not_utf8_is_named_at_its_line(tmp_path: Path) -> None:
    """A file of a parsed kind that is not UTF-8 is a finding at the line of its first bad byte; other text that is not UTF-8 (a preserved source in
    another encoding) is still read for its line forms, and a binary file (it holds a NUL byte) of no parsed kind holds no pin."""
    folder = repository(tmp_path, {})
    (folder / "services/one").mkdir(parents=True)
    (folder / "services/one/Dockerfile").write_bytes(f"# base\nFROM python:{OTHER}".encode() + b"\xff\n")
    (folder / "notes.txt").write_bytes(f"Python {OTHER} ".encode() + b"\xe9t\xe9\n")
    (folder / "picture.png").write_bytes(b"\x89PNG\r\n\x1a\n\x00\x00" + f"Python {OTHER}".encode() + b"\xff")
    result = run(folder)
    unread = [entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if "cannot be read (not UTF-8 text)" in entry]
    named = [entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if f"names Python {OTHER};" in entry]
    check(result.returncode == 1 and unread == ["services/one/Dockerfile:2"] and named == ["notes.txt:1"], f"{result.returncode} {result.stderr}")
    check("picture.png" not in result.stderr and "Traceback" not in result.stderr, result.stderr)


def test_every_version_file_in_the_tree_is_a_pin_even_when_git_ignores_it(tmp_path: Path) -> None:
    """uv reads .python-version and .python-versions in the folder it runs from and its parents, and asdf reads .tool-versions the same way, whether or
    not Git ignores them; the folders of virtual environments, tool environments, Git itself and nested checkouts are not part of the tree."""
    ignored = {
        ".github/scripts/.python-version": f"{OTHER}\n",
        "build/cache/.python-versions": f"{OTHER}\n",
        "notes/.tool-versions": f"python {OTHER}.1\n",
        "data/e2e/run/.python-version": f"{OTHER}\n",
    }
    outside = {".venv/.python-version": f"{OTHER}\n", "lib/.tools/x/.python-version": f"{OTHER}\n", "vendor/other/.python-version": f"{OTHER}\n"}
    gitignore = "\n".join([*ignored, ".venv/", ".tools/", "vendor/"]) + "\n"
    folder = repository(tmp_path, {".gitignore": gitignore} | ignored | outside)
    run_command("git", ["init", "--quiet"], cwd=folder / "vendor/other", check=True)
    result = run(folder)
    named = sorted(entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if " names Python " in entry)
    check(result.returncode == 1 and named == sorted(f"{path}:1" for path in ignored), f"exactly the ignored version files must be named: {result.stderr}")


@pytest.mark.parametrize(
    "text",
    [
        'tool = "jq"\n',
        '[tool]\npoetry = "managed elsewhere"\n',
        '[tool.poetry]\ndependencies = ["python"]\n',
        "tool = [1, 2]\n",
    ],
)
def test_a_toml_value_that_is_not_a_table_is_no_pin(tmp_path: Path, text: str) -> None:
    result = run(repository(tmp_path, {"config/settings.toml": text}))
    check(result.returncode == 0 and "Traceback" not in result.stderr, f"{text!r}: a non-table value is no pin: {result.returncode} {result.stderr}")


def test_a_source_whose_project_is_not_a_table_stops_the_check(tmp_path: Path) -> None:
    folder = repository(tmp_path, {})
    (folder / "pyproject.toml").write_text('project = "case"\n')
    result = run(folder)
    check(result.returncode == 2 and "requires-python must be exactly" in result.stderr, f"{result.returncode} {result.stderr}")


def test_a_file_that_holds_a_nul_byte_is_binary_and_never_scanned(tmp_path: Path) -> None:
    """Register probe: a binary file (it holds a NUL byte) whose other bytes are valid UTF-8 and spell an older Python banner holds no pin; a version
    file or a file of another parsed kind that holds a NUL byte is a finding at the line of its NUL byte, without its text."""
    folder = repository(tmp_path, {})
    (folder / "asset.bin").write_bytes(f"banner\nPython {OTHER} build\n".encode() + b"\x00\x01rest\n")
    result = run(folder)
    check(result.returncode == 0 and "asset.bin" not in result.stderr, f"{result.returncode} {result.stderr}")
    (folder / "notes").mkdir()
    (folder / "notes/.python-version").write_bytes(f"{PROJECT}\n".encode() + b"\x00\n")
    (folder / "ruff.toml").write_bytes(f'target-version = "py{PROJECT.replace(".", "")}"\n'.encode() + b"# \x00\n")
    result = run(folder)
    named = sorted(entry.split(": ", 1)[0] for entry in result.stderr.splitlines() if "cannot be read (it holds a NUL byte, so it is not text)" in entry)
    check(result.returncode == 1 and named == ["notes/.python-version:2", "ruff.toml:2"], f"{result.returncode} {result.stderr}")
    check("asset.bin" not in result.stderr and "Traceback" not in result.stderr and OTHER not in result.stderr, result.stderr)
