"""Install the hash-pinned Python tools that have their own environment (import-linter, check-jsonschema, Checkov) for the checks that run them.

Run from the repository root:

    .venv/bin/python -m scripts.quality.install_lint_tools [--tool import-linter] [--tool check-jsonschema] [--tool checkov]

``config/quality_tools.json`` names each tool, its version and its dependency group; the group of ``uv.lock`` pins every package with hashes
(``scripts/quality/lock_env.py`` exports it). Each tool gets its own virtual environment in ``.tools/<tool>``, so none can disturb ``.venv``. pip
verifies every hash, installs wheels only and installs exactly the packages of the lock (``--no-deps``): the lock is the complete resolution, and
``[[tool.uv.dependency-metadata]]`` of pyproject.toml moves two version limits that pip would otherwise read from the packages of Checkov.
All selected environments are built first by the configured builder at ``.tools/<tool>-<key>``
(``python_version.build_environment``), and every public link ``.tools/<tool>`` is published last as a batch through journaled switches; a failure at any
step rolls back any links switched in this run and removes only the newly built folders. A rerun with the same lock changes nothing.
"""

from __future__ import annotations

import argparse
import filecmp
import json
import os
import shutil
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from scripts.process import run_command
from scripts.quality import lock_env, python_version

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "config/quality_tools.json"
TOOLS = ("import-linter", "check-jsonschema", "checkov")


def pinned(name: str) -> dict[str, str]:
    """Return the manifest entry of a Python lint tool."""
    entry = json.loads(MANIFEST.read_text(encoding="utf-8"))["tools"][name]
    if entry.get("installer") != "scripts/quality/install_lint_tools.py":
        raise ValueError(f"config/quality_tools.json:1: {name} is not installed by this script")
    return entry


@contextmanager
def exported(entry: dict[str, str]) -> Iterator[Path]:
    """Export the tool's group of the lock into a scratch folder and give its requirements file."""
    with tempfile.TemporaryDirectory(prefix="hai_lint_lock_") as folder:
        lock_env.write_files(entry["group"], Path(folder))
        yield Path(folder) / "requirements.txt"


def current(name: str, entry: dict[str, str], built: Path | None = None) -> bool:
    """Return whether the installed environment (or the one being built at ``built``) runs the project Python, matches the lock's group of the tool and
    runs the pinned version. A saved copy that cannot be read or a program that cannot start is not current, so the installer rebuilds the environment."""
    destination = ROOT / ".tools" / name if built is None else built
    if python_version.environment_version(destination) != python_version.version():
        return False
    program = ROOT / entry["executable"]
    executable = program if built is None else built / program.relative_to(ROOT / ".tools" / name)
    installed = destination / "requirements.txt"
    try:
        with exported(entry) as source:
            if not (executable.exists() and installed.exists() and filecmp.cmp(source, installed, shallow=False)):
                return False
        result = run_command(str(executable), ["--version"], timeout=60)
    except OSError:
        return False
    return result.returncode == 0 and result.stdout.strip().endswith(entry["version"])


def prepare(name: str, token: str) -> tuple[str, tuple[Path, Path, os.stat_result] | None]:
    """Build a new generation folder for ``name`` if needed without switching ``.tools/<name>``; return ``(message, batch_item)``."""
    entry = pinned(name)
    destination = ROOT / ".tools" / name
    with exported(entry) as source:

        def into(folder: Path) -> None:
            """Install the export into the environment being built at ``folder`` and save it there."""
            pip = [str(folder / "bin/python"), "-m", "pip", "install", "--quiet", "--no-deps", "--require-hashes", "--only-binary=:all:", "-r", str(source)]
            result = run_command(pip[0], pip[1:], timeout=900)
            if result.returncode:
                raise SystemExit(f"pip install failed for {name} {entry['version']}. Nothing usable was installed:\n{result.stderr[-2000:]}")
            shutil.copyfile(source, folder / "requirements.txt")

        built = python_version.build_environment(destination, 300, (source,), into, lambda folder: current(name, entry, folder), ROOT, token=token)
        if built is None:
            return f"unchanged  {name} {entry['version']}", None
    return f"installed  {name} {entry['version']} (hashes verified) in {destination.relative_to(ROOT)}", (destination, built[0], built[1])


def install(name: str) -> str:
    """Create the environment, install the hash-pinned requirements and publish the link; return what happened."""
    token, defer = python_version.active_run_token()
    python_version.ensure_no_stale_journals([ROOT / ".tools" / name], ROOT)
    message, batch = prepare(name, token)
    if batch is not None:
        python_version.publish_environments([batch], defer_confirm=defer, token=token)
    return message


def main() -> int:
    """Build all selected lint tools before publishing any link, publish as one batch, and report the result."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tool", action="append", choices=TOOLS, help="install only this tool (repeat to select more)")
    parser.add_argument("--check", action="store_true", help="install nothing. Exit 1 when a selected tool is missing or differs from its pin")
    args = parser.parse_args()
    selected = args.tool or TOOLS
    if args.check:
        stale = False
        for name in selected:
            entry = pinned(name)
            ok = current(name, entry)
            stale |= not ok
            sys.stdout.write(f"{'current  ' if ok else 'not current'}  {name} {entry['version']}\n")
        return int(stale)
    token, defer = python_version.active_run_token()
    python_version.ensure_no_stale_journals([ROOT / ".tools" / name for name in selected], ROOT)
    messages: list[str] = []
    batches: list[tuple[Path, Path, os.stat_result]] = []
    try:
        for name in selected:
            message, batch = prepare(name, token)
            messages.append(message)
            if batch is not None:
                batches.append(batch)
    except BaseException:
        for _, folder, made_here in batches:
            python_version.discard_own(folder, made_here, token)
        raise
    if batches:
        python_version.publish_environments(batches, defer_confirm=defer, token=token)
    for message in messages:
        sys.stdout.write(message + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
