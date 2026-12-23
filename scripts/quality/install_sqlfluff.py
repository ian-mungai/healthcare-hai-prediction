"""Install the pinned SQLFluff and dbt templater for the sqlfluff pre-commit hook and local CI.

Run from the repository root:

    .venv/bin/python -m scripts.quality.install_sqlfluff

The versions are pinned with hashes by the ``sqlfluff`` group of ``uv.lock`` (``scripts/quality/lock_env.py`` exports it). They go into their own virtual
environment, ``.tools/sqlfluff``, because dbt-core caps pathspec below the version MyPy needs in ``.venv``. pip
verifies every hash and installs wheels only. The environment is built by the configured builder, whatever Python runs this installer, at its final
path ``.tools/sqlfluff-<key>`` (``python_version.build_environment``; the key hashes the builder and the export), dbt packages are installed from
``dbt/package-lock.yml`` into the ignored ``data/analytics/dbt/dbt_packages`` before ``.tools/sqlfluff`` is switched, and ``.tools/sqlfluff`` links to
it last through a journaled switch; a failure at any step removes only the new folder, so the existing link and environment stay as they were. A rerun
with the same requirements changes nothing.
"""

from __future__ import annotations

import filecmp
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
DESTINATION = ROOT / ".tools/sqlfluff"
DBT_PROJECT = ROOT / "dbt"
DBT_WORK = ROOT / "data/analytics/dbt/deps"


@contextmanager
def exported() -> Iterator[Path]:
    """Export the lock's sqlfluff group into a scratch folder and give its requirements file."""
    with tempfile.TemporaryDirectory(prefix="hai_sqlfluff_lock_") as folder:
        lock_env.write_files("sqlfluff", Path(folder))
        yield Path(folder) / "requirements.txt"


def pinned_version() -> str:
    """Return the SQLFluff version the lock pins."""
    return next(
        line.split("==", 1)[1].split()[0] for line in lock_env.export_files("sqlfluff")["requirements.txt"].splitlines() if line.startswith("sqlfluff==")
    )


def current(destination: Path | None = None) -> bool:
    """Return whether the installed environment (or the one being built at ``destination``) runs the project Python, matches the lock's sqlfluff group
    and runs the pinned version. A saved copy that cannot be read or a program that cannot start is not current, so the installer rebuilds the
    environment."""
    folder = DESTINATION if destination is None else destination
    sqlfluff = folder / "bin/sqlfluff"
    installed = folder / "requirements.txt"
    if python_version.environment_version(folder) != python_version.version():
        return False
    try:
        with exported() as source:
            if not (sqlfluff.exists() and installed.exists() and filecmp.cmp(source, installed, shallow=False)):
                return False
        result = run_command(str(sqlfluff), ["--version"], timeout=60)
    except OSError:
        return False
    return result.returncode == 0 and result.stdout.strip().endswith(pinned_version())


def prepare(token: str) -> tuple[str, tuple[Path, os.stat_result] | None]:
    """Build a new generation folder for SQLFluff if needed without switching ``DESTINATION``; return ``(message, built)``."""
    python_version.ensure_no_stale_journals([DESTINATION], ROOT)
    pinned = pinned_version()
    with exported() as source:

        def into(folder: Path) -> None:
            """Install the export into the environment being built at ``folder`` and save it there."""
            pip = [str(folder / "bin/python"), "-m", "pip", "install", "--quiet", "--require-hashes", "--only-binary=:all:", "-r", str(source)]
            result = run_command(pip[0], pip[1:], timeout=900)
            if result.returncode:
                raise SystemExit(f"pip install failed for sqlfluff {pinned}. Nothing usable was installed:\n{result.stderr[-2000:]}")
            shutil.copyfile(source, folder / "requirements.txt")

        built = python_version.build_environment(DESTINATION, 300, (source,), into, current, ROOT, token=token)
        if built is None:
            return f"unchanged  sqlfluff {pinned}", None
    return f"installed  sqlfluff {pinned} with the dbt templater (hashes verified) in {DESTINATION.relative_to(ROOT)}", built


def install() -> str:
    """Create the environment, install the hash-pinned requirements and publish the link; return what happened."""
    token, defer = python_version.active_run_token()
    message, built = prepare(token)
    if built is not None:
        python_version.publish_environments([(DESTINATION, built[0], built[1])], defer_confirm=defer, token=token)
    return message


def install_packages(environment: Path = DESTINATION) -> str:
    """Install the dbt packages from the committed lock file using ``environment``; return what happened."""
    lock = DBT_PROJECT / "package-lock.yml"
    before = lock.read_bytes()
    env = {**os.environ, "DBT_PROFILES_DIR": str(DBT_PROJECT), "DBT_LOG_PATH": str(DBT_WORK / "logs"), "DBT_TARGET_PATH": str(DBT_WORK / "target")}
    result = run_command(str(environment / "bin/dbt"), ["deps", "--project-dir", str(DBT_PROJECT)], cwd=ROOT, env=env, timeout=600)
    if result.returncode:
        raise SystemExit(f"dbt deps failed:\n{(result.stdout + result.stderr)[-2000:]}")
    if lock.read_bytes() != before:
        raise SystemExit("dbt deps changed dbt/package-lock.yml. Restore it and pin the packages there")
    return "installed  dbt packages from dbt/package-lock.yml"


def main() -> int:
    """Build SQLFluff and install the dbt packages before publishing the link, and report the result."""
    token, defer = python_version.active_run_token()
    message, built = prepare(token)
    try:
        packages_message = install_packages(built[0] if built is not None else DESTINATION)
    except BaseException:
        if built is not None:
            python_version.discard_own(built[0], built[1], token)
        raise
    if built is not None:
        python_version.publish_environments([(DESTINATION, built[0], built[1])], defer_confirm=defer, token=token)
    sys.stdout.write(message + "\n")
    sys.stdout.write(packages_message + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
