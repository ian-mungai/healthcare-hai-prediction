"""Install the pinned DVC and its S3 remote for the training baseline (project decision 20).

Run from the repository root:

    .venv/bin/python -m scripts.quality.install_dvc

The versions are pinned with hashes by the ``dvc`` group of ``uv.lock`` (declared in ``pyproject.toml``; ``scripts/quality/lock_env.py`` exports it).
They go into their own virtual environment, ``.tools/dvc``, so the training image, CI and every developer machine run the same DVC. pip verifies every hash.
All packages are wheels except one, antlr4-python3-runtime (a dependency of dvc through hydra-core), which is published only as a source archive (the project
owner accepted this one source build as the only exception to wheels only): the export's build requirements install its hashed build tool first, and the second
step builds that one archive with ``--no-build-isolation`` so that nothing unpinned is downloaded. After a successful install the installer saves both exports
in ``.tools/dvc`` (``requirements.txt`` and ``build_requirements.txt``); a rerun with the same lock, and the ``check-tools`` hook, compare both saved copies
with the lock now, so a change to the build tool pin alone is a change too. A Homebrew patch upgrade that removes the interpreter this environment links
to makes ``dvc --version`` fail, so the next run rebuilds it. The environment is built by the configured builder, whatever Python runs this installer,
at its final path ``.tools/dvc-<key>`` (``python_version.create_environment``; the key hashes the builder and both exports), and ``.tools/dvc`` links to
it; a failure at any step removes only the new folder, so the existing link, environment and saved copies stay as they were.
"""

from __future__ import annotations

import filecmp
import shutil
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from scripts.process import run_command
from scripts.quality import lock_env, python_version

ROOT = Path(__file__).resolve().parents[2]
DESTINATION = ROOT / ".tools/dvc"
INSTALLED = DESTINATION / "requirements.txt"
SOURCE_ONLY = "antlr4-python3-runtime"
VENV_DEADLINE = 300
PIP_DEADLINE = 900


@contextmanager
def exported() -> Iterator[tuple[Path, Path]]:
    """Export the lock's dvc group into a scratch folder and give its requirements file and its build requirements file."""
    with tempfile.TemporaryDirectory(prefix="hai_dvc_lock_") as folder:
        lock_env.write_files("dvc", Path(folder))
        yield Path(folder) / "requirements.txt", Path(folder) / "build_requirements.txt"


def pinned_version(package: str, source: Path | None = None) -> str:
    """Return the version the lock pins for ``package`` in the dvc group (or in ``source``, an exported requirements file)."""
    text = source.read_text() if source else lock_env.export_files("dvc")["requirements.txt"]
    return next(line.split("==", 1)[1].split()[0] for line in text.splitlines() if line.startswith(f"{package}=="))


def current(source: Path | None = None, build_source: Path | None = None, destination: Path = DESTINATION) -> bool:
    """Return whether the environment runs the project Python, both its saved exports match the lock's dvc group (or ``source`` and ``build_source``) and
    it runs the pinned version."""
    if python_version.environment_version(destination) != python_version.version():
        return False
    if source is None or build_source is None:
        with exported() as (requirements, build):
            return current(requirements, build, destination)
    dvc = destination / "bin/dvc"
    saved = ((source, destination / "requirements.txt"), (build_source, destination / "build_requirements.txt"))
    try:
        if not (dvc.exists() and all(copy.exists() and filecmp.cmp(export, copy, shallow=False) for export, copy in saved)):
            return False
        result = run_command(str(dvc), ["--version"], timeout=60)
    except OSError:  # a saved copy that cannot be read or a program that cannot start: not current, so the installer rebuilds the environment
        return False
    return result.returncode == 0 and result.stdout.strip().endswith(pinned_version("dvc", source))


def install(source: Path | None = None, build_source: Path | None = None, destination: Path = DESTINATION) -> str:
    """Create the environment and install the hash-pinned requirements of the lock's dvc group; return what happened."""
    if source is None or build_source is None:
        with exported() as (requirements, build):
            return install(requirements, build, destination)
    pinned = pinned_version("dvc", source)

    def into(folder: Path) -> None:
        """Install both exports into the environment being built at ``folder`` and save them there."""
        python = str(folder / "bin/python")
        pip = ["-m", "pip", "install", "--quiet", "--require-hashes", "--only-binary=:all:", f"--no-binary={SOURCE_ONLY}", "--no-build-isolation"]
        for requirements in (build_source, source):
            result = run_command(python, [*pip, "-r", str(requirements)], timeout=PIP_DEADLINE)
            if result.returncode:
                raise SystemExit(f"pip install failed for dvc {pinned} from {requirements.name}. Nothing usable was installed:\n{result.stderr[-2000:]}")
        shutil.copyfile(source, folder / "requirements.txt")
        shutil.copyfile(build_source, folder / "build_requirements.txt")

    if not python_version.create_environment(
        destination, VENV_DEADLINE, (source, build_source), into, lambda folder: current(source, build_source, folder), ROOT
    ):
        return f"unchanged  dvc {pinned}"
    return f"installed  dvc {pinned} with dvc-s3 {pinned_version('dvc-s3', source)} (hashes verified) in {destination}"


def main() -> int:
    """Install DVC and report the result."""
    sys.stdout.write(install() + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
