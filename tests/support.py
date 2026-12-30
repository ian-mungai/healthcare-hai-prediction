"""Helpers shared by the repository's pytest safeguards."""

from __future__ import annotations

import functools
import os
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path

from scripts.process import CompletedProcess, run_command

ROOT = Path(__file__).resolve().parents[1]
SUBREAPER_EXEC_VARIABLE = "HAI_SUBREAPER_EXEC_DIR"
# The data key of the synthetic stack. Every writer names it and refuses to write without it, so a test that reaches a write sets DATA_KEY_ARN to it.
SYNTHETIC_DATA_KEY = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"


def check(condition: object, message: str) -> None:
    """Fail the current test with ``message`` when ``condition`` is false.

    Used instead of bare ``assert`` so tests keep their meaning under ``python -O`` and need no lint exception.
    Raises ``AssertionError``, which pytest reports as a failure exactly as it reports a failed ``assert``.
    """
    if not condition:
        raise AssertionError(message)


def environment_without_builder() -> dict[str, str]:
    """A copy of this process's environment without ``HAI_PYTHON_BUILDER``.

    Hosted CI exports that variable to every later step, and it outranks ``config/python_builder.txt``. A test that configures its own builder in that file
    starts ``scripts.quality.python_version`` with this copy, so the run's builder cannot replace the test's.
    """
    return {name: value for name, value in os.environ.items() if name != "HAI_PYTHON_BUILDER"}


def with_user(name: str, host: str, path: str) -> str:
    """An https URL that names the user ``name`` before ``host``, then ``path``: the form a host check must not read as ``name``."""
    return f"https://{name}@{host}{path}"


@functools.cache
def built_subreaper_exec() -> tempfile.TemporaryDirectory[str]:
    """A temporary folder with a build of services/hai/subreaper_exec.go for Linux, with the flags of the images. It is removed when Python ends."""
    folder = tempfile.TemporaryDirectory(prefix="subreaper_exec_")
    arguments = ["build", "-trimpath", "-ldflags=-s -w", "-o", f"{folder.name}/subreaper_exec", "services/hai/subreaper_exec.go"]
    run_command("go", arguments, cwd=ROOT, env={**os.environ, "CGO_ENABLED": "0", "GOOS": "linux"}, timeout=180, check=True)
    return folder


def subreaper_exec_folder() -> Path | None:
    """The folder that holds ``subreaper_exec``, a build of services/hai/subreaper_exec.go for this machine, on Linux, where the step program must be the
    child subreaper of its descendants and so starts through it, as in a job container; None elsewhere, where the step starts directly. HAI_SUBREAPER_EXEC_DIR
    names the folder, as hosted CI does. Without it the helper is built on first use, which needs Go."""
    if sys.platform != "linux":
        return None
    return Path(os.environ.get(SUBREAPER_EXEC_VARIABLE) or built_subreaper_exec().name)


def run_step(arguments: list[str], cwd: Path | None = None, env: Mapping[str, str] | None = None, timeout: float = 90) -> CompletedProcess[str]:
    """Run this Python with ``arguments`` (the step program, or a driver that runs its ``main``) as a job container starts the step (``subreaper_exec``),
    and return the result."""
    folder = subreaper_exec_folder()
    if folder is None:
        return run_command(sys.executable, arguments, cwd=cwd, env=env, timeout=timeout)
    return run_command(str(folder / "subreaper_exec"), [sys.executable, *arguments], cwd=cwd, env=env, timeout=timeout)


DIST_INFO_SCRIPT = r"""#!/bin/sh
# A stand-in pip: for "-m pip install ... -r <file>" it leaves a <name>-<version>.dist-info folder in the environment's site-packages for every
# name==version line of each file whose marker holds on this host, as pip does (the packaging library, which pip uses too, reads the marker).
python=$1
shift
case "$*" in
"-I -B -c"*)
  # the environment's own interpreter listing its distributions (importlib.metadata): the dist-info folders of its own site-packages, as name<TAB>version
  site="${python%/bin/python}/lib/python@MINOR@/site-packages"
  for info in "$site"/*.dist-info; do
    [ -d "$info" ] || continue
    base=${info##*/}
    base=${base%.dist-info}
    printf '%s\t%s\n' "${base%-*}" "${base##*-}"
  done
  exit 0
  ;;
esac
case "$*" in "-m pip install"*) ;; *) exit 0 ;; esac
site="${python%/bin/python}/lib/python@MINOR@/site-packages"
mkdir -p "$site"
previous=
for argument in "$@"; do
  if [ "$previous" = -r ]; then
    "@PYTHON@" -I -c '
import sys
from packaging.requirements import Requirement
for line in open(sys.argv[1], encoding="utf-8"):
    if line[:1].isalnum():
        pin = Requirement(line.split("\\")[0].strip())
        if pin.marker is None or pin.marker.evaluate():
            sys.stdout.write(f"{pin.name} {str(pin.specifier)[2:]}\n")
' "$argument" | while read -r name version; do
      mkdir -p "$site/$(printf %s "$name" | tr - _)-$version.dist-info"
    done
  fi
  previous=$argument
done
""".replace("@PYTHON@", sys.executable)


def listing_python(environment: Path, minor: str) -> None:
    """Give ``environment`` a ``bin/python`` that answers the interpreter's own metadata listing from the dist-info folders of its ``site-packages`` (the
    check asks the environment's python, so a fixture folder needs one)."""
    program = environment / "bin" / "python"
    program.parent.mkdir(parents=True, exist_ok=True)
    program.write_text('#!/bin/sh\nset -- "$0" "$@"\n' + DIST_INFO_SCRIPT.replace("@MINOR@", minor).split("\n", 1)[1])
    program.chmod(0o755)
