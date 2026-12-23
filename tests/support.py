"""Helpers shared by the repository's pytest safeguards."""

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
