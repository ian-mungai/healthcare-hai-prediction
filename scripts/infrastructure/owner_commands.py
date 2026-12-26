"""Give the exact words of a command to the real parser of its program, so that a typo fails before the owner runs an owner script.

The words come from the written list of a script's calls or from a stand-in that recorded them when bash ran the script, so nothing here reads shell text
(``check_words``):

- ``aws`` runs the real command line without a profile or credentials, so it parses every option and fails only at the missing credentials;
- ``terraform`` runs the real command in an empty folder, so it parses the options and fails only at the missing state;
- ``python -m`` runs the module until its argument parser returns, and stops there;
- ``bash scripts/infrastructure/terraform.sh`` runs through the caller's stand-in stack;
- a shell tool has to be used in one of the forms that the owner scripts use (``SHELL_TOOLS``).

Any other program is refused. Nothing here calls AWS or Docker. An ``aws`` command has to name its profile and its region."""

from __future__ import annotations

import argparse
import contextlib
import io
import os
import re
import runpy
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
ACCOUNT = "111111111111"


class ToolForm(NamedTuple):
    """How the owner scripts use a shell tool: the words that may follow its name and the fewest and the most operands after them (``None``: any number).
    An operand never starts with a dash."""

    starts: tuple[tuple[str, ...], ...]
    fewest: int
    most: int | None


NO_OPTION: tuple[tuple[str, ...], ...] = ((),)
SHELL_TOOLS = {
    "cat": ToolForm(NO_OPTION, 1, 2),
    "cut": ToolForm((("-d ", "-f1"),), 0, 0),
    "date": ToolForm((("-u", "+%Y%m%dT%H%M%SZ"),), 0, 0),
    "dirname": ToolForm(NO_OPTION, 1, 1),
    "git": ToolForm((("status", "--short", "--"),), 1, None),
    "grep": ToolForm((("-E",), ("-Eq",)), 1, 2),
    "mkdir": ToolForm((("-p",),), 1, 1),
    "openssl": ToolForm((("rand", "-hex", "4"),), 0, 0),
    "sed": ToolForm((("-n",),), 2, 2),
    "shasum": ToolForm((("-a", "256"),), 1, 1),
    "tee": ToolForm(NO_OPTION, 1, 1),
}
PARSE_FAILURES = re.compile(
    "|".join(
        (
            "Unknown options",
            "following arguments are required",
            "[Ii]nvalid choice",
            "usage:",
            "Parameter validation failed",
            "Error parsing parameter",
            "Invalid JSON",
            "Invalid value",
            "Unexpected argument",
            "Too many command line",
            "expected one argument",
            "unrecognized arguments",
            "Unknown output type",
            "SyntaxError",
            "Invalid type",
            "Invalid length",
        )
    )
)
PARSE_PASSED = re.compile("NoCredentials|Unable to locate credentials|could not be found|does not exist|No outputs found|Warning: No outputs")
Wrapper = Callable[[list[str]], tuple[int, str]]


def environment(folder: Path) -> dict[str, str]:
    base = {key: value for key, value in os.environ.items() if not key.startswith(("AWS_", "TF_"))}
    return base | {
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_PAGER": "",
        "HOME": str(folder),
        "CHECKPOINT_DISABLE": "1",
    }


def parse_only(module: str, arguments: list[str]) -> tuple[int, str]:
    """Run a module's ``__main__`` until its ``argparse`` parser returns, then stop. A parse error ends the run with exit 2 and its message."""

    class Parsed(Exception):
        pass

    real = argparse.ArgumentParser.parse_known_args
    depth = [0]

    def stop(self: argparse.ArgumentParser, args: Any = None, namespace: Any = None) -> Any:
        """The outermost parse runs fully and then stops the program. The parse of a sub-command inside it returns as usual."""
        depth[0] += 1
        try:
            result = real(self, args, namespace)
        finally:
            depth[0] -= 1
        if depth[0] == 0:
            if result[1]:
                self.error(f"unrecognized arguments: {' '.join(result[1])}")
            raise Parsed
        return result

    err = io.StringIO()
    old_argv, old_env = sys.argv, dict(os.environ)
    sys.argv = [module, *arguments]
    try:
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()), _patched(argparse.ArgumentParser, "parse_known_args", stop):
            try:
                runpy.run_module(module, run_name="__main__", alter_sys=False)
            except Parsed:
                return 0, ""
            except ImportError as error:
                return 1, f"the module cannot be started: {error}"
            except SystemExit as stopped:
                return stopped.code if isinstance(stopped.code, int) else 2, err.getvalue()
        return 0, ""
    finally:
        sys.argv = old_argv
        os.environ.clear()
        os.environ.update(old_env)


@contextlib.contextmanager
def _patched(owner: Any, name: str, replacement: Any) -> Any:
    original = getattr(owner, name)
    setattr(owner, name, replacement)
    try:
        yield
    finally:
        setattr(owner, name, original)


def tool_problems(words: list[str]) -> list[str]:
    """What is wrong with the words of a shell tool command."""
    form = SHELL_TOOLS[words[0]]
    for start in form.starts:
        operands = words[1 + len(start) :]
        known = tuple(words[1 : 1 + len(start)]) == start and not any(word.startswith("-") for word in operands)
        if known and len(operands) >= form.fewest and (form.most is None or len(operands) <= form.most):
            return []
    return [f"{words[0]} is not used in a known form (SHELL_TOOLS lists them)"]


def check_words(words: list[str], folder: Path, wrapper: Wrapper) -> list[str]:
    """What is wrong with one command, given as its exact words. An empty list means its real parser accepted it."""
    if not words:
        return ["the command has no program"]
    program = words[0]
    if program == "aws":
        at = words.index("--profile") if "--profile" in words else len(words)
        if "--region" not in words or not words[at + 1 : at + 2] or words[at + 1].startswith("-"):
            return ["an aws command names its profile and region"]
        stripped = [*words[:at], *words[at + 2 :]]
        result = run_command("aws", stripped[1:], cwd=folder, env=environment(folder), timeout=60)
        return (
            []
            if PARSE_PASSED.search(result.stderr) or (result.returncode == 0 and not PARSE_FAILURES.search(result.stderr))
            else [(result.stderr or result.stdout).strip()[-300:]]
        )
    if program == "terraform":
        directory = next((word.removeprefix("-chdir=") for word in words if word.startswith("-chdir=")), None)
        rest = [word for word in words[1:] if not word.startswith("-chdir=")]
        if directory is None or not (ROOT / directory).is_dir():
            return [f"the stack folder {directory} does not exist"]
        names = set(re.findall(r'^output "([a-z0-9_]+)"', "".join(path.read_text() for path in (ROOT / directory).glob("*.tf")), re.M))
        if rest[:1] == ["output"] and rest[-1] not in names:
            return [f"the stack declares no output {rest[-1]}"]
        empty = folder / "empty_stack"
        empty.mkdir(exist_ok=True)
        result = run_command("terraform", [f"-chdir={empty}", *rest], cwd=folder, env=environment(folder), timeout=60)
        return [] if not PARSE_FAILURES.search(result.stderr) else [result.stderr.strip()[-300:]]
    if program == "bash" and words[1:2] == ["scripts/infrastructure/terraform.sh"]:
        code, message = wrapper(words[2:])
        return [] if code == 0 else [message[-300:]]
    if program in SHELL_TOOLS:
        return tool_problems(words)
    if program.endswith("python") and words[1:2] == ["-m"]:
        if len(words) == 2:
            return ["python -m names no module"]
        code, message = parse_only(words[2], words[3:])
        return [] if code == 0 else [message.strip()[-300:] or f"exit {code}"]
    return [f"no parser is known for {program}"]
