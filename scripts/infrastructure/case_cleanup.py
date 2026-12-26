"""The cleanup of a test block and the end of a test run, in one form: every step runs on every path, a step that failed fails the case on every path and an
interrupt always ends the run.

A test that holds a server, another process, a thread or a folder registers the end of each one with its start (``cleaned_up``). One step holds one operation
that can fail: ``launched`` starts a process and registers its signal, the wait for its end and the stop of its session as steps of their own, and
``work_folder`` is a folder whose removal is a step. Both hold an interrupt signal from the start until the steps are registered, and a thread registers its
end before it starts. When a step failed, the block ends with ``CleanupFailed``, whether it passed or raised, and with ``Interrupted`` when the block or its
cleanup was interrupted. Both keep the error of the block and each failed step apart. Neither is an ``Exception``, so a case that takes a refusal it expects
with ``except Exception`` cannot take a failed cleanup for it. Only the runner of the cases takes a ``CleanupFailed``, and ``failed_checks`` gives it one
failed check for each entry. Nothing takes an interrupt but ``exit_code``, the last thing a run does: it prints the entries and ends the run. A case that runs
a program with cleanup steps of its own and expects a refusal reads it with ``refused``.
"""

from __future__ import annotations

import re
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

from scripts.process import LaunchesNotStopped, interrupts_deferred, stop_launch

Register = Callable[[str, Callable[[], object]], None]
# An entry of a report keeps this many characters of the text of one error.
LIMIT = 300
# The exit code of a run that an interrupt ended, as a shell reports it.
INTERRUPTED = 130


class CleanupFailed(BaseException):
    """At least one cleanup step of a block failed. ``first`` is the error that the block raised, or None when it passed, and ``failed`` holds each failed
    step with its error, in the order of the steps."""

    def __init__(self, first: BaseException | None, failed: list[tuple[str, BaseException]]) -> None:
        super().__init__(first, failed)
        self.first, self.failed = first, failed


class Interrupted(KeyboardInterrupt):
    """A block with a failed cleanup step was interrupted, or its cleanup was. It holds what ``CleanupFailed`` holds and it is an interrupt, so no runner of
    cases takes it for the result of a case."""

    def __init__(self, first: BaseException | None, failed: list[tuple[str, BaseException]]) -> None:
        super().__init__(first, failed)
        self.first, self.failed = first, failed


@contextmanager
def cleaned_up() -> Iterator[Register]:
    """Give the block a function that registers a named cleanup step. When the block ends, every step runs once in the order of its registration, whatever
    the block or an earlier step raised. An interrupt signal is held while the steps run, so it cuts no step short, and one that comes before the hold lets
    the steps go on where they were. A step that failed ends the block with ``CleanupFailed``, and with ``Interrupted`` when the block or its cleanup was
    interrupted."""
    steps: list[tuple[str, Callable[[], object]]] = []
    failed: list[tuple[str, BaseException]] = []
    first: BaseException | None = None
    left, held = iter(steps), False
    try:
        yield lambda name, step: steps.append((name, step))
    except BaseException as error:
        first = error
    while True:
        try:
            with interrupts_deferred():
                for name, step in left:
                    try:
                        step()
                    except BaseException as error:
                        failed.append((name, error))
            break
        except KeyboardInterrupt:
            held = True
    if failed or held:
        interrupted = held or any(isinstance(error, KeyboardInterrupt) for error in (first, *(error for _, error in failed)))
        raise (Interrupted if interrupted else CleanupFailed)(first, failed) from first
    if first is not None:
        raise first


def launched(at_end: Register, name: str, launch: Callable[[], Any], seconds: float | None = None, signal_number: int | None = None) -> Any:
    """Start a process that leads its own session with ``launch`` and register its end, one operation to a step; an interrupt signal is held from the start
    until the steps are registered. With ``signal_number``, the signal that asks the process to end. With ``seconds``, the wait for its end and its output
    within that time. Then, always, the stop of whatever is left of its session, which fails when the stop is not confirmed. Returns the process."""
    with interrupts_deferred():
        process = launch()

        def stop() -> None:
            if outcome := stop_launch(process.pid, process, session=True):
                raise LaunchesNotStopped(f"{name} ({process.pid}) could not be stopped: {outcome.describe()}", outcome.survivors)

        if signal_number is not None:
            at_end(f"the signal to {name}", partial(process.send_signal, signal_number))
        if seconds is not None:
            at_end(f"the own end of {name}", partial(process.communicate, timeout=seconds))
        at_end(f"the stop of {name}", stop)
    return process


@contextmanager
def work_folder(prefix: str) -> Iterator[Path]:
    """A new temporary folder for the block. Its removal is a cleanup step, so a removal that fails does not replace the error of the block. An interrupt
    signal is held from the making of the folder until that step is registered."""
    with cleaned_up() as at_end:
        with interrupts_deferred():
            folder = Path(tempfile.mkdtemp(prefix=prefix))
            at_end(f"the removal of {folder}", partial(shutil.rmtree, folder))
        yield folder


def entries(error: BaseException) -> list[str]:
    """The entries of an error for a report, each on one line and each cut at ``LIMIT`` characters of its own: the error, or for a block that ended with
    failed cleanup steps the entries of the error of the block, then those of each failed step after its name."""
    if not isinstance(error, CleanupFailed | Interrupted):
        return [" ".join(f"{type(error).__name__}: {error}".split())[:LIMIT]]
    found = entries(error.first) if error.first is not None else []
    return found + [f"cleanup step failed, {name}: {entry}" for name, failure in error.failed for entry in entries(failure)]


def failed_checks(error: BaseException, shown: Callable[[str], str] = str) -> dict[str, bool]:
    """The result of a case that ended with ``error``: one failed check for each of its entries, numbered when there are several, so that no entry replaces
    another. ``shown`` changes each entry after its cut, for a runner that takes values out of its report."""
    lines = [shown(entry) for entry in entries(error)]
    return {f"the case ended with {line}{f' ({number} of {len(lines)})' if len(lines) > 1 else ''}": False for number, line in enumerate(lines, 1)}


def refused(code: int, output: str, expected: int, line: str) -> bool:
    """Whether a program ended with the refusal that a case expects: exactly the exit code ``expected``, and a last line of ``output`` that is ``line``, a
    regular expression for the whole line. It is for a program that has cleanup steps of its own, because only there can a failed step stand behind an
    expected refusal: such a program prints its failed steps after its refusal, so it does not pass."""
    return code == expected and re.fullmatch(line, (output.splitlines() or [""])[-1]) is not None


def exit_code(main: Callable[[], int], shown: Callable[[str], str] = str) -> int:
    """Run ``main``, the whole run of a runner, and return its exit code. An interrupt, or a failed cleanup that no runner of cases took, ends the run here:
    each of its entries is printed on a line of its own, changed by ``shown`` after its cut, and no other text of the error is. The exit code is then that of
    an interrupt, or 1."""
    try:
        return main()
    except (KeyboardInterrupt, CleanupFailed) as error:
        sys.stderr.write("".join(f"{shown(entry)}\n" for entry in entries(error)))
        return INTERRUPTED if isinstance(error, KeyboardInterrupt) else 1
