"""Keep offline policy workspaces, and start no new work, when the launcher cannot confirm a stop."""

from __future__ import annotations

import atexit
import contextlib
import functools
import os
import shutil
import stat
import tempfile
import threading
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from scripts import process
from scripts.process import STOP_RECORD_VARIABLE, UNCONFIRMED_EXIT_STATUS, LaunchCancelled, LaunchesNotStopped, ProcessGroupSurvived

STOP_UNCONFIRMED = (LaunchesNotStopped, ProcessGroupSurvived)


@contextmanager
def cleanup_if_confirmed(cleanup: Callable[[], object], kept: Path) -> Iterator[None]:
    """Run ``cleanup`` when the block ends, unless it ends with an unconfirmed stop: the files then stay and the error names ``kept``."""
    retain = False
    try:
        yield
    except STOP_UNCONFIRMED as error:
        retain = True
        error.add_note(f"Stop unconfirmed. Retained policy workspace at {kept}")
        raise
    finally:
        if not retain:
            cleanup()


@contextmanager
def temporary_workspace(prefix: str, parent: Path | None = None) -> Iterator[Path]:
    """Report the path on the original exception so each enclosing workspace can also retain its files."""
    root = Path(tempfile.mkdtemp(prefix=prefix, dir=parent)).resolve()
    with cleanup_if_confirmed(functools.partial(shutil.rmtree, root), root):
        yield root


def process_workspace(prefix: str) -> Path:
    """A folder that lasts as long as the process and stays when the process ends with an unconfirmed stop on record."""
    root = Path(tempfile.mkdtemp(prefix=prefix)).resolve()
    atexit.register(remove_if_confirmed, root)
    return root


def remove_if_confirmed(root: Path) -> None:
    if any(pid == os.getpid() for pid, _text in process.UNCONFIRMED):
        os.write(2, f"Stop unconfirmed. Retained policy workspace at {root}\n".encode())
        return
    shutil.rmtree(root, ignore_errors=True)


@dataclass(frozen=True)
class StopRecord:
    """The stop record of one child: its file, and the environment setting and the descriptor that the launch of the child takes."""

    path: Path
    environment: dict[str, str]
    pass_fds: tuple[int, ...]


@contextmanager
def stop_record(folder: Path) -> Iterator[StopRecord]:
    """Create the stop record file of one child in ``folder`` and hold it open for the launch; a record that stays empty is removed afterwards.

    The file is new: something at its path already (a symlink or a FIFO included) is refused with ``FileExistsError`` and left as it is.
    """
    path = folder.resolve() / f"stop_record_{uuid.uuid4().hex}"
    descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        yield StopRecord(path, {STOP_RECORD_VARIABLE: str(descriptor)}, (descriptor,))
    finally:
        os.close(descriptor)
        with contextlib.suppress(OSError):
            if path.lstat().st_size == 0:
                path.unlink()


def require_confirmed_stop(status: int | None, record: Path, what: str) -> None:
    """Raise when a child that uses the launcher wrote a stop to its ``record`` and either ended with its unconfirmed stop status or was stopped at its
    deadline (``status`` None); this process records the stop and ends with that status too. Without a record the status, or the deadline, is an ordinary
    failure of the child, whatever its output says.
    """
    if status not in (None, UNCONFIRMED_EXIT_STATUS):
        return
    try:
        found = record.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(found.st_mode) or found.st_size == 0:
        return
    end = "was stopped at its deadline" if status is None else f"exited with {status}"
    text = f"{what} {end} after it recorded a stop, so a stop inside it is not confirmed"
    process.note_unconfirmed(text)
    raise LaunchesNotStopped(text)


def until_unconfirmed[T, R](job: Callable[[T], R]) -> Callable[[T], R]:
    """A pool job that no worker starts after one of these jobs ended with an unconfirmed stop."""
    stopped = threading.Event()

    def run(item: T) -> R:
        if stopped.is_set():
            raise LaunchCancelled("not started: the stop of an earlier job is not confirmed")
        try:
            return job(item)
        except STOP_UNCONFIRMED:
            stopped.set()
            raise

    return run
