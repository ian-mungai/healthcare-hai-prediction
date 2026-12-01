"""What the capture processes of one run share through files in the job's scratch folder: host slots and the pauses of a source that is split across processes.

Host slots cap the requests that are open at once to one host. A capped host has N slot files, and a process that sends a request to the host takes one with
``flock`` and keeps it until it has read the response body, so the host never has more than N requests of this run open, whatever the process count. The
kernel drops a lock when its process ends, so a process that dies or is stopped frees its slot. One process sends one request at a time, so it holds at most one
slot, and taking a slot first returns the one it still holds. A wait for a slot ends at the process's deadline with ``SlotTimeout``.

A source that is split across sub-lane processes shares its pauses. A process that pauses the source, or saves its cooldown, writes a hold file under the
source's folder, and each sub-lane looks at that folder before each unit. A hold file is written whole and created once, so a reader sees a whole file or none.
A folder or file that cannot be read counts as a pause, never as permission to send a request. A hold holds a fixed reason code and a resume time, never text
that a publisher sent.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

POLL_SECONDS = 0.05
HOST = re.compile(r"[a-z0-9][a-z0-9.-]*")
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


class SlotTimeout(Exception):
    """No slot of the host was free before the process's deadline."""


class HostSlots:
    """The slots of the capped hosts for one process. ``caps`` gives each capped host its slot count; a host not in it is never held. ``seconds`` is how long a
    wait for a slot may take in all, counted from a call of ``take``."""

    def __init__(self, folder: Path, caps: Mapping[str, int], seconds: float) -> None:
        self.folder, self.caps, self.seconds = folder, dict(caps), seconds
        self.held: int | None = None
        # The number of the take that holds the slot, so a response or a connection that is closed late returns its own slot and never a later one.
        self.generation = 0
        self.taken: dict[str, int] = {}

    def take(self, host: str) -> None:
        """Take a slot of HOST when it is capped: wait for a free one up to the deadline. Any slot this process still holds is returned first."""
        self.release()
        cap = self.caps.get(host.lower())
        if cap is None:
            return
        if HOST.fullmatch(host.lower()) is None:
            raise SlotTimeout
        folder = self.folder / host.lower()
        folder.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + self.seconds
        while True:
            for number in range(cap):
                descriptor = os.open(folder / f"slot_{number}.lock", os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    os.close(descriptor)
                    continue
                except BaseException:
                    os.close(descriptor)
                    raise
                self.held = descriptor
                self.generation += 1
                self.taken[host.lower()] = self.taken.get(host.lower(), 0) + 1
                return
            if time.monotonic() >= deadline:
                raise SlotTimeout
            time.sleep(POLL_SECONDS)

    def release(self, generation: int | None = None) -> None:
        """Return the slot this process holds, if any. With GENERATION, only the slot of that take."""
        if self.held is not None and generation in (None, self.generation):
            descriptor, self.held = self.held, None
            with contextlib.suppress(OSError):
                os.close(descriptor)


def aware_time(text: object) -> datetime | None:
    """The time that TEXT names when it is an ISO time with a zone, else None. Both readers of a resume time (the hold lookup and the record merge) use this
    one rule, so a zone-less value never meets an aware one in a comparison."""
    if not isinstance(text, str):
        return None
    try:
        found = datetime.fromisoformat(text)
    except ValueError:
        return None
    return found if found.tzinfo is not None else None


@dataclass(frozen=True)
class Hold:
    """A pause one process set on a source: its fixed reason code and, for a rate limit, the time the source may be asked again."""

    source: str
    by: str
    reason: str
    resume_at_utc: str | None = None


class Holds:
    """The hold files of the split sources of one run under ``folder``, as one process OWNER sees them."""

    def __init__(self, folder: Path, owner: str) -> None:
        if NAME.fullmatch(owner) is None:
            raise ValueError("The process name is not a file name.")
        self.folder, self.owner = folder, owner

    def folder_of(self, source: str) -> Path:
        if NAME.fullmatch(source) is None:
            raise ValueError("The source is not a folder name.")
        return self.folder / source

    def make(self, source: str, reason: str, resume_at_utc: str | None = None) -> None:
        """Hold SOURCE for every process. A hold this process already made stays as it is. A hold that cannot be written is an error, so no process goes on
        without telling the others."""
        folder = self.folder_of(source)
        folder.mkdir(parents=True, exist_ok=True)
        final = folder / f"{self.owner}.json"
        written = folder / f".{self.owner}.{os.getpid()}.part"
        written.write_text(json.dumps({"source": source, "by": self.owner, "reason": reason, "resume_at_utc": resume_at_utc}, sort_keys=True), encoding="utf-8")
        try:
            os.link(written, final)
        except FileExistsError:
            pass
        finally:
            written.unlink(missing_ok=True)

    def find(self, source: str) -> Hold | None:
        """A hold on SOURCE, or None. The hold with the latest resume time wins, else the first one in name order. A folder or a file that cannot be read, or a
        resume time that is no time, gives a hold with the reason ``hold_unreadable``."""
        folder = self.folder_of(source)
        try:
            if not folder.exists():
                return None
            if not folder.is_dir():
                return Hold(source, "unknown", "hold_unreadable")
            names = sorted(path for path in folder.iterdir() if path.suffix == ".json")
        except OSError:
            return Hold(source, "unknown", "hold_unreadable")
        found: list[Hold] = []
        for path in names:
            try:
                item = json.loads(path.read_text(encoding="utf-8"))
                resume = item.get("resume_at_utc") if isinstance(item, dict) else None
                if not isinstance(item, dict) or (resume is not None and aware_time(resume) is None):
                    raise ValueError("A hold is no object or its resume time is no aware time.")
                found.append(Hold(source, str(item["by"]), str(item["reason"]), resume))
            except (OSError, ValueError, KeyError, TypeError):
                found.append(Hold(source, path.stem, "hold_unreadable"))
        if not found:
            return None
        timed = [hold for hold in found if hold.resume_at_utc]
        return max(timed, key=lambda hold: aware_time(hold.resume_at_utc) or datetime.min.replace(tzinfo=UTC), default=found[0])
