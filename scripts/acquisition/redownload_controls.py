"""Opt-in durable request and byte controls for fresh redownloads; ordinary collectors stay opt-out."""

import fcntl
import hashlib
import http.client
import json
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from scripts.acquisition import rate_limit
from scripts.acquisition.source_registry import require


class Pause(ValueError):
    """A rate/quota limit needs a recorded source resume before another attempt."""


class BudgetExceeded(ValueError):
    """An exhausted durable attempt/byte budget cannot be reset by restarting."""


def validate_path(path: Path, root: Path) -> None:
    """Refuse traversal and symlinks before any harness-owned write."""
    path, root = path.absolute(), root.absolute()
    if ".." in path.parts or not path.is_relative_to(root):
        raise ValueError("Write outside the redownload state root")
    if any(item.is_symlink() for item in [path, *path.parents] if item.is_relative_to(root)):
        raise ValueError("Symlink in redownload staging path")


def record(path: Path, value: dict) -> None:
    """Control records are append-only, fsynced and intentionally outside their own byte accounting."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, sort_keys=True)
        handle.flush()
        import os

        os.fsync(handle.fileno())


def charged(root: Path) -> int:
    """Unsettled allocations remain fully charged after a crash."""
    total = 0
    for path in sorted((root / ".budgets").glob("*.json")):
        if path.name.endswith(".settled.json"):
            continue
        item = json.loads(path.read_text())
        settled = path.with_name(path.stem + ".settled.json")
        total += json.loads(settled.read_text())["bytes"] if settled.exists() else item["bytes"]
    return total


@dataclass
class Boundary:
    """One queue unit's persistent boundaries, active only while its handler runs."""

    root: Path
    base: Path
    identity: str
    byte_cap: int
    used: int | None = None
    sequence: int | None = field(default=None, init=False)

    def attempt(self, key: str) -> None:
        path = self.root / ".attempts" / self.identity / hashlib.sha256(key.encode()).hexdigest()
        validate_path(path, self.root)
        count = len(list(path.glob("*.json")))
        if count >= 2:
            raise BudgetExceeded("Attempt budget exhausted")
        record(path / f"{count + 1:03}.json", {"reserved_at_utc": datetime.now(UTC).isoformat()})

    def allocate(self, size: int, kind: str) -> Path:
        if self.used is None:
            self.used = charged(self.root)
        if size < 0 or self.used + size > self.byte_cap:
            raise BudgetExceeded("Byte cap would be exceeded")
        self.root.mkdir(parents=True, exist_ok=True)
        if shutil.disk_usage(self.root).free <= size + 2**30:
            raise BudgetExceeded("Not enough free disk space")
        folder = self.root / ".budgets"
        validate_path(folder, self.root)
        if self.sequence is None:
            self.sequence = max((int(path.stem) for path in folder.glob("*.json") if not path.name.endswith(".settled.json")), default=0)
        self.sequence += 1
        path = folder / f"{self.sequence:09}.json"
        record(path, {"bytes": size, "kind": kind, "unit": self.identity})
        self.used += size
        return path

    def read(self, response: Any, size: int) -> bytes:
        if self.used is None:
            self.used = charged(self.root)
        available = self.byte_cap - self.used
        if available <= 0:
            raise BudgetExceeded("Byte cap would be exceeded")
        size = min(size, available)
        reservation = self.allocate(size, "received_bytes")
        # On any interrupted read the full reservation remains charged, including unknown partial bytes.
        body = response.read(size)
        if len(body) > size:
            raise BudgetExceeded("Response exceeded its reserved read")
        record(reservation.with_name(reservation.stem + ".settled.json"), {"bytes": len(body)})
        self.used -= size - len(body)
        return body


CURRENT: ContextVar[Boundary | None] = ContextVar("redownload_boundary", default=None)


@contextmanager
def active(boundary: Boundary) -> Iterator[None]:
    token = CURRENT.set(boundary)
    try:
        yield
    finally:
        CURRENT.reset(token)


def begin(key: str) -> None:
    if (boundary := CURRENT.get()) is not None:
        boundary.attempt(key)


def response_status(response: Any) -> None:
    if CURRENT.get() is not None and response.status == 429:
        seconds, _form = rate_limit.named_wait(rate_limit.retry_after(response) or "", datetime.now(UTC)) or (0, "")
        delay = min(seconds, 86400)
        raise Pause(f"publisher_rate_limit; retry_after_seconds={delay}")


def read(response: Any, size: int) -> bytes:
    boundary = CURRENT.get()
    return boundary.read(response, size) if boundary is not None else response.read(size)


def header_values(response: Any, field: str) -> list[str]:
    """The value of every header FIELD (in lower case) of RESPONSE, in their order and without the white space around it, which is no part of a value."""
    return [value.strip(" \t") for name, value in rate_limit.headers_of(response).items() if name.lower() == field]


def list_members(response: Any, field: str) -> list[str]:
    """The members of every header FIELD of RESPONSE, in lower case. Only for a field whose comma separates the members of a list: Content-Encoding and
    Content-Length (RFC 9110, sections 8.4 and 8.6) and Transfer-Encoding (RFC 9112, section 6.1)."""
    return [member.strip(" \t").lower() for value in header_values(response, field) for member in value.split(",")]


def is_partial(response: Any) -> bool:
    """Whether RESPONSE holds only a part of the data. No request here has a Range header, so a right reply has neither status 206 (RFC 9110, section 15.3.7)
    nor a Content-Range field, which has a meaning with status 206 and 416 only (section 14.4). An empty field counts too."""
    return getattr(response, "status", None) == 206 or bool(header_values(response, "content-range"))


def chunks_removed(response: Any) -> bool:
    """Whether ``http.client`` took the chunks off the body of RESPONSE. It looks at the first Transfer-Encoding field only, so all of them are judged here: a
    coding that is left on the body is refused, because the body then holds more than the data, whatever its length says."""
    chunked = bool(getattr(response, "chunked", False))
    codings = list_members(response, "transfer-encoding")
    require(codings in ([], ["chunked" if chunked else "identity"]), "Reply names a transfer coding that is not read")
    return chunked


def declared_length(response: Any) -> int | None:
    """The body length that RESPONSE declares, or None when it declares none. The header fields are read, because ``http.client`` keeps only the first of
    repeated fields and drops a comma list. All values must be the same whole number, of at most 18 digits after its leading zeros. A reply with a transfer
    coding that is left on the body is refused."""
    chunks_removed(response)
    values = [re.fullmatch("0*([0-9]{1,18})", member) for member in list_members(response, "content-length")]
    if not values:
        return None
    lengths = {int(value[1]) if value else None for value in values}
    length = lengths.pop()
    require(length is not None and not lengths, "Reply declares no single whole Content-Length")
    return length


def read_whole(response: Any, size: int) -> bytes:
    """Read at most SIZE bytes and refuse a part of the data and a body that is not as long as its length header says. ``http.client`` returns a body that
    ended early without an error. A chunked body has its own end mark, so its length header says nothing."""
    require(not is_partial(response), "Reply holds only a part of the data")
    declared = None if chunks_removed(response) else declared_length(response)
    body = read(response, size)
    if declared is not None and len(body) < min(declared, size):
        raise http.client.IncompleteRead(body, declared - len(body))
    require(declared is None or len(body) <= declared, "Reply body is longer than its Content-Length")
    return body


def returned(action: Any, *arguments: Any) -> bytes:
    """Injected API requests also consume the real budget, without double-counting a live read."""
    boundary = CURRENT.get()
    before = boundary.sequence if boundary is not None else None
    body = action(*arguments)
    if boundary is not None and boundary.sequence == before:
        boundary.allocate(len(body), "injected_received_bytes")
    return body


def writing(path: Path, size: int) -> None:
    if (boundary := CURRENT.get()) is not None:
        validate_path(path, boundary.root)
        boundary.allocate(size, "persisted_copy_bytes")


@contextmanager
def quota_lock(root: Path, production_base: Path) -> Iterator[list[Path]]:
    """All production BLS collectors share this lock, including old roots and fresh harnesses."""
    boundary = CURRENT.get()
    scope = boundary.base if boundary is not None else production_base if root.is_relative_to(production_base) else root
    folder = scope / "data/redownload_checks" if scope == production_base else scope
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / ".bls_quota.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            # Only BLS ledgers carry batch_id/reserved_at_utc; callers filter the metadata, never raw data.
            yield sorted(set(scope.glob("**/requests/*.json")) | set(root.glob("requests/*.json")))
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def recent(paths: list[Path], now: datetime) -> int:
    total = 0
    for path in paths:
        item = json.loads(path.read_text())
        if "reserved_at_utc" not in item:
            continue
        stamp = datetime.fromisoformat(item["reserved_at_utc"])
        if stamp.tzinfo is None or stamp > now:
            raise ValueError("BLS quota ledger clock changed")
        total += stamp > now - timedelta(hours=24)
    return total
