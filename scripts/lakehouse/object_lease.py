"""A lease held in one S3 object that only conditional writes change: the lock of the catalog setup per principal and the publish lock per layer.

The object is created with ``IfNoneMatch="*"`` while it is absent. A lease whose expiry has passed, or that was released, is replaced only with ``IfMatch`` on
the version that was read, so of two runs that read the same expired lease one wins. Release writes the expiry as zero at the version this run holds; the
object is never deleted, because a delete has no version condition on a general-purpose bucket. The caller sets the expiry so that a holder whose lease has
expired can no longer change anything, and the store bounds each call (``catalog_setup_state.CatalogState`` is the store of both users).

The document holds the caller's fields (a run ID, a layer, a role), a random token and the expiry as epoch seconds and as UTC text. It never holds a secret.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

Clock = Callable[[], float]


class Store(Protocol):
    """The conditional object writes a lease needs; each returns the new version, or None when the condition refused the write."""

    def create(self, key: str, document: dict[str, Any]) -> str | None: ...

    def read(self, key: str) -> tuple[dict[str, Any], str] | None: ...

    def replace(self, key: str, document: dict[str, Any], version: str, *, window: Any = None) -> str | None: ...


class StoreError(RuntimeError):
    """A store call failed or got no answer. The exceptions of a store derive from it, so a lease can tell them from an exception of its caller, such as
    the alarm of a task deadline."""


class LeaseBusy(Exception):
    """Another holder kept the lease for the whole wait. ``holder`` is its document as last read, or None when it could not be read."""

    def __init__(self, holder: dict[str, Any] | None) -> None:
        super().__init__("the lease is held")
        self.holder = holder


@dataclass(frozen=True)
class Held:
    """The lease this run holds: its key, its token and the version of the object this run wrote."""

    key: str
    token: str
    version: str
    document: dict[str, Any]


def utc(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def acquire(
    store: Store,
    key: str,
    fields: dict[str, Any],
    *,
    expiry: Clock,
    wait: float,
    clock: Clock,
    sleep: Callable[[float], None],
    poll: float,
    pause: float,
    seen: list[dict[str, Any] | None] | None = None,
) -> Held:
    """Take the lease at ``key``, waiting at most ``wait`` seconds of ``clock`` for a holder; ``expiry()`` is the absolute expiry of each attempt.

    A held lease is polled every ``poll`` seconds. An expired one is taken over at the exact version read. A takeover that another run's conditional write
    beat is tried again after ``pause`` seconds, as often as the wait allows: that run may release the lease at once, and a fixed number of tries would
    leave this run waiting on a free lease. The wait bounds every pause and poll; the store bounds each call. At the end of the wait ``LeaseBusy`` names the
    holder last read. A lost takeover reads the lease again, in what is left of the store's window, so the refusal names the winner and not the expired
    holder whose version it replaced; a store failure of that read leaves the holder unknown and does not end the attempt. ``seen``, when given, collects every
    lease document read, so a caller whose store call ends at its deadline can still name it; a lost takeover adds None first, because until the winner is
    read the holder is unknown.

    A refused write can be this run's own: the first try landed, its answer was lost and the client's second try met the lease it had written. So the token
    is one for the whole call, and a lease that carries it is this run's lease, at the version read."""
    token = secrets.token_hex(16)
    end = clock() + wait
    while True:
        expires = expiry()
        mine = {**fields, "token": token, "expires_at": expires, "expires_utc": utc(expires)}
        version = store.create(key, mine)
        if version is not None:
            return Held(key, token, version, mine)
        found = store.read(key)
        if found is not None and found[0].get("token") == token:
            return Held(key, token, found[1], found[0])
        if found is not None and seen is not None:
            seen.append(found[0])
        delay = poll
        if found is not None and found[0].get("expires_at", float("inf")) <= clock():
            version = store.replace(key, mine, found[1])
            if version is not None:
                return Held(key, token, version, mine)
            delay = pause
            if seen is not None:
                seen.append(None)
            try:
                found = store.read(key)
            except StoreError:
                found = None
            if found is not None and found[0].get("token") == token:
                return Held(key, token, found[1], found[0])
            if found is not None and seen is not None:
                seen.append(found[0])
        if clock() < end:
            sleep(min(delay, max(end - clock(), 0.0)))
        if clock() >= end:
            raise LeaseBusy(None if found is None else found[0])


def holds(store: Store, held: Held) -> tuple[bool, dict[str, Any] | None]:
    """Whether the object still carries this run's token, and the document read (None when the object is gone)."""
    found = store.read(held.key)
    return (found is not None and found[0].get("token") == held.token), (None if found is None else found[0])


def release(store: Store, held: Held, *, window: Any = None) -> bool:
    """Write the expiry as zero at the version this run holds. False when another run has replaced the lease since; the caller decides what a store error
    means, because a lease that cannot be released still expires by itself."""
    return store.replace(held.key, {"token": held.token, "expires_at": 0, "released": True}, held.version, window=window) is not None
