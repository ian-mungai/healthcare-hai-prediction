"""The two protections every secret call with the AWS SDK uses: no DEBUG log record while any read or write runs, and no request after a deadline.

The SDK logs the body of each response at DEBUG, and the body of a Secrets Manager or Parameter Store read holds the decrypted value. A caller that reads a
secret value wraps the call in ``quiet_sdk_logs``. The switch is global to the process, so a record from another thread during a read is lost too.

Reads may overlap, in threads or nested. One lock and one count guard the switch: the first reader to enter saves the current threshold and raises it, and the
last reader to leave restores the saved one. A reader that leaves early therefore never switches logging back on under a reader that is still inside.

``request_deadline`` is the SDK-boundary half of a time budget. A caller that runs an SDK call in a thread it may abandon at a deadline marks that thread with
the deadline. The gate that ``guard_client`` puts on a client then refuses every request that the marked thread would send after the deadline, so a retry that
botocore makes after an abandoned call (for example after a throttling reply) never reaches the service. Other threads of the same client are not affected.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from botocore.exceptions import BotoCoreError


class _Switch:
    """The count of readers inside the guard and the threshold that the first of them found."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.inside = 0
        self.saved = logging.NOTSET


_SWITCH = _Switch()


@contextmanager
def quiet_sdk_logs() -> Iterator[None]:
    """Switch off DEBUG logging until the last reader inside this guard has left, then restore the threshold the first reader found."""
    with _SWITCH.lock:
        if _SWITCH.inside == 0:
            _SWITCH.saved = logging.root.manager.disable
            logging.disable(max(_SWITCH.saved, logging.DEBUG))
        _SWITCH.inside += 1
    try:
        yield
    finally:
        with _SWITCH.lock:
            _SWITCH.inside -= 1
            if _SWITCH.inside == 0:
                logging.disable(_SWITCH.saved)


class DeadlineReached(BotoCoreError):
    """A request was refused because the deadline of its call had passed. botocore does not retry this error."""

    fmt = "no request is sent after the deadline of its call"


_DEADLINE = threading.local()
GATE_ID = "request_deadline_gate"


def refuse_after_deadline(**_: Any) -> None:
    """The ``before-send`` handler: refuse the request of a thread whose marked deadline has passed."""
    end = getattr(_DEADLINE, "end", None)
    if end is not None and time.monotonic() >= end:
        raise DeadlineReached()


def guard_client(client: Any) -> None:
    """Put the gate on a botocore client once; a client without an event emitter (a test fake) is left as it is."""
    events = getattr(getattr(client, "meta", None), "events", None)
    if events is not None:
        events.register("before-send", refuse_after_deadline, unique_id=GATE_ID)


@contextmanager
def request_deadline(end: float) -> Iterator[None]:
    """Mark the current thread with a monotonic deadline; its requests after ``end`` are refused by a guarded client, retries included."""
    previous = getattr(_DEADLINE, "end", None)
    _DEADLINE.end = end if previous is None else min(previous, end)
    try:
        yield
    finally:
        _DEADLINE.end = previous
