"""A publisher's HTTP 429 answer as one typed outcome, for each transport that stops at it instead of retrying.

The outcome carries the publisher's Retry-After header as the short printable text it sent, or none. It is not a ValueError, so a batch loop that holds a
ValueError and goes on to its next request never swallows it. The capture run turns the text into a delay and a stored per-source cooldown
(``source_cooldown``). The clock is read here only to compare the fields of one answer; nothing here reads storage.
"""

import re
from datetime import UTC, datetime
from email.message import Message
from email.utils import format_datetime, parsedate_to_datetime
from math import ceil
from typing import Any

HEADER_LIMIT = 64


class RateLimited(Exception):
    """The publisher answered 429. ``retry_after`` is its Retry-After header text, at most HEADER_LIMIT printable ASCII characters, or None."""

    def __init__(self, retry_after: str | None = None) -> None:
        super().__init__("Publisher rate limit")
        self.retry_after = retry_after


def whole_seconds(value: str) -> int | None:
    """The wait time in seconds that the Retry-After text VALUE names, or None when it is not 1 to 10 ASCII digits."""
    return int(value) if re.fullmatch("[0-9]{1,10}", value) else None


def fits(text: str) -> bool:
    """Whether one Retry-After field is printable ASCII text of 1 to HEADER_LIMIT characters."""
    return 0 < len(text) <= HEADER_LIMIT and text.isascii() and text.isprintable()


def named_wait(text: str, now: datetime) -> tuple[int, str] | None:
    """The wait in whole seconds that one Retry-After field names, with its form, ``seconds`` or ``http_date``, or None when it cannot be read. A date in the
    past means no wait. A date in the future rounds up to a whole second, so the wait is never shortened. NOW must be timezone aware. The date reader also
    takes a part of a text for a date, so a date counts only when the whole field is the text that a sender writes for its time (RFC 9110, section 5.6.7)."""
    if not fits(text):
        return None
    if (seconds := whole_seconds(text)) is not None:
        return seconds, "seconds"
    try:
        when = parsedate_to_datetime(text)
        whole = format_datetime(when, usegmt=True) == text
    except (ValueError, TypeError, IndexError, OverflowError):
        return None
    return (max(0, ceil((when - now).total_seconds())), "http_date") if whole else None


def retry_after(response: Any) -> str | None:
    """The Retry-After field of RESPONSE that names the longest wait from this moment, or None when it has no such field. A field that cannot be read is
    returned only when none can. The field is no list (RFC 9110, section 10.2.3): the comma in it belongs to a date."""
    from scripts.acquisition import redownload_controls as controls

    now = datetime.now(UTC)
    return max(controls.header_values(response, "retry-after"), key=lambda field: named_wait(field, now) or (-1, ""), default=None)


def from_header(text: str | None) -> RateLimited:
    """The typed outcome of a 429 whose Retry-After header is TEXT: kept when it is short printable ASCII text, else none. The header is never logged here."""
    return RateLimited(text if text is not None and fits(text) else None)


def headers_of(response: Any) -> Any:
    """The header set of a reply. A reply without a header set is read as a reply with no headers."""
    headers = getattr(response, "headers", None)
    return Message() if headers is None else headers


def from_response(response: Any) -> RateLimited:
    """The typed outcome of a 429 response, from its Retry-After headers."""
    return from_header(retry_after(response))
