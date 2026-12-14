"""The strict reader of an HTTP reply's Date header, shared by the host's Airflow API client and the live fault verifier."""

from __future__ import annotations

import email.utils
import re
from datetime import UTC, datetime

# The Date header of an HTTP reply (RFC 9110, IMF-fixdate: always GMT); uvicorn sends it as email.utils.formatdate(usegmt=True) (uvicorn 0.54.0, server.py:255)
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
HTTP_DATE = re.compile(
    r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), ([0-9]{2}) (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) ([0-9]{4}) ([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT"
)
FIRST_YEAR = 1970  # a server clock that reads before the Unix epoch is no clock this client trusts


def http_date(text: object) -> datetime | None:
    """The time of a Date header's text, or None. Only the one form of RFC 9110's IMF-fixdate reads (ASCII digits, the three-letter weekday and month, GMT),
    and only when the time it names formats back to exactly that text: a weekday that conflicts with the date, a day that no month has and a leap second
    are refused, and so is a year before 1970 (a two-digit or four-digit year of the first century is never read as another year)."""
    found = HTTP_DATE.fullmatch(text) if isinstance(text, str) else None
    if found is None:
        return None
    day, month, year, hour, minute, second = found.groups()
    try:
        moment = datetime(int(year), MONTHS.index(month) + 1, int(day), int(hour), int(minute), int(second), tzinfo=UTC)
    except ValueError:
        return None
    return moment if moment.year >= FIRST_YEAR and email.utils.format_datetime(moment, usegmt=True) == text else None
