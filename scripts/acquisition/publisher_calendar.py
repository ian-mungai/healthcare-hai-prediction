"""Which sources are behind their publisher's calendar: the publisher should have released a newer period than the last one that the plan or queue holds.

The reviewed table ``config/acquisition/publisher_calendar.json`` holds a row for each source with a plan or a queue unit: how long its periods are, how many
days after the end of a period the publisher usually releases it (a negative number when it releases before the end) and where that is stated. The last
planned period is never in the table: a row says where to read it, in the plan files or in the queue. A source with no calendar has a reason instead. A
table that leaves out a source or names one twice is refused, so a source is never missing from the answer without a word. The module reads tracked files
only and makes no request, so it cannot know that a release happened: a publisher that is late is named too.
"""

from __future__ import annotations

import calendar
import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

FOLDER = Path("config/acquisition")
TABLE = FOLDER / "publisher_calendar.json"
QUEUE = FOLDER / "baseline_run/queue.json"
SPECS = FOLDER / "baseline_run/capture_specs.json"
PLANS = "*_plan*.json"
# A two-digit year of a file name from this number on belongs to the 1900s.
CENTURY = 80


class CalendarError(ValueError):
    """The calendar table, a plan or the queue does not give the period of a source."""


@dataclass(frozen=True)
class Behind:
    """A source whose publisher should have released a newer period: the last planned one, the newest one due by now, the day the first
    one was due and the publisher's page."""

    source_id: str
    title: str
    last_planned: str
    expected: str
    since: date
    page: str


@dataclass(frozen=True)
class Standing:
    """The sources behind their calendar and the sources without one, each in the order of the table."""

    behind: tuple[Behind, ...]
    no_calendar: tuple[Mapping[str, str], ...]


def month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def period_end(kind: str, parts: Mapping[str, int]) -> date:
    """The last day of a period. A release has no length, so its day is its own. The federal fiscal year ends on September 30 of the year in its name."""
    year = parts["year"] if parts["year"] > 99 else parts["year"] + (1900 if parts["year"] >= CENTURY else 2000)
    if kind == "calendar_year":
        return date(year, 12, 31)
    if kind == "fiscal_year":
        return date(year, 9, 30)
    if kind == "quarter":
        return month_end(year, 3 * (parts["quarter"] if "quarter" in parts else (parts["month"] + 2) // 3))
    if kind == "month":
        return month_end(year, parts["month"])
    if kind == "release":
        return date(year, parts["month"], parts["day"])
    raise CalendarError(f"The period kind {kind} is not known.")


def later(kind: str, end: date, months: int) -> date:
    """The end of the period that ends ``months`` after another one: a month end stays a month end, and a release keeps its day where the month has it."""
    index = end.year * 12 + end.month - 1 + months
    last = month_end(index // 12, index % 12 + 1)
    return last.replace(day=min(end.day, last.day)) if kind == "release" else last


def day_text(day: date) -> str:
    return f"{day:%b} {day.day} {day.year}"


def period_text(kind: str, end: date) -> str:
    """The name of a period as the owner reads it."""
    if kind == "release":
        return f"the release of {day_text(end)}"
    return {"month": f"{end:%b %Y}", "quarter": f"{end.year} Q{end.month // 3}", "fiscal_year": f"fiscal year {end.year}"}.get(kind, str(end.year))


def read_json(root: Path, path: Path) -> Any:
    """A tracked file. A path that leads out of the folder of the plans under the code root, by its name or by a link, is refused before it is read."""
    resolved = (root / path).resolve()
    if not resolved.is_relative_to(root.resolve() / FOLDER):
        raise CalendarError(f"The file {path} is not in {FOLDER} of the code.")
    return json.loads(resolved.read_text(encoding="utf-8"))


def plan_sources(root: Path) -> Iterator[str]:
    """The sources that the plan files name: one for the file, a list for the file or one for each planned file."""
    for path in sorted((root / FOLDER).glob(PLANS)):
        plan = read_json(root, FOLDER / path.name)
        yield from plan.get("source_ids", [])
        yield from (item["source_id"] for item in [plan, *plan.get("files", [])] if "source_id" in item)


def check_sources(rows: Sequence[Mapping[str, Any]], planned: Iterable[str]) -> None:
    """Refuse a table that does not hold one row for each planned source and no other row."""
    named, expected = Counter(row["source_id"] for row in rows), Counter(set(planned))
    missing, extra = sorted(expected - named), sorted(named - expected)
    if not rows or missing or extra:
        found = f"missing: {', '.join(missing) or 'none'}; twice or not planned: {', '.join(extra) or 'none'}"
        raise CalendarError(f"The release calendar does not name every source of the plans exactly once ({found}).")


def plan_parts(root: Path, place: Mapping[str, Any]) -> Iterator[dict[str, int]]:
    """The periods of every entry of the plan files, whatever cohort it belongs to. A list of years counts with its last one."""
    for name in place["plans"]:
        entries = read_json(root, FOLDER / name)[place["list"]]
        for entry in entries.values() if isinstance(entries, dict) else entries:
            if "date" in place:
                day = date.fromisoformat(entry[place["date"]])
                yield {"year": day.year, "month": day.month, "day": day.day}
                continue
            year = entry[place["year"]]
            yield {"year": max(year) if isinstance(year, list) else year} | ({"quarter": entry[place["quarter"]]} if "quarter" in place else {})


def queue_texts(root: Path) -> dict[str, list[str]]:
    """For each source of the queue, the URL of each unit and the release label of its specification, if it has one."""
    specs = read_json(root, SPECS)["specs"]
    texts: dict[str, list[str]] = {}
    for unit in read_json(root, QUEUE)["queue"]:
        release = (specs[unit["snapshot_id"]].get("receipt_template") or {}).get("release") or {}
        texts.setdefault(unit["source_id"], []).append(f"{unit['url']} {release.get('publisher_release_label') or ''}".strip())
    return texts


def last_planned(root: Path, row: Mapping[str, Any], texts: Mapping[str, Sequence[str]]) -> date:
    """The end of the newest period that the plan files or the queue units of a source hold."""
    place = row["last_period"]
    if "plans" in place:
        found = list(plan_parts(root, place))
    else:
        matches = (re.search(place["queue_pattern"], text, re.IGNORECASE) for text in texts.get(row["source_id"], ()))
        found = [{name: int(value) for name, value in match.groupdict().items()} for match in matches if match]
    if not found:
        raise CalendarError(f"No plan or queue unit gives a period of {row['source_id']}.")
    return max(period_end(row["period"], parts) for parts in found)


def behind(row: Mapping[str, Any], last: date, today: date) -> Behind | None:
    """The source when a period after ``last`` was due before ``today``, otherwise None."""
    kind, interval, delay = row["period"], row["interval_months"], timedelta(days=row["delay_days"])
    if interval < 1:
        raise CalendarError(f"The interval of {row['source_id']} is not a number of months.")
    due: list[date] = []
    while (end := later(kind, last, interval * (len(due) + 1))) + delay < today:
        due.append(end)
    if not due:
        return None
    expected = f"a release around {day_text(due[-1])}" if kind == "release" else period_text(kind, due[-1])
    return Behind(row["source_id"], row["title"], period_text(kind, last), expected, due[0] + delay, row["publisher_page"])


def read(root: Path, today: date) -> Standing:
    """The standing of every source of the table on a day, from the tracked files under a code root. Whatever stops the read is a ``CalendarError``."""
    try:
        return standing_of(root, today)
    except CalendarError:
        raise
    except (OSError, ValueError, LookupError, TypeError, AttributeError, ArithmeticError, re.error) as error:
        raise CalendarError(f"The release calendar cannot be read ({type(error).__name__}).") from error


def standing_of(root: Path, today: date) -> Standing:
    rows, texts = read_json(root, TABLE)["sources"], queue_texts(root)
    check_sources(rows, [*texts, *plan_sources(root)])
    dated = [row for row in rows if "no_calendar" not in row]
    late = (behind(row, last_planned(root, row, texts), today) for row in dated)
    undated = tuple({"source_id": row["source_id"], "title": row["title"], "reason": row["no_calendar"]} for row in rows if "no_calendar" in row)
    return Standing(tuple(item for item in late if item), undated)


def line_of(item: Behind) -> str:
    """One source of the report and of the owner notice."""
    return f"{item.title} ({item.source_id}): last planned {item.last_planned}, now expected {item.expected}, due since {day_text(item.since)}, {item.page}"
