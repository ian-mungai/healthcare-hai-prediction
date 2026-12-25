"""The release calendar of the publishers: which sources should have a newer period than the last one that the tracked plans and the queue hold."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import publisher_calendar
from scripts.acquisition.source_registry import REPO_ROOT
from tests.support import check

QUEUE_ROW = {"source_id": "SRC", "title": "A source", "period": "calendar_year", "interval_months": 12, "delay_days": 0, "last_period": {}}
QUEUE_ROW["publisher_page"] = "https://data.example.gov/"
YEAR = {"queue_pattern": r"_(?P<year>\d{2,4})\.csv"}
RELEASE = {"queue_pattern": r"_(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})\.csv"}


def code_root(root: Path, rows: list[dict[str, Any]], urls: list[str], label: str | None = None, **plans: Any) -> Path:
    """A code root with a table, a queue whose units belong to the source SRC, a plan of that source and more plan files."""
    (root / publisher_calendar.QUEUE).parent.mkdir(parents=True)
    units = [{"snapshot_id": f"u{index}", "source_id": "SRC", "url": url} for index, url in enumerate(urls)]
    specs = {unit["snapshot_id"]: {"receipt_template": {"release": {"publisher_release_label": label}}} for unit in units}
    files = {publisher_calendar.TABLE: {"sources": rows}, publisher_calendar.QUEUE: {"queue": units}, publisher_calendar.SPECS: {"specs": specs}}
    files |= {publisher_calendar.FOLDER / f"{name}.json": plan for name, plan in {"src_plan": {"source_id": "SRC"}, **plans}.items()}
    for path, document in files.items():
        (root / path).write_text(json.dumps(document))
    return root


def standing(root: Path, today: str) -> tuple[str, str, str] | None:
    """The last planned period, the expected one and the day the first missing one was due, or None when the source is not behind."""
    found = publisher_calendar.read(root, date.fromisoformat(today)).behind
    return (found[0].last_planned, found[0].expected, found[0].since.isoformat()) if found else None


def behind_ids(today: str) -> list[str]:
    return sorted(item.source_id for item in publisher_calendar.read(REPO_ROOT, date.fromisoformat(today)).behind)


def test_the_tracked_plans_of_bls_hud_and_cms_owners_are_behind_in_june_2027() -> None:
    found = {item.source_id: item for item in publisher_calendar.read(REPO_ROOT, date(2027, 6, 1)).behind}
    check({"BLS", "HUD", "CMS_OWNERS"} <= set(found), f"{sorted(found)}")
    check((found["BLS"].last_planned, found["BLS"].expected, found["BLS"].since) == ("2025", "2026", date(2027, 5, 31)), f"{found['BLS']}")
    check((found["HUD"].last_planned, found["HUD"].expected) == ("2025 Q4", "2026 Q4"), f"{found['HUD']}")
    check((found["CMS_OWNERS"].last_planned, found["CMS_OWNERS"].expected) == ("Aug 2026", "May 2027"), f"{found['CMS_OWNERS']}")


def test_the_tracked_plans_at_the_end_of_2026_name_exactly_the_sources_whose_next_period_was_due() -> None:
    expected = [
        "CMS_CHOW",
        "CMS_HCRIS_PUF",
        "CMS_IPPS",
        "CMS_OCCMIX",
        "CMS_OWNERS",
        "CMS_POS",
        "ENROLL",
        "HUD",
        "MMD",
        "PSI13",
        "PSI90",
        "SAIPE",
        "SVI",
        "main-hai-pdc",
    ]
    check(behind_ids("2026-12-24") == expected, f"{behind_ids('2026-12-24')}")


def test_every_source_with_a_plan_or_a_queue_unit_has_one_row_and_every_row_a_source_with_its_registry_title() -> None:
    folder = REPO_ROOT / publisher_calendar.FOLDER

    def read(path: Path) -> Any:
        return json.loads(path.read_text(encoding="utf-8"))

    planned = {unit["source_id"] for unit in read(REPO_ROOT / publisher_calendar.QUEUE)["queue"]}
    for path in folder.glob("*_plan*.json"):
        document = read(path)
        entries = [item for name in ("files", "releases") for item in document.get(name, [])]
        planned |= {document.get("source_id"), *document.get("source_ids", []), *(item.get("source_id") for item in entries)} - {None}
    rows = read(REPO_ROOT / publisher_calendar.TABLE)["sources"]
    titles = {source["source_id"]: source["title"] for source in read(folder / "source_registry.json")["sources"]}
    check(len(rows) == len({row["source_id"] for row in rows}), "a source has two rows")
    check({row["source_id"] for row in rows} == planned, f"rows and sources differ: { ({row['source_id'] for row in rows} ^ planned) }")
    check(all(titles[row["source_id"]] == row["title"] for row in rows), "a title is not the one of the registry")


@pytest.mark.parametrize(
    ("kind", "interval", "delay", "place", "file", "before", "after", "expected"),
    [
        ("fiscal_year", 12, -422, YEAR, "a_2026.csv", "2026-08-04", "2026-08-05", ("fiscal year 2026", "fiscal year 2027", "2026-08-04")),
        ("fiscal_year", 12, 30, YEAR, "a_2025.csv", "2026-10-30", "2026-10-31", ("fiscal year 2025", "fiscal year 2026", "2026-10-30")),
        ("calendar_year", 12, 400, YEAR, "a_2024.csv", "2027-02-04", "2027-02-05", ("2024", "2025", "2027-02-04")),
        ("calendar_year", 24, 0, YEAR, "a_22.csv", "2024-12-31", "2025-01-01", ("2022", "2024", "2024-12-31")),
        ("calendar_year", 12, 0, YEAR, "a_98.csv", "1999-12-31", "2000-01-01", ("1998", "1999", "1999-12-31")),
        (
            "release",
            3,
            10,
            RELEASE,
            "a_2026-11-30.csv",
            "2027-03-10",
            "2027-03-11",
            ("the release of Nov 30 2026", "a release around Feb 28 2027", "2027-03-10"),
        ),
    ],
)
def test_a_period_is_late_from_the_day_after_it_was_due(
    tmp_path: Path, kind: str, interval: int, delay: int, place: dict[str, str], file: str, before: str, after: str, expected: tuple[str, str, str]
) -> None:
    row = QUEUE_ROW | {"period": kind, "interval_months": interval, "delay_days": delay, "last_period": place}
    root = code_root(tmp_path, [row], [f"https://data.example.gov/{file}"])
    check(standing(root, before) is None, f"late on the day it was due: {standing(root, before)}")
    check(standing(root, after) == expected, f"{standing(root, after)}")


def test_a_quarter_whose_delay_crosses_the_year_is_due_in_the_next_year_and_the_first_missing_one_sets_the_day(tmp_path: Path) -> None:
    place = {"plans": ["cohort_a.json", "cohort_b.json"], "list": "batches", "year": "year", "quarter": "quarter"}
    row = QUEUE_ROW | {"period": "quarter", "interval_months": 3, "delay_days": 71, "last_period": place}
    old, new = {"batches": [{"year": 2020, "quarter": 4}]}, {"batches": [{"year": 2026, "quarter": 3}, {"year": 2026, "quarter": 1}]}
    root = code_root(tmp_path, [row], [], cohort_a=new, cohort_b=old)
    check(standing(root, "2027-03-12") is None, "the newest period of all cohorts counts")
    check(standing(root, "2027-03-13") == ("2026 Q3", "2026 Q4", "2027-03-12"), f"{standing(root, '2027-03-13')}")
    check(standing(root, "2027-10-01") == ("2026 Q3", "2027 Q2", "2027-03-12"), f"{standing(root, '2027-10-01')}")


def test_a_month_is_read_from_the_release_label_and_a_list_of_years_counts_with_its_last(tmp_path: Path) -> None:
    label = {"queue_pattern": r" : (?P<year>\d{4})-(?P<month>\d{2})-\d{2}$"}
    row = QUEUE_ROW | {"period": "month", "interval_months": 1, "last_period": label}
    root = code_root(tmp_path / "label", [row], ["https://data.example.gov/a.csv"], label="Owners : 2024-01-05")
    check(standing(root, "2024-03-01") == ("Jan 2024", "Feb 2024", "2024-02-29"), f"{standing(root, '2024-03-01')}")
    row = QUEUE_ROW | {"last_period": {"plans": ["exports.json"], "list": "databases", "year": "years"}}
    databases = {"databases": {"new": {"years": [2018, 2024]}, "old": {"years": [1999, 2020]}}}
    root = code_root(tmp_path / "years", [row], [], exports=databases)
    check(standing(root, "2026-01-01") == ("2024", "2025", "2025-12-31"), f"{standing(root, '2026-01-01')}")


def test_a_source_without_a_calendar_is_listed_with_its_reason_and_is_never_behind(tmp_path: Path) -> None:
    root = code_root(tmp_path, [{"source_id": "SRC", "title": "A source", "no_calendar": "The series ended."}], [])
    found = publisher_calendar.read(root, date(2099, 1, 1))
    check(found.behind == () and found.no_calendar == ({"source_id": "SRC", "title": "A source", "reason": "The series ended."},), f"{found}")


@pytest.mark.parametrize(
    "change",
    [
        {"interval_months": 0},
        {"period": "week"},
        {"last_period": {"queue_pattern": "("}},
        {"last_period": {"queue_pattern": "(?P<year>1066)"}},
        {"last_period": {"plans": ["absent.json"], "list": "batches", "year": "year"}},
        {"delay_days": "soon"},
    ],
)
def test_a_row_that_gives_no_date_stops_the_read_with_one_kind_of_error(tmp_path: Path, change: dict[str, Any]) -> None:
    root = code_root(tmp_path, [QUEUE_ROW | {"last_period": YEAR} | change], ["https://data.example.gov/a_2020.csv"])
    with pytest.raises(publisher_calendar.CalendarError):
        publisher_calendar.read(root, date(2026, 12, 24))


@pytest.mark.parametrize("plan", [{"source_id": "NEW"}, {"source_ids": ["SRC", "NEW"]}, {"files": [{"source_id": "NEW"}]}])
def test_a_new_source_of_any_kind_of_plan_file_needs_a_row(tmp_path: Path, plan: dict[str, Any]) -> None:
    root = code_root(tmp_path, [QUEUE_ROW | {"last_period": YEAR}], ["https://data.example.gov/a_2020.csv"], new_plan_2027=plan)
    with pytest.raises(publisher_calendar.CalendarError, match="missing: NEW;"):
        publisher_calendar.read(root, date(2026, 12, 24))


def test_an_empty_table_is_refused_when_nothing_is_planned_either(tmp_path: Path) -> None:
    with pytest.raises(publisher_calendar.CalendarError, match="every source of the plans exactly once"):
        publisher_calendar.read(code_root(tmp_path, [], [], src_plan={}), date(2026, 12, 24))
