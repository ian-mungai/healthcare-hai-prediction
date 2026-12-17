"""The glossary candidates script, run through its command line with a stand-in for the Athena reads.

Contract: during a live run the script reads the bronze data dictionaries through Athena and writes, for each short form under ``open`` in the glossary, the
publisher rows that may explain it, to the file the lead names. It sends only SELECT statements, never writes the glossary or the evidence file, writes nothing
when a read fails or takes too long, and gives the same bytes on a rerun. The stand-in answers the three query calls and the result pages of the Athena client.
It runs each row query on SQLite, over rows with the description source labels that the bronze dictionary job writes, so the query's filter is applied to those
labels. It proves no AWS behavior and no Athena dialect.
"""

from __future__ import annotations

import contextlib
import io
import json
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import dictionary, glossary_candidates
from tests.support import check

GLOSSARY = "config/lakehouse/glossary.json"
EVIDENCE = "config/lakehouse/glossary_publisher_evidence.json"
OPEN = {"bus": "bus_ratio in the HUD crosswalk", "fte": "fte_employees_on_payroll, cost reports", "ptbv": "column ptbv, HCAI utilization"}
LABEL = dictionary.PUBLISHER


def dictionary_label(file: str, edition: str) -> str:
    """The description source of a description from a publisher's dictionary file, as the bronze dictionary job writes it."""
    source = dictionary.publisher_description([{"description": "text", "type": None, "edition": edition, "file": file}])[1]
    return str(source)


DICTIONARY = dictionary_label("data_dictionary.pdf", "2026-07-15")
# column_name, original headers joined, description, description_source
ROWS = {
    "hud_zip_county": [
        ["bus_ratio", "BUS_RATIO", "Share of business addresses in the county", DICTIONARY],
        ["res_ratio", "RES_RATIO", "Share of residential addresses in the county", DICTIONARY],
    ],
    "cms_cost_report": [
        ["fte_employees_on_payroll", "FTE - Employees on Payroll", "Full time equivalent employees on the payroll", LABEL],
        ["staff_count", "Staff (FTE)", "Persons employed", LABEL],
        ["staff_note", "Staff note", "Counted as FTE, not as persons", dictionary_label("HOSP10-DOCUMENTATION.xlsx", "2025-12-31")],
        ["business_name", "Business name", "Name of the business", DICTIONARY],
        ["fte_format_column", "FTE cells", "One cell per FTE row, as the project stores it", dictionary.FORMAT],
    ],
}


CREATE_DICTIONARY = 'CREATE TABLE bronze_dictionary."{table}" (column_name, original_headers, description, description_source)'
FILL_DICTIONARY = 'INSERT INTO bronze_dictionary."{table}" VALUES (?, ?, ?, ?)'


class StandInAthena:
    """The calls the script makes of the Athena client, answered from ``rows``; results come in pages of ``page`` rows with the header on the first."""

    def __init__(self, rows: dict[str, list[list[str]]], *, state: str = "SUCCEEDED", page: int = 2) -> None:
        self.rows = rows
        self.state = state
        self.page = page
        self.queries: list[dict[str, Any]] = []
        self.stopped: list[str] = []

    def start_query_execution(self, **request: Any) -> dict[str, str]:
        self.queries.append(request)
        return {"QueryExecutionId": str(len(self.queries) - 1)}

    def get_query_execution(self, **request: Any) -> dict[str, Any]:
        return {"QueryExecution": {"Status": {"State": self.state, "StateChangeReason": "stand-in reason"}}}

    def stop_query_execution(self, **request: Any) -> dict[str, Any]:
        self.stopped.append(str(request["QueryExecutionId"]))
        return {}

    def answer(self, query: str) -> list[list[str]]:
        if "information_schema.tables" in query:
            return [["table_name"], *([name] for name in sorted(self.rows))]
        with contextlib.closing(sqlite3.connect(":memory:")) as database:
            database.execute("ATTACH DATABASE ':memory:' AS bronze_dictionary")
            database.create_function("array_join", 2, lambda value, separator: separator.join(json.loads(value)))
            for table, rows in self.rows.items():
                database.execute(CREATE_DICTIONARY.format(table=table))
                database.executemany(
                    FILL_DICTIONARY.format(table=table),
                    [(column, json.dumps(headers.split(" | ")), text, source) for column, headers, text, source in rows],
                )
            found = [list(row) for row in database.execute(query)]
        return [["table_name", "column_name", "headers", "description", "description_source"], *found]

    def get_query_results(self, **request: Any) -> dict[str, Any]:
        every = self.answer(self.queries[int(request["QueryExecutionId"])]["QueryString"])
        start = int(request.get("NextToken", "0"))
        data = [{"Data": [{"VarCharValue": value} for value in row]} for row in every[start : start + self.page]]
        more = {"NextToken": str(start + self.page)} if start + self.page < len(every) else {}
        return {"ResultSet": {"Rows": data}, **more}


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    """A folder with a glossary of three open short forms and an evidence file, run from as a command would be."""
    (tmp_path / "config/lakehouse").mkdir(parents=True)
    (tmp_path / GLOSSARY).write_text(json.dumps({"schema": 1, "short_forms": {}, "patterns": [], "open": OPEN}))
    (tmp_path / EVIDENCE).write_text(json.dumps({"schema": 1, "short_forms": {}}))
    mirror = {"layers": {"bronze_dictionary": {"namespace": "bronze_dictionary", "database": "bronze_dictionary"}}, "workgroup": {"name": "hai_mirror"}}
    (tmp_path / "config/lakehouse/athena_mirror.json").write_text(json.dumps(mirror))
    with contextlib.chdir(tmp_path):
        yield tmp_path


def run(client: StandInAthena, *arguments: str) -> tuple[int, str]:
    output = io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        code = glossary_candidates.main(list(arguments), client_factory=lambda profile: client)
    return code, output.getvalue()


def candidates_of(root: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads((root / "out/candidates.json").read_text())["short_forms"]
    return document


def test_each_open_short_form_gets_its_rows_best_match_first(root: Path) -> None:
    code, output = run(StandInAthena(ROWS), "--output", "out/candidates.json")
    check(code == 0, output)
    found = candidates_of(root)
    check(set(found) == set(OPEN), f"short forms {sorted(found)}")
    check(
        found["bus"]["candidates"]
        == [
            {
                "table": "hud_zip_county",
                "column": "bus_ratio",
                "quote": "Share of business addresses in the county",
                "description_source": DICTIONARY,
                "found_in": ["column", "header"],
            }
        ],
        f"bus: {found['bus']}",
    )
    check(
        [(row["column"], row["found_in"]) for row in found["fte"]["candidates"]]
        == [("fte_employees_on_payroll", ["column", "header"]), ("staff_count", ["header"]), ("staff_note", ["description"])],
        f"fte: {found['fte']}",
    )
    check(found["fte"]["where"] == OPEN["fte"], "the glossary's note on where the short form appears is kept")
    check(found["ptbv"] == {"where": OPEN["ptbv"], "matches": 0, "candidates": []}, f"ptbv: {found['ptbv']}")
    check("2 of 3 open short forms have candidate rows" in output and "ptbv" in output, output)


def test_a_part_of_a_longer_word_is_no_match(root: Path) -> None:
    code, output = run(StandInAthena(ROWS), "--output", "out/candidates.json")
    check(code == 0, output)
    check("business_name" in [row[0] for row in ROWS["cms_cost_report"]], "the row that could match wrongly is there")
    check("business_name" not in [row["column"] for row in candidates_of(root)["bus"]["candidates"]], "business_name matched bus")


def test_only_selects_are_sent_in_the_mirror_workgroup(root: Path) -> None:
    client = StandInAthena(ROWS)
    code, output = run(client, "--output", "out/candidates.json")
    check(code == 0, output)
    check(len(client.queries) >= 2, f"{len(client.queries)} queries")
    for request in client.queries:
        check(request["QueryString"].startswith("SELECT "), request["QueryString"][:80])
        check(";" not in request["QueryString"], "one statement per query")
        check(request["WorkGroup"] == "hai_mirror", str(request))
        check(request["QueryExecutionContext"]["Database"] == "bronze_dictionary", str(request))


def test_the_glossary_and_the_evidence_file_stay_as_they_are_and_a_rerun_gives_the_same_bytes(root: Path) -> None:
    before = {name: (root / name).read_bytes() for name in (GLOSSARY, EVIDENCE)}
    code, output = run(StandInAthena(ROWS), "--output", "out/candidates.json")
    check(code == 0, output)
    first = (root / "out/candidates.json").read_bytes()
    code, output = run(StandInAthena(ROWS, page=5), "--output", "out/candidates.json")
    check(code == 0, output)
    check((root / "out/candidates.json").read_bytes() == first, "a rerun with other result pages changed the file")
    check({name: (root / name).read_bytes() for name in before} == before, "a tracked file changed")


@pytest.mark.parametrize("target", [GLOSSARY, EVIDENCE, "config/lakehouse/candidates.json", "out/../config/lakehouse/glossary.json"])
def test_an_output_in_the_config_folder_is_refused_before_any_read(root: Path, target: str) -> None:
    before = {name: (root / name).read_bytes() for name in (GLOSSARY, EVIDENCE)}
    (root / "out").mkdir()
    client = StandInAthena(ROWS)
    code, output = run(client, "--output", target)
    check(code == 2 and "config" in output, f"exit {code}\n{output}")
    check(client.queries == [], "a query was sent")
    check({name: (root / name).read_bytes() for name in before} == before, "a tracked file changed")


@pytest.mark.parametrize("state", ["FAILED", "CANCELLED"])
def test_a_query_that_does_not_succeed_writes_nothing(root: Path, state: str) -> None:
    client = StandInAthena(ROWS, state=state)
    code, output = run(client, "--output", "out/candidates.json")
    check(code == 1 and state in output and "stand-in reason" in output, f"exit {code}\n{output}")
    check(client.stopped == [], "a query that had ended was stopped")
    check(not (root / "out/candidates.json").exists(), "a candidates file was written")


def test_a_query_that_outlasts_the_deadline_is_stopped_and_writes_nothing(root: Path) -> None:
    client = StandInAthena(ROWS, state="RUNNING")
    code, output = run(client, "--output", "out/candidates.json", "--seconds", "0.2")
    check(code == 1 and "deadline" in output, f"exit {code}\n{output}")
    check(client.stopped == ["0"], f"stopped {client.stopped}")
    check(not (root / "out/candidates.json").exists(), "a candidates file was written")


class StatusReadFails(StandInAthena):
    """An Athena client whose status read raises ``error``, and whose stop raises ``stop_error`` when one is given."""

    def __init__(self, error: Exception, stop_error: Exception | None = None) -> None:
        super().__init__(ROWS)
        self.error = error
        self.stop_error = stop_error

    def get_query_execution(self, **request: Any) -> dict[str, Any]:
        raise self.error

    def stop_query_execution(self, **request: Any) -> dict[str, Any]:
        super().stop_query_execution(**request)
        if self.stop_error is not None:
            raise self.stop_error
        return {}


@pytest.mark.parametrize(
    ("stop_error", "expected"),
    [(None, "the query 0 was stopped"), (ConnectionError("stand-in"), "stopping the query 0 failed with ConnectionError: it may still be running")],
    ids=["stopped", "stop_fails"],
)
def test_a_status_read_that_fails_stops_the_query_once_and_writes_nothing(root: Path, stop_error: Exception | None, expected: str) -> None:
    client = StatusReadFails(TimeoutError("stand-in"), stop_error)
    code, output = run(client, "--output", "out/candidates.json")
    check(code == 1, f"exit {code}\n{output}")
    check(client.stopped == ["0"], f"stopped {client.stopped}")
    check("the status of an Athena query could not be read (TimeoutError)" in output and expected in output, output)
    check(not (root / "out/candidates.json").exists(), "a candidates file was written")


def test_a_table_name_that_is_no_identifier_stops_the_run(root: Path) -> None:
    client = StandInAthena({'x" UNION SELECT 1 --': []})
    code, output = run(client, "--output", "out/candidates.json")
    check(code == 1 and "not a table name" in output, f"exit {code}\n{output}")
    check(len(client.queries) == 1, "a query was built from the name")


def test_a_glossary_with_no_open_short_form_reads_nothing(root: Path) -> None:
    (root / GLOSSARY).write_text(json.dumps({"schema": 1, "short_forms": {}, "patterns": [], "open": {}}))
    client = StandInAthena(ROWS)
    code, output = run(client, "--output", "out/candidates.json")
    check(code == 0 and "no short form is open" in output, f"exit {code}\n{output}")
    check(client.queries == [], "a query was sent")
    check(not (root / "out/candidates.json").exists(), "a candidates file was written")
