"""Find the publisher dictionary rows that may explain the short forms the glossary still holds under ``open``.

    .venv/bin/python -m scripts.lakehouse.glossary_candidates --output data/local_keep/<folder>/glossary_candidates.json [--profile <reader profile>]

Run it from the repository root during a live run, with credentials that may query the Athena mirror (the owner's mirror reader role) and ``AWS_REGION`` set.
It reads the bronze data dictionaries (``bronze_dictionary.<table>``) with SELECT statements in the mirror's workgroup and writes one candidates file for the
lead to review: for each open short form the rows whose column name, original header or description holds it as a whole word, with the publisher's text. It
never writes the glossary or the publisher evidence file, and refuses an output in the config folder: a person decides what a short form means. A failed read
or the deadline writes nothing.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from orchestration.interface import glue_name, rendered_glue_names
from scripts.lakehouse import dictionary

CONFIG = Path("config")
GLOSSARY = CONFIG / "lakehouse/glossary.json"
MIRROR = CONFIG / "lakehouse/athena_mirror.json"
RENDERED = Path("infra/iam/deployment.auto.tfvars.json")
LAYER = "bronze_dictionary"
TABLE_NAME = re.compile(r"[a-z][a-z0-9_]*")
WORD_BREAK = re.compile(r"[^a-z0-9]+")
TABLES_PER_QUERY = 40
CANDIDATES_PER_SHORT_FORM = 25
POLL_SECONDS = 1.0
TABLES_QUERY = "SELECT table_name FROM information_schema.tables WHERE table_schema = '{database}' ORDER BY table_name"
ROWS_QUERY = (
    "SELECT '{table}' AS table_name, column_name, array_join(original_headers, ' | ') AS headers, description, description_source "
    "FROM \"{database}\".\"{table}\" WHERE description IS NOT NULL AND (description_source = '{label}' OR description_source LIKE '{file} %')"
)
# Only text a publisher wrote can be evidence; the descriptions of the bronze storage format are the project's own. A variable label is the bare label
# ``dictionary.PUBLISHER``; a description from a dictionary file is ``dictionary.DICTIONARY``, a space, then the file and its edition.


class CandidateError(RuntimeError):
    """A read did not succeed or gave something the script does not use. The message says which."""


def athena_client(profile: str | None) -> Any:
    import boto3
    from botocore.config import Config

    session = boto3.Session(profile_name=profile, region_name=os.environ.get("AWS_REGION"))
    return session.client("athena", config=Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 3, "mode": "standard"}))


class Reader:
    """SELECT statements against one Glue database in one workgroup, all inside one absolute deadline."""

    def __init__(self, client: Any, database: str, workgroup: str, seconds: float) -> None:
        self.client = client
        self.database = database
        self.workgroup = workgroup
        self.deadline = time.monotonic() + seconds

    def stop(self, identifier: str) -> str:
        """Ask Athena once to stop the query, within the client's own timeouts, and say what came of it."""
        try:
            self.client.stop_query_execution(QueryExecutionId=identifier)
        except Exception as error:
            return f"stopping the query {identifier} failed with {type(error).__name__}: it may still be running"
        return f"the query {identifier} was stopped"

    def rows(self, query: str) -> list[list[str]]:
        """The result rows of ``query`` without the header row. A query that is not known to have ended, at the deadline or after a status read that failed, is
        stopped."""
        if time.monotonic() >= self.deadline:
            raise CandidateError("the deadline passed before every query had run")
        started = self.client.start_query_execution(
            QueryString=query, QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": self.database}, WorkGroup=self.workgroup
        )
        identifier = str(started["QueryExecutionId"])
        while True:
            try:
                status = self.client.get_query_execution(QueryExecutionId=identifier)["QueryExecution"]["Status"]
                state = str(status["State"])
            except Exception as error:
                raise CandidateError(f"the status of an Athena query could not be read ({type(error).__name__}); {self.stop(identifier)}") from None
            if state == "SUCCEEDED":
                break
            if state in ("FAILED", "CANCELLED"):
                raise CandidateError(f"an Athena query ended {state}: {status.get('StateChangeReason', 'no reason given')}")
            left = self.deadline - time.monotonic()
            if left <= 0:
                raise CandidateError(f"the deadline passed while an Athena query was running; {self.stop(identifier)}")
            time.sleep(min(POLL_SECONDS, left))
        found: list[list[str]] = []
        page: dict[str, str] = {}
        while True:
            if time.monotonic() >= self.deadline:
                raise CandidateError("the deadline passed while the results of an Athena query were read")
            answer = self.client.get_query_results(QueryExecutionId=identifier, **page)
            found += [[str(cell.get("VarCharValue", "")) for cell in row["Data"]] for row in answer["ResultSet"]["Rows"]]
            token = answer.get("NextToken")
            if not token:
                return found[1:]
            page = {"NextToken": str(token)}


def dictionary_rows(reader: Reader) -> tuple[int, list[list[str]]]:
    """How many dictionary tables there are, and their described rows: table, column, headers, description and description source."""
    tables = [row[0] for row in reader.rows(TABLES_QUERY.format(database=reader.database))]
    for name in tables:
        if not TABLE_NAME.fullmatch(name):
            raise CandidateError(f"{name!r} in the {reader.database} database is not a table name")
    if not tables:
        raise CandidateError(f"the {reader.database} database shows no table: check the profile and that the bronze dictionaries are registered")
    found: list[list[str]] = []
    for start in range(0, len(tables), TABLES_PER_QUERY):
        batch = tables[start : start + TABLES_PER_QUERY]
        found += reader.rows(
            " UNION ALL ".join(
                ROWS_QUERY.format(table=table, database=reader.database, label=dictionary.PUBLISHER, file=dictionary.DICTIONARY) for table in batch
            )
        )
    return len(tables), found


def words(text: str) -> set[str]:
    return set(WORD_BREAK.split(text.lower())) - {""}


def candidates(open_forms: Mapping[str, str], rows: Sequence[Sequence[str]]) -> dict[str, Any]:
    """For each open short form the rows that hold it as a whole word: a match in the column name first, then in a header, then in the description only."""
    found: dict[str, list[tuple[tuple[bool, bool, str, str], dict[str, Any]]]] = {token: [] for token in open_forms}
    for table, column, headers, text, source in rows:
        places = {"column": words(column), "header": words(headers), "description": words(text)}
        for token in open_forms:
            where = [place for place, held in places.items() if token in held]
            if not where:
                continue
            shown = [place for place in where if place != "description"] or where
            rank = ("column" not in where, "header" not in where, table, column)
            found[token].append((rank, {"table": table, "column": column, "quote": text, "description_source": source, "found_in": shown}))
    return {
        token: {
            "where": open_forms[token],
            "matches": len(matches),
            "candidates": [row for _, row in sorted(matches, key=lambda match: match[0])[:CANDIDATES_PER_SHORT_FORM]],
        }
        for token, matches in sorted(found.items())
    }


def write_whole(path: Path, document: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".part")
    partial.write_text(json.dumps(document, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(partial, path)


def main(argv: Sequence[str] | None = None, client_factory: Callable[[str | None], Any] = athena_client) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--output", type=Path, required=True, help="the candidates file to write, outside the config folder")
    parser.add_argument("--profile", help="the AWS profile that may query the Athena mirror")
    parser.add_argument("--seconds", type=float, default=600.0, help="the deadline of all the reads together")
    args = parser.parse_args(argv)
    if args.output.resolve().is_relative_to(CONFIG.resolve()):
        sys.stderr.write(f"{args.output} is in the config folder. Candidates are for review: name an output outside it, such as one under data/local_keep.\n")
        return 2
    open_forms: dict[str, str] = json.loads(GLOSSARY.read_text(encoding="utf-8"))["open"]
    if not open_forms:
        sys.stdout.write("no short form is open: nothing to find\n")
        return 0
    mirror = json.loads(MIRROR.read_text(encoding="utf-8"))
    names = rendered_glue_names(RENDERED)
    database, workgroup = glue_name(str(mirror["layers"][LAYER]["database"]), names), glue_name(str(mirror["workgroup"]["name"]), names)
    try:
        reader = Reader(client_factory(args.profile), database, workgroup, args.seconds)
        tables, rows = dictionary_rows(reader)
    except CandidateError as error:
        sys.stderr.write(f"no candidates file was written: {error}\n")
        return 1
    except Exception as error:
        sys.stderr.write(f"no candidates file was written: the Athena read failed with {type(error).__name__}\n")
        return 1
    found = candidates(open_forms, rows)
    write_whole(args.output, {"schema": 1, "dictionary_tables": tables, "described_rows": len(rows), "short_forms": found})
    without = sorted(token for token, entry in found.items() if not entry["matches"])
    sys.stdout.write(f"{len(found) - len(without)} of {len(found)} open short forms have candidate rows, from {tables} dictionary tables: {args.output}\n")
    if without:
        sys.stdout.write(f"no publisher row holds: {', '.join(without)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
