"""A local stand-in of OpenMetadata's lineage route, the names of the OpenMetadata tables it resolves and the edges it draws, for the lineage cases of the
orchestration scripts (scripts/orchestration/ecs_lineage_cases.py) and the bronze run E2E (scripts/lakehouse/run_bronze_run_e2e.py)."""

from __future__ import annotations

import calendar
import json
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

CREDENTIAL = "synthetic-lineage-credential"

# The OpenMetadata table of each lakehouse namespace: glue_mirror.hai_lakehouse.<Glue database>.<table> (config/metadata/ingestion/glue.json). Written out here,
# not read from the config, so a changed config or module fails a case. Every layer, bronze included, has a Glue database in athena_mirror.json.
SERVICE = "glue_mirror"
MIRROR_SCHEMA = {
    "bronze": "bronze",
    "bronze_dictionary": "bronze_dictionary",
    "silver": "silver",
    "silver_dictionary": "silver_dictionary",
    "gold": "gold",
    "gold_dictionary": "gold_dictionary",
    "features": "features",
}


def glue(schema: str, table: str) -> dict[str, str]:
    return {"namespace": f"iceberg://{SERVICE}", "name": f"hai_lakehouse.{MIRROR_SCHEMA[schema]}.{table}"}


def table_pairs(events: list[dict[str, Any]]) -> set[tuple[str, str]]:
    """The input to output name pairs that OpenMetadata 2.0.7 makes of these events: every input of an event with every output of the same event."""
    return {(i["name"], o["name"]) for event in events if event["eventType"] == "COMPLETE" for i in event["inputs"] for o in event["outputs"]}


OPENMETADATA_REFUSAL = json.dumps({"code": 400, "message": "Invalid request format"}).encode()
JAVA_TIME = re.compile(r"(20\d{2})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{3}))?Z", re.ASCII)


def stored_millis(text: str) -> tuple[int, int] | None:
    """What OpenMetadata 2.0.7 stores for an eventTime string, as (stored, meant) epoch milliseconds, or None when it refuses the string. Its mapper reads a
    time with ``SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")`` (JsonUtils.java, 2.0.7-release, line 121), after padding a bare-second time with
    ``.000000``. That format takes the digits after the point as one whole number of milliseconds, whatever their count: ``.123`` is 123 ms (meant),
    ``.123456`` is 123456 ms (2 min 3.456 s later than meant) and ``.1`` is 1 ms (not the 100 ms meant). Only a ``Z`` zone is read, so a numeric offset is
    refused. ``meant`` is the instant the text says, cut to whole milliseconds.
    The stand-in accepts only the form production sends (owner A, Nov 17 2026): a year from 2000 to 2099, valid calendar fields, three fraction digits
    or none, and Z. In that form Java's reading equals the instant the text says. Every other form returns None (refused), so no corner of Java's
    lenient parser (other fraction lengths, rolled-over fields, the 1582 calendar cutover) can pass a case."""
    found = JAVA_TIME.fullmatch(text)
    if found is None:
        return None
    year, month, day, hour, minute, second = (int(part) for part in found.groups()[:6])
    try:
        datetime(year, month, day, hour, minute, second)
    except ValueError:
        return None
    seconds = calendar.timegm((year, month, day, hour, minute, second)) * 1000
    digits = found.group(7) or ""
    return seconds + (int(digits) if digits else 0), seconds + int(digits.ljust(3, "0")[:3])


def resolve(event: dict[str, Any], catalogue: set[tuple[str, str]]) -> tuple[int, dict[str, Any]]:
    """What OpenMetadata 2.0.7 does with an event (observed Nov 16 2026, and read from its source): an eventTime that is not read (a numeric offset, no
    ``Z``) is refused with 400; one that it would store as another instant (see ``stored_millis``) is refused here too, with a reply that names the
    two instants, so that a case fails where OpenMetadata would store the wrong time without a word. A dataset is found by its last two name parts
    (``<schema>.<table>``, whatever its namespace and database part) among the catalogued tables, and a COMPLETE event draws an edge from every resolved
    input to every resolved output."""
    decoded = stored_millis(str(event.get("eventTime", "")))
    if decoded is None:
        return 400, json.loads(OPENMETADATA_REFUSAL)
    if decoded[0] != decoded[1]:
        return 400, {"code": 400, "message": f"eventTime {event['eventTime']} is stored as {decoded[0]} ms since the epoch, not {decoded[1]}"}
    found = {side: [item for item in event.get(side, []) if tuple(item["name"].split(".")[-2:]) in catalogue] for side in ("inputs", "outputs")}
    unresolved = [item["name"] for side in ("inputs", "outputs") for item in event.get(side, []) if tuple(item["name"].split(".")[-2:]) not in catalogue]
    edges = len(found["inputs"]) * len(found["outputs"]) if event.get("eventType") == "COMPLETE" else 0
    return 200, {"status": "success", "lineageEdgesCreated": edges, "unresolvedDatasets": unresolved}


class Receiver:
    """A local HTTP stand-in of OpenMetadata's lineage route. ``delay`` holds every reply that long, as a slow or hung receiver does. With a ``catalogue`` of
    ``(schema, table)`` pairs it answers as ``resolve`` says, and ``replies`` keeps the answer to each event."""

    def __init__(self, delay: float = 0.0, catalogue: set[tuple[str, str]] | None = None) -> None:
        self.requests: list[dict[str, Any]] = []
        self.replies: list[tuple[int, dict[str, Any]]] = []
        self.delay = delay
        self.release = threading.Event()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                owner.requests.append({"path": self.path, "authorization": self.headers.get("Authorization"), "body": body})
                if owner.delay:
                    owner.release.wait(owner.delay)
                status, found = (
                    (200, {"status": "success", "lineageEdgesCreated": 1, "unresolvedDatasets": []})
                    if catalogue is None
                    else resolve(json.loads(body), catalogue)
                )
                owner.replies.append((status, found))
                reply = json.dumps(found).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            def log_message(self, format: str, *args: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)


@contextmanager
def receiving(delay: float = 0.0, catalogue: set[tuple[str, str]] | None = None) -> Iterator[Receiver]:
    receiver = Receiver(delay, catalogue)
    receiver.thread.start()
    try:
        yield receiver
    finally:
        receiver.release.set()
        receiver.server.shutdown()
        receiver.server.server_close()
        receiver.thread.join(10)
