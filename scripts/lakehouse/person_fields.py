"""Person-field policy at the bronze load boundary.

All the data is public and raw/ keeps each published file whole. A bronze table whose files can name people has a reviewed policy in
``config/lakehouse/person_policies.json``. The loader applies it to the rows it reads, before anything reaches Spark: direct identifier columns are dropped,
identifiers and names become keyed pseudonyms and free-text cells that hold a person named in the same file are replaced. The treatments, the normalization
and the HMAC-SHA-256 are those of ``scripts/acquisition/pseudonymize.py``, so the same person gets the same pseudonym there and here. A workbook table
(HCAI utilization) has no pseudonym column: its names become the same keyed pseudonyms inside their own cells, under the namespace its policy names.

A file is protected only through a layout the policy lists. A header that matches a policy is transformed. A header that matches a listed unchanged layout
(a stored version 1 capture, already filtered at acquisition) loads as it is after a guard checks its rows. Any other header stops the load. The key is
read from Parameter Store at use, held in memory and never written or logged; every error carries a fixed code and no value.

The bronze job creates the configured key version once, when it is missing, at the first transform that needs it (``ensure_key``:
a create without overwrite, so a version that exists is never changed and a second creator is refused and reads the winner's key. Only the key's name
appears in an error, never a value.
"""

from __future__ import annotations

import base64
import json
import os
import re
import secrets
import threading
import time
import unicodedata
from collections.abc import Callable, Collection, Iterator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from scripts import data_key
from scripts import pseudonym_core as pseudonymize
from scripts.lakehouse.file_readers import open_rows
from scripts.lakehouse.task_capacity import running_project
from scripts.pseudonym_core import KeyReader, PseudonymizationError
from scripts.sdk_logs import guard_client, quiet_sdk_logs, request_deadline

POLICY_PATH = Path("config/lakehouse/person_policies.json")
KEY_WAIT_SECONDS = 10.0
KEY_POLL_SECONDS = 0.25
# What a policy file that cannot be used raises: no file or text, a wrong type or field, and a pattern that is wrong, too large or nested too deep.
POLICY_ERRORS = (OSError, ValueError, LookupError, TypeError, AttributeError, re.PatternError, OverflowError, RecursionError)


class PersonFieldError(ValueError):
    """The policy cannot be applied. The message holds a fixed code or a table name, never a source value or a key."""


@dataclass(frozen=True)
class Protected:
    """The header the loader reads after protection and the counts of what the policy did."""

    headers: list[str]
    stats: dict[str, int]


def one_key_each(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """An object of the policy file. A key given twice is refused without its text: Python would keep the last policy and lose the first in silence."""
    found = dict(pairs)
    if len(found) != len(pairs):
        raise PersonFieldError("an object holds a key twice")
    return found


def check_entry(entry: Any) -> None:
    """Validate the policies, the guards or the sheet rule of one table. A refusal holds a fixed text only."""
    if "blocked" in entry:
        if set(entry) != {"blocked"} or not isinstance(entry["blocked"], str):
            raise PersonFieldError("person policy entry invalid")
        return
    if set(entry) == {"reason", "sheet_cells"}:
        check_sheet_rule(entry["sheet_cells"])
        return
    if set(entry) != {"reason", "policies", "unchanged"} or not entry["policies"]:
        raise PersonFieldError("person policy entry invalid")
    for policy in entry["policies"]:
        pseudonymize.validate_policy(policy)
    for layout in entry["unchanged"]:
        pseudonymize.validate_condition(layout["guard"], layout["headers"])


@lru_cache(maxsize=4)
def read_policies(path: Path) -> dict[str, Any]:
    """Read the policy file and validate every policy and guard with the pseudonymization rules; a bad file stops the load.

    Every failure is one ``PersonFieldError`` with the file name, the position of the table and a fixed text or the class name of the problem. It is raised
    outside the handler, because a parser error holds the whole text of the file.
    """
    place = path.name
    try:
        document = json.loads(path.read_text(), object_pairs_hook=one_key_each)
        if set(document) != {"version", "key_version", "tables"} or document["version"] != 1 or not pseudonymize.KEY_VERSION.fullmatch(document["key_version"]):
            raise PersonFieldError("person policy file invalid")
        for position, entry in enumerate(document["tables"].values(), 1):
            place = f"{path.name}: policy table {position}"
            check_entry(entry)
        return dict(document)
    except (PersonFieldError, PseudonymizationError) as error:
        problem = str(error)
    except POLICY_ERRORS as error:
        problem = type(error).__name__
    raise PersonFieldError(f"{place}: {problem}")


def load_policies(path: Path = POLICY_PATH) -> dict[str, Any]:
    """The per-table entries of the reviewed policy file."""
    return dict(read_policies(path)["tables"])


def check_tables(tables: Collection[str], path: Path = POLICY_PATH) -> None:
    """Refuse a policy, a blocked one too, whose name is not exactly that of a table of the bronze table map: the load finds a policy by that name."""
    for position, table in enumerate(load_policies(path), 1):
        if table not in tables:
            raise PersonFieldError(f"{path.name}: policy table {position} is not a table of the bronze table map")


def refuse_blocked(table: str, path: Path = POLICY_PATH) -> None:
    """Stop a load into a table that has no reviewed policy yet."""
    entry = load_policies(path).get(table)
    if entry is not None and "blocked" in entry:
        raise PersonFieldError(f"{table}: no reviewed person-field policy; {entry['blocked']}")


def ssm_client() -> Any:
    """A bounded Parameter Store client over the task's own identity."""
    import boto3

    try:
        return boto3.client("ssm", config=Config(**pseudonymize.CLIENT_OPTIONS))
    except BotoCoreError:
        raise PseudonymizationError("aws_settings_invalid") from None


def within[T](end: float, call: Callable[[], T], what: str) -> T:
    """Run ``call`` in a thread and wait for it until the monotonic time ``end``; an answer that comes later is never accepted.

    A call that is still running at ``end`` is abandoned and ends by its own request limits; its late result is dropped. No call starts after ``end``.
    The call's own errors reach the caller unchanged.
    """
    remaining = end - time.monotonic()
    if remaining <= 0:
        raise PersonFieldError(f"{what} did not start before its deadline")
    outcome: list[T] = []
    failure: list[BaseException] = []

    def work() -> None:
        try:
            with request_deadline(end):
                outcome.append(call())
        except BaseException as error:
            failure.append(error)

    thread = threading.Thread(target=work, name="key-call", daemon=True)
    thread.start()
    thread.join(remaining)
    if time.monotonic() > end or not (outcome or failure):
        raise PersonFieldError(f"{what} did not finish before its deadline")
    if failure:
        raise failure[0]
    return outcome[0]


def check_present(name: str, version: str, value: str) -> None:
    """A value that exists must be a key the loader accepts; the refusal names the secret and a fixed code, never the value."""
    try:
        pseudonymize.load_key(version, lambda _version: value)
    except PseudonymizationError as error:
        raise PersonFieldError(f"the pseudonym key {name} is present but not a usable key: {error}") from None


def ensure_key(client: Any, project: str, version: str | None = None, path: Path = POLICY_PATH, wait: float = KEY_WAIT_SECONDS) -> bool:
    """Create the key version when it is confirmed absent and return true when this call created it.

    The version is ``version``, else the ``key_version`` of the person policy file. Only an explicit "does not exist" answer is absence. A record that exists
    must hold a key the loader accepts, or the start stops before any write; an answer that is not a clean record also stops it. The create has no overwrite,
    so a second creator is refused and reads the key that won. One budget of ``wait`` seconds covers every read and the create: no call starts after it, none
    is waited for past it, no request is sent after it (the client's gate refuses a retry of an abandoned call) and an answer that arrives later is not
    accepted. The create names the data key, and without ``DATA_KEY_ARN`` it is refused. A denied or failed create stops with the key's name and the error code,
    never a value. The SDK's DEBUG log of the create and of each read is switched off, because it holds the key. The key is 32 random bytes as URL-safe base64,
    the text ``load_key`` decodes.
    """
    version = read_policies(path)["key_version"] if version is None else version
    name = pseudonymize.key_name(version, project)
    guard_client(client)
    reader = pseudonymize.parameter_store_reader(client, project)
    end = time.monotonic() + wait

    def read() -> str | None:
        try:
            return within(end, lambda: reader(version), f"reading the pseudonym key {name}")
        except PseudonymizationError as error:
            raise PersonFieldError(f"the pseudonym key {name} cannot be read: {error}") from None

    def create() -> None:
        with quiet_sdk_logs():
            client.put_parameter(
                Name=name,
                Value=base64.urlsafe_b64encode(secrets.token_bytes(pseudonymize.KEY_BYTES)).decode(),
                Type="SecureString",
                Tier="Standard",
                Overwrite=False,
                Tags=[{"Key": "Project", "Value": project}],
                **data_key.parameter_arguments(),
            )

    found = read()
    if found is not None:
        check_present(name, version, found)
        return False
    try:
        data_key.parameter_arguments()  # refused here, before any request, in this module's own words
    except data_key.DataKeyError as error:
        raise PersonFieldError(f"the pseudonym key {name} cannot be created: {error}") from None
    created = True
    try:
        within(end, create, f"creating the pseudonym key {name}")
    except ClientError as error:
        code = str(error.response.get("Error", {}).get("Code") or "ClientError")
        if code != "ParameterAlreadyExists":
            raise PersonFieldError(f"the pseudonym key {name} could not be created: {code}") from None
        created = False
    except BotoCoreError as error:
        raise PersonFieldError(f"the pseudonym key {name} could not be created: {type(error).__name__}") from None
    while (found := read()) is None:
        if time.monotonic() >= end:
            raise PersonFieldError(f"the pseudonym key {name} cannot be read after its create")
        time.sleep(min(KEY_POLL_SECONDS, max(0.0, end - time.monotonic())))
    check_present(name, version, found)
    return created


ENSURED: set[str] = set()
ENSURE_LOCK = threading.Lock()


def parameter_store_reader(version: str | None = None) -> KeyReader:
    """A reader of the pseudonym key over the task's own identity, after the key version that the caller's policy selects exists.

    ``version`` is the ``key_version`` of the policy that a transform applies; without it the configured one is used. The first transform of a process that
    needs a key version creates it when it is missing, and success is remembered by the key's name, so another version is ensured
    on its own. A run that never transforms a table that needs the key, such as one whose metadata is unchanged, reads and writes nothing.
    """
    client = ssm_client()
    selected = read_policies(POLICY_PATH)["key_version"] if version is None else version
    project = running_project(os.environ)
    name = pseudonymize.key_name(selected, project)
    with ENSURE_LOCK:
        if name not in ENSURED:
            ensure_key(client, project, selected)
            ENSURED.add(name)
    return pseudonymize.parameter_store_reader(client, project)


def stored_rows(rows_path: Path, headers: list[str]) -> Iterator[tuple[int, dict[str, str]]]:
    """Yield (row number, cells by header) for each line of the JSON Lines rows the CSV reader wrote."""
    with rows_path.open(encoding="ascii") as handle:
        for line in handle:
            record = json.loads(line)
            yield record["r"], dict(zip(headers, record["v"], strict=True))


def check_guard(guard: dict, headers: list[str], rows_path: Path, table: str) -> None:
    """Every row of an unchanged layout must hold the guard's selecting value, so a clinician or an individual cannot enter through a filtered layout."""
    for _, row in stored_rows(rows_path, headers):
        if pseudonymize.selects(guard, row[guard["column"]]) is not True:
            raise PersonFieldError(f"{table}: a row of the unchanged layout fails its guard")


def transform_rows(policy: dict, key_version: str, reader: KeyReader, headers: list[str], rows_path: Path) -> Protected:
    """Rewrite the JSON Lines rows through the policy and return the new header and counts; the key is read first and the rows are replaced atomically."""
    key = pseudonymize.load_key(key_version, reader)
    scan = pseudonymize.scan_rows(policy, (row for _, row in stored_rows(rows_path, headers)))
    statistics, seen = pseudonymize.new_statistics(policy)
    staging = rows_path.with_name(rows_path.name + ".protected")
    try:
        with open_rows(staging) as sink:
            for number, row in stored_rows(rows_path, headers):
                cells = pseudonymize.convert_row(policy, key, key_version, row, scan, statistics, seen)
                sink.write(json.dumps({"r": number, "v": cells}, ensure_ascii=True) + "\n")
        os.replace(staging, rows_path)
    finally:
        staging.unlink(missing_ok=True)
    stats = {"person_rows": statistics["rows"], "person_cells_blanked": statistics["blanked"], "person_cells_scrubbed": statistics["scrubbed"]}
    stats.update({f"person_{name}": count for name, count in statistics["written"].items()})
    return Protected(pseudonymize.output_headers(policy), stats)


def protect(table: str, headers: list[str], labels: list[str | None], rows_path: Path, keys: KeyReader | None, path: Path = POLICY_PATH) -> Protected | None:
    """Apply the table's policy to the rows at ``rows_path``; None when the table has no policy or the layout loads unchanged.

    Any error leaves the caller to remove the rows file, which still holds the published values.
    """
    document = read_policies(path)
    entry = document["tables"].get(table)
    if entry is None:
        return None
    refuse_blocked(table, path)
    for policy in entry["policies"]:
        if policy["headers"] == headers:
            if any(label is not None for label in labels):
                raise PersonFieldError(f"{table}: a label row cannot be protected")
            return transform_rows(
                policy, document["key_version"], keys if keys is not None else parameter_store_reader(document["key_version"]), headers, rows_path
            )
    for layout in entry["unchanged"]:
        if layout["headers"] == headers:
            check_guard(layout["guard"], headers, rows_path, table)
            return None
    raise PersonFieldError(f"{table}: the header matches no reviewed layout of the person-field policy")


EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
PHONE = re.compile(r"(?<!\d)(?:\(\d{3}\)\s?|\d{3}[-.\s])\d{3}[-.\s]\d{4}(?!\d)")


def check_sheet_columns(rule: dict, header: list[str]) -> None:
    """Every personal-looking column is pseudonymized, emptied or reviewed as not personal, and every column the rules name is present."""
    pattern = re.compile(rule["personal_pattern"])
    reviewed = {*rule["blank_columns"], *rule["name_columns"], *rule["not_personal_columns"]}
    if any(pattern.search(column.upper()) and column not in reviewed for column in header):
        raise PersonFieldError("unreviewed personal-looking column in a data sheet")
    owner = rule["individual_owner"]
    needed = {*rule["blank_columns"], *rule["name_columns"], *owner["blank_columns"], owner["column"], owner["name_column"]}
    if not needed <= set(header):
        raise PersonFieldError("a column named by the sheet person rules is missing from a data sheet")
    known = owner.get("known_types")
    if not isinstance(known, list) or not known or not all(isinstance(item, str) for item in known) or owner["equals"] not in known:
        raise PersonFieldError("the sheet person rules do not list the reviewed owner types")
    if len({owner_type_key(item) for item in known}) != len(known):
        raise PersonFieldError("two reviewed owner types read the same once their spelling is normalized")


def check_sheet_rule(rule: dict) -> None:
    """The reviewed layouts of a workbook table: unique sheet names holding the data sheets, and a complete header that passes the column review."""
    layouts = rule.get("layouts")
    shape = rule.get("pseudonym")
    if not isinstance(shape, dict) or set(shape) != {"kind", "namespace"} or shape["kind"] != "name" or not isinstance(shape["namespace"], str):
        raise PersonFieldError("person policy entry invalid (workbook pseudonym rule)")
    if pseudonymize.NAME_PATTERN.fullmatch(shape["namespace"]) is None:
        raise PersonFieldError("person policy entry invalid (workbook pseudonym namespace)")
    if not isinstance(layouts, list) or not layouts:
        raise PersonFieldError("person policy entry invalid (no reviewed workbook layout)")
    for layout in layouts:
        sheets, header = layout.get("sheets"), layout.get("header")
        valid = (
            set(layout) == {"layout_id", "years", "sheets", "header"}
            and isinstance(sheets, list)
            and isinstance(header, list)
            and len(set(sheets)) == len(sheets)
            and len(set(header)) == len(header)
            and set(rule["data_sheets"]) <= set(sheets)
        )
        if not valid:
            raise PersonFieldError("person policy entry invalid (workbook layout)")
        check_sheet_columns(rule, header)


def owner_type_key(value: str | None) -> str:
    """The owner type in one spelling: compatibility-normalized, case-folded, with every run of white space (a no-break space too) as one space."""
    return " ".join(unicodedata.normalize("NFKC", value or "").split()).casefold()


def is_individual_owner(owner: dict, row: dict[str, str | None]) -> bool:
    """True for a row whose owner cells are protected: an individual owner, or a row with no owner type.

    A blank, null or white space type cannot show that the owner is an organisation, so the row is read like the individual type: its owner name joins the
    scrub names and its owner name, city and ZIP are replaced (empty cells stay empty). A type that is neither blank nor in the reviewed set stops the load.
    """
    found = owner_type_key(row.get(owner["column"]))
    if not found or found == owner_type_key(owner["equals"]):
        return True
    if found not in {owner_type_key(item) for item in owner["known_types"]}:
        raise PersonFieldError("a data row holds an owner type outside the reviewed set")
    return False


def is_empty(value: str | None) -> bool:
    return value is None or value == ""


def reviewed_layout(rule: dict, records: list[dict]) -> dict:
    """The one reviewed layout whose sheet names and data sheet headers the workbook holds exactly; any other workbook stops the load.

    Cells beyond the reviewed header must be empty in the header row and in every data row. The label rows keep the reviewed exception.
    """
    found = list(dict.fromkeys(record["s"] for record in records))
    candidates = [layout for layout in rule["layouts"] if layout["sheets"] == found]
    if not candidates:
        raise PersonFieldError("the workbook sheets differ from every reviewed layout")
    top = {record["s"]: record["c"] for record in records if record["w"] == 1 and record["s"] in rule["data_sheets"]}
    layout = next((c for c in candidates if all(top.get(sheet, [])[: len(c["header"])] == c["header"] for sheet in rule["data_sheets"])), None)
    if layout is None:
        raise PersonFieldError("the data sheet header matches no reviewed layout")
    width, label_rows = len(layout["header"]), rule["label_rows"]
    for record in records:
        checked = record["s"] in rule["data_sheets"] and (record["w"] == 1 or record["w"] > 1 + label_rows)
        if checked and not all(is_empty(value) for value in record["c"][width:]):
            raise PersonFieldError("a data sheet holds a nonempty cell beyond the header of its reviewed layout")
    return dict(layout)


def is_pseudonym(value: str | None) -> bool:
    """True for a cell that already holds a pseudonym: a second pass leaves it alone and never reads it as a name."""
    return value is not None and pseudonymize.PSEUDONYM_FORMAT.fullmatch(value.strip()) is not None


def name_forms(value: str | None) -> set[tuple[str, ...]]:
    """The scrub word sequences of one name cell: the whole name and, with a middle part, the first and last words. A null, blank or pseudonym cell has none."""
    if value is None or not value.strip() or is_pseudonym(value):
        return set()
    words = pseudonymize.scrub_name_words(value)
    if not words:
        return set()
    return {words, (words[0], words[-1])} if len(words) > 2 else {words}


def sheet_names(rule: dict, records: list[dict], headers: dict[str, list[str]]) -> set[tuple[str, ...]]:
    """Every administrator, preparer and individual owner name in the data rows, as scrub word sequences."""
    owner = rule["individual_owner"]
    names: set[tuple[str, ...]] = set()
    for record in records:
        header = headers.get(record["s"])
        if header is None or record["w"] <= 1 + rule["label_rows"]:
            continue
        row = dict(zip(header, record["c"], strict=False))
        sources = [row.get(column) for column in rule["name_columns"]]
        if is_individual_owner(owner, row):
            sources.append(row.get(owner["name_column"]))
        for value in sources:
            names.update(name_forms(value))
    try:
        pseudonymize.refuse_short_values(names, set())
    except PseudonymizationError as error:
        raise PersonFieldError(f"a person name is too short to match safely ({error})") from None
    return names


def protect_sheets(table: str, rows_path: Path, keys: KeyReader | None = None, path: Path = POLICY_PATH) -> dict[str, int]:
    """Protect the person cells of a workbook's JSON Lines sheet rows in place and return the counts; {} when the table has no sheet policy.

    Administrator, report preparer and individual owner names become keyed pseudonyms (the HMAC, key and normalization of the CMS owners and ONC person fields)
    in the cell they were in. Phone, street address and an individual owner's address, city and ZIP are emptied, as CMS empties an individual owner's address.
    An email, a phone number or a collected name inside any other cell replaces that cell. Only a workbook whose sheets and data sheet headers match a reviewed
    layout loads; any other sheet, header or cell beyond the header stops the load before the file is touched, and so does a key that cannot be read. A
    changed cell keeps its position and type, so the cell arrays stay aligned: the sheet row shape has no column for a pseudonym. Any error leaves the caller
    to remove the rows file.
    """
    document = read_policies(path)
    entry = document["tables"].get(table)
    if entry is None:
        return {}
    refuse_blocked(table, path)
    rule = entry.get("sheet_cells")
    if rule is None:
        return {}
    replacement = rule["replacement"]
    records = [json.loads(line) for line in rows_path.read_text(encoding="ascii").splitlines()]
    layout = reviewed_layout(rule, records)
    headers = {sheet: list(layout["header"]) for sheet in rule["data_sheets"]}
    index = pseudonymize.index_names(sheet_names(rule, records, headers))
    key_version, shape = document["key_version"], rule["pseudonym"]
    key = pseudonymize.load_key(key_version, keys if keys is not None else parameter_store_reader(key_version))
    owner = rule["individual_owner"]
    stats = {"person_cells_replaced": 0, "person_cells_blanked": 0, "person_name_cells_pseudonymized": 0, "person_individual_owner_rows": 0}
    for record in records:
        header = headers.get(record["s"])
        data_row = header is not None and record["w"] > 1 + rule["label_rows"]
        row = dict(zip(header, record["c"], strict=False)) if header is not None else {}
        individual = data_row and is_individual_owner(owner, row)
        stats["person_individual_owner_rows"] += int(individual)
        names = {*rule["name_columns"], *([owner["name_column"]] if individual else [])} if data_row else set()
        blanks = {*rule["blank_columns"], *(owner["blank_columns"] if individual else [])} if data_row else set()
        cells = record["c"]
        for position, value in enumerate(cells):
            text = value or ""
            column = header[position] if header is not None and position < len(header) else ""
            if value == replacement or not text.strip() or is_pseudonym(text):
                continue
            if column in names:
                parts = pseudonymize.normalized_parts(shape["kind"], [text])
                cells[position] = "" if parts is None else pseudonymize.derive(key, key_version, shape["namespace"], shape["kind"], parts)
                stats["person_name_cells_pseudonymized" if parts is not None else "person_cells_blanked"] += 1
            elif column in blanks:
                cells[position] = ""
                stats["person_cells_blanked"] += 1
            elif EMAIL.search(text) or PHONE.search(text) or (index and pseudonymize.contains_name(text, index)):
                cells[position] = replacement
                stats["person_cells_replaced"] += 1
    staging = rows_path.with_name(rows_path.name + ".protected")
    try:
        with open_rows(staging) as sink:
            for record in records:
                sink.write(json.dumps(record, ensure_ascii=True) + "\n")
        os.replace(staging, rows_path)
    finally:
        staging.unlink(missing_ok=True)
    return stats
