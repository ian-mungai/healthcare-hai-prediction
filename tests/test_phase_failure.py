"""The failure record a host job writes and the launcher validates: closed, with a checked phase, codes of a fixed vocabulary and numeric facts only.

No stderr text, exception message or log line is ever part of it. The job side (``scripts/phase_failure.py``) and the launcher side
(``orchestration/ecs_adapter.py``, which the Airflow image mounts and which cannot import the job side) are separate modules, so these cases keep the two
equal."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, get_args

import pytest

from orchestration import ecs_adapter
from scripts import phase_failure
from scripts.infrastructure import startup_check
from scripts.lakehouse import task_capacity
from tests.failure_support import engine_facts
from tests.support import check

# Values of the shapes that must never be kept are built from parts, so no scanner reads them as real secrets in this file.
ACCESS_KEY = "AK" + "IA" + "ABCDEFGH" + "IJKLMNOP"
ASSIGNMENT = "pass" + "word=" + "hunter2"
BEARER = "Author" + "ization: Bearer synthetic.jwt.value"
BUCKET = "s3://synthetic-private-bucket/object"
ROW_VALUE = "SYNTHETIC_ROW_VALUE_42"
HOSTILE = [
    ACCESS_KEY,
    ACCESS_KEY[:8] + "\n" + ACCESS_KEY[8:],
    "".join(f"%{ord(letter):02x}" for letter in ACCESS_KEY),
    ASSIGNMENT,
    BEARER,
    BUCKET,
    "Conversion Error: could not convert string " + ROW_VALUE + " to DOUBLE",
    "https://synthetic-private-bucket.s3.amazonaws.com/object?X-Amz-Signature=synthetic.signature.value",
    "%31" * 12,
    "111111\n111111",
    "arn:aws:ecs:us-west-2:" + "1" * 12 + ":task/example",
]
FACTS = dict(engine_facts())
GOOD: dict[str, Any] = {"v": 1, "phase": "build", "codes": ["capacity_engine_floor"], "facts": FACTS}


def marker(record: object) -> str:
    return phase_failure.MARKER + json.dumps(record, sort_keys=True, separators=(",", ":"))


def test_a_record_round_trips_from_the_writer_to_the_reader() -> None:
    written = phase_failure.line(phase_failure.record("build", ["capacity_engine_floor"], engine_facts()))
    check(written.startswith(phase_failure.MARKER) and "\n" not in written, f"one line: {written!r}")
    check(
        ecs_adapter.parse_failure_line(written) == {"v": 1, "phase": "build", "codes": ["capacity_engine_floor"], "facts": GOOD["facts"]},
        "the reader returns the record",
    )
    check(ecs_adapter.failure_from_tail("noise\n" + written + "\nlater noise\n") is not None, "the reader finds it in a tail")


def test_the_last_valid_record_of_a_tail_wins_and_an_invalid_one_never_does() -> None:
    first = phase_failure.line(phase_failure.record("pin", ["polaris_unreachable"]))
    second = phase_failure.line(phase_failure.record("build", ["dbt_extension_missing"]))
    check((ecs_adapter.failure_from_tail("\n".join([first, "x", second])) or {})["phase"] == "build", "the last valid record wins")
    forged = marker({**GOOD, "codes": ["Not A Code"]})
    check((ecs_adapter.failure_from_tail("\n".join([first, forged])) or {})["phase"] == "pin", "an invalid last record is skipped, never repaired")


@pytest.mark.parametrize("text", HOSTILE)
def test_text_in_any_field_of_a_marker_is_rejected_and_never_persisted(text: str) -> None:
    for record in (
        {**GOOD, "phase": text},
        {**GOOD, "codes": [text]},
        {**GOOD, "facts": {"memory": text}},
        {**GOOD, "facts": {text: 1}},
        {**GOOD, "reason": text},
        {**GOOD, "container": text},
    ):
        check(ecs_adapter.parse_failure_line(marker(record)) is None, f"a record that carries text is rejected: {record}")
    for lines in (text, "\n".join([text, text]), "error: " + text, text.replace("\n", "\r\n")):
        check(ecs_adapter.failure_from_tail(lines) is None, f"a plain log line is never a record: {lines!r}")


@pytest.mark.parametrize(
    "record",
    [
        {**GOOD, "v": 2},
        {**GOOD, "v": True},
        {"v": 1, "phase": "build", "codes": ["capacity_engine_floor"]},
        {**GOOD, "codes": []},
        {**GOOD, "codes": ["capacity_engine_floor"] * 2},
        {**GOOD, "codes": ["phase_failed"] * 9},
        {**GOOD, "codes": "capacity_engine_floor"},
        {**GOOD, "facts": {"memory": 1.5}},
        {**GOOD, "facts": {"memory": True}},
        {**GOOD, "facts": {"memory": 1 << 70}},
        {**GOOD, "facts": {"not_a_fact": 1}},
        {**GOOD, "facts": []},
        {**GOOD, "phase": "BUILD"},
    ],
)
def test_a_record_off_the_schema_is_rejected(record: object) -> None:
    check(ecs_adapter.parse_failure_line(marker(record)) is None, f"{record} is not a closed record")


def test_a_line_that_is_not_one_json_object_is_rejected() -> None:
    for text in (phase_failure.MARKER + "{not json", phase_failure.MARKER + "[1]", phase_failure.MARKER + json.dumps(GOOD) + " trailing", phase_failure.MARKER):
        check(ecs_adapter.parse_failure_line(text) is None, f"{text!r}")


def test_the_writer_keeps_only_the_closed_parts_of_an_error() -> None:
    class Tagged(RuntimeError):
        failure_codes = ("capacity_engine_floor",)
        failure_facts = {"memory": 5, "message": ASSIGNMENT, "available": "text", "extra": 1}

    found = phase_failure.record_for("build", Tagged(ASSIGNMENT))
    check(found["codes"] == ["unexpected_error"] and found["facts"] == {}, f"facts that the capacity module did not measure are never kept: {found}")
    check(ASSIGNMENT not in json.dumps(found), "the message of the error is never read")
    check(phase_failure.record_for("not a phase", KeyError(ASSIGNMENT))["phase"] == "unknown", "a phase that is not on the list is unknown")
    check(phase_failure.record_for("build", KeyError(ASSIGNMENT))["codes"] == ["key_error"], "a known class gives its category")

    class Odd(Exception):
        pass

    check(phase_failure.record_for("build", Odd(BUCKET))["codes"] == ["unexpected_error"], "any other class is one safe category")
    check(phase_failure.record_for("build", Odd())["facts"] == {}, "a job has no facts of its own")


def test_a_failure_that_names_no_error_is_a_generic_phase_failure_with_no_facts() -> None:
    check(phase_failure.record_for("build", None) == {"v": 1, "phase": "build", "codes": ["phase_failed"], "facts": {}}, "generic record")


def test_the_two_sides_share_one_vocabulary() -> None:
    check(phase_failure.MARKER == ecs_adapter.FAILURE_MARKER, "the marker")
    check(tuple(phase_failure.PHASES) == tuple(ecs_adapter.FAILURE_PHASES), "the phase names")
    check(tuple(phase_failure.CODES) == tuple(ecs_adapter.FAILURE_CODES), "the codes")
    check(frozenset(phase_failure.FACTS) == frozenset(ecs_adapter.FAILURE_FACTS), "the numeric facts")
    check(set(ecs_adapter.FAILURE_TEMPLATES) == set(ecs_adapter.FAILURE_CODES), "every code has a template")
    check(frozenset(phase_failure.LINE_FACTS) == frozenset(ecs_adapter.FAILURE_LINE_FACTS), "the facts a job may write")


def test_the_startup_check_codes_that_can_fail_are_all_in_the_vocabulary() -> None:
    failing = (startup_check.CODES - startup_check.PASSING) | startup_check.EITHER
    check(failing <= set(phase_failure.CODES), f"startup codes missing from the vocabulary: {sorted(failing - set(phase_failure.CODES))}")
    check(set(phase_failure.STARTUP_CODES) == failing, "the startup part of the vocabulary is exactly the failing codes")


def test_the_capacity_codes_are_the_ones_the_capacity_module_raises() -> None:
    raised = set(task_capacity.CAPACITY_CODES)
    check(raised <= set(phase_failure.CODES), "capacity codes missing from the vocabulary")
    check(set(phase_failure.CAPACITY_CODES) == raised, "the capacity part of the vocabulary")


def test_every_container_of_a_host_job_is_a_known_phase_name() -> None:
    root = Path(__file__).resolve().parents[1]
    names = {
        name
        for table in ("ecs_broker_jobs", "host_jobs")
        for job in json.loads((root / f"config/orchestration/{table}.json").read_text())["jobs"].values()
        for name in job.get("containers", {})
    }
    check(names <= set(phase_failure.PHASES), f"containers that are not on the list: {sorted(names - set(phase_failure.PHASES))}")


def test_the_startup_check_error_and_the_capacity_error_carry_their_codes_and_facts() -> None:
    error = task_capacity.CapacityError("text that must not travel", "capacity_engine_floor", {"memory": 7})
    check(error.failure_codes == ("capacity_engine_floor",) and error.failure_facts == {"memory": 7}, "capacity error")
    derived = None
    try:
        task_capacity.derive(task_capacity.Capacity(GIB := 1 << 30, "case", 4, "case", 1, "case", 100 * GIB))
    except task_capacity.CapacityError as caught:
        derived = caught
    check(derived is not None and derived.failure_codes == ("capacity_engine_floor",), "the floor refusal is tagged")
    check(
        derived is not None and set(derived.failure_facts) == {"memory", "headroom", "siblings", "sibling_reserve", "available", "engine_floor"},
        "with its numeric facts",
    )
    check(startup_check.StartupCheckError("x").failure_codes == ("startup_check_internal_error",), "an error built without codes names the internal error")
    check(startup_check.StartupCheckError("x", ("dbt_extension_missing",)).failure_codes == ("dbt_extension_missing",), "and one built with codes keeps them")


# The recorder every job entry point runs through writes a generic record for a failed job that wrote none, and never copies text.


def recorded(main: Callable[[], object], tmp_path: Path, capsys: pytest.CaptureFixture[str], argv: list[str] | None = None) -> tuple[list[str], int]:
    from scripts import resource_peaks

    previous = sys.argv
    sys.argv = argv or ["layer_run.py", "build"]
    try:
        with pytest.raises(SystemExit) as stop:
            resource_peaks.recorded(main, scratch=(tmp_path,), interval=0.02)
    finally:
        sys.argv = previous
    return capsys.readouterr().err.splitlines(), int(stop.value.code or 0)


def records_of(lines: list[str]) -> list[dict[str, object]]:
    return [found for found in (ecs_adapter.parse_failure_line(line) for line in lines) if found is not None]


@pytest.mark.parametrize("text", HOSTILE)
def test_a_failed_job_leaves_a_generic_record_and_no_text_of_its_stderr(tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str) -> None:
    def main() -> int:
        sys.stderr.write("bronze_run: step load failed: " + text + "\n")
        return 1

    lines, code = recorded(main, tmp_path, capsys)
    found = records_of(lines)
    check(code == 1 and found == [{"v": 1, "phase": "build", "codes": ["phase_failed"], "facts": {}}], f"one generic record: {found}")
    written = [line for line in lines if line.startswith(phase_failure.MARKER)]
    check(len(written) == 1 and not any(part in written[0] for part in (ROW_VALUE, "synthetic", ACCESS_KEY[:8] + "I")), f"no text of the stderr: {written}")


def test_an_exception_leaves_only_its_category(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from scripts import resource_peaks

    def main() -> int:
        raise KeyError(ASSIGNMENT + BUCKET)

    previous = sys.argv
    sys.argv = ["aws_run.py", "extract"]
    try:
        with pytest.raises(KeyError):
            resource_peaks.recorded(main, scratch=(tmp_path,), interval=0.02)
    finally:
        sys.argv = previous
    err = capsys.readouterr().err
    found = records_of(err.splitlines())
    check(found == [{"v": 1, "phase": "extract", "codes": ["key_error"], "facts": {}}], f"the class, not the message: {found}")
    check("hunter2" not in "".join(line for line in err.splitlines() if line.startswith(phase_failure.MARKER)), "no value of the exception")


def test_a_job_that_wrote_its_own_record_gets_no_second_one_and_a_success_none(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def failing() -> int:
        phase_failure.emit(phase_failure.record("build", ["dbt_extension_missing"]))
        sys.stderr.write("later noise\n")
        return 1

    lines, _ = recorded(failing, tmp_path, capsys)
    check(len(records_of(lines)) == 1 and records_of(lines)[0]["codes"] == ["dbt_extension_missing"], f"the job's own record stands alone: {lines}")
    lines, code = recorded(lambda: 0, tmp_path, capsys)
    check(code == 0 and not records_of(lines), "a success writes no record")


def test_the_stderr_tail_keeps_no_text(tmp_path: Path) -> None:
    import io

    tail = phase_failure.StderrTail(io.StringIO())
    tail.write("some text " + ASSIGNMENT + "\n" + phase_failure.line(phase_failure.record("build", ["phase_failed"])) + "\n")
    tail.finish()
    check(tail.marked and not hasattr(tail, "last") and ASSIGNMENT not in repr(vars(tail)), f"only whether a record was written is kept: {vars(tail)}")


# A training run that fitted none of its requested types names that, and the status of each unfitted type, with closed codes only: no number and no text.
OLD_CODES = 66
OLD_CODES_SHA256 = "1cae2f73a3bd615922edcab85977d5513c7f3fb23ec5d0e50eed0afbc9f652d5"


def test_the_codes_that_existed_before_the_training_codes_are_unchanged_and_keep_their_order() -> None:
    import hashlib

    before = phase_failure.CODES[:OLD_CODES]
    check(
        len(before) == OLD_CODES and hashlib.sha256("\n".join(before).encode()).hexdigest() == OLD_CODES_SHA256, "an earlier code changed, moved or was removed"
    )
    added = (*phase_failure.TRAINING_CODES, *phase_failure.PUBLISHER_CODES, *phase_failure.EVIDENCE_CODES, "unknown_code")
    check(phase_failure.CODES[OLD_CODES:] == added, "the training, publisher, evidence and fallback codes are the only additions and come last, in that order")
    reader = (*ecs_adapter.FAILURE_TRAINING_CODES, *ecs_adapter.FAILURE_PUBLISHER_CODES, *ecs_adapter.FAILURE_EVIDENCE_CODES, "unknown_code")
    check(tuple(ecs_adapter.FAILURE_CODES[OLD_CODES:]) == reader, "the reader adds the same codes")


def test_the_training_codes_come_from_the_types_and_statuses_of_a_training_run() -> None:
    from orchestration import training_contract
    from scripts.training.models.common import Status

    unfitted = {status for status in get_args(Status) if status != "fitted"}
    check(set(phase_failure.TRAINING_STATUSES) == unfitted == set(ecs_adapter.FAILURE_TRAINING_STATUSES), "the unfitted statuses of a model slot")
    check(
        tuple(phase_failure.TRAINING_TYPES) == tuple(name.lower() for name in training_contract.HAI_TYPES) == tuple(ecs_adapter.FAILURE_TRAINING_TYPES),
        "the types",
    )
    check(phase_failure.TRAINING_CODES[0] == "nothing_fitted" and len(phase_failure.TRAINING_CODES) == 1 + 6 * 3, f"{phase_failure.TRAINING_CODES}")
    check(len(set(phase_failure.CODES)) == len(phase_failure.CODES), "a code is listed twice")


def test_a_run_that_fitted_nothing_writes_the_code_and_the_status_of_each_type_and_the_reader_returns_them() -> None:
    codes = phase_failure.nothing_fitted_codes({"HAI_2": "not_converged", "HAI_1": "not_estimable", "HAI_6": "not_run"})
    check(codes == ("nothing_fitted", "hai_1_not_estimable", "hai_2_not_converged", "hai_6_not_run"), f"the code first, then the types in order: {codes}")
    written = phase_failure.line(phase_failure.record("train", codes))
    found = ecs_adapter.parse_failure_line(written)
    check(found == {"v": 1, "phase": "train", "codes": list(codes), "facts": {}}, f"the reader returns the closed record: {found}")
    check(
        len(phase_failure.nothing_fitted_codes({f"HAI_{number}": "not_estimable" for number in range(1, 7)})) == 7 <= phase_failure.MAX_CODES, "six types fit"
    )
    if found is None:
        raise AssertionError("the record was not read")
    stored = ecs_adapter.stored_failure({**found, "facts": {"exit_code": 1}, "container": "train", "source": "job"})
    message = ecs_adapter.render_failure(stored)
    check(
        message == "phase train failed in container train: no requested type was fitted; HAI_1 is not estimable; HAI_2 is not converged; HAI_6 was not run",
        message,
    )


def test_the_codes_of_an_error_tagged_by_the_training_runner_are_kept_and_its_text_is_not() -> None:
    class Unfitted(RuntimeError):
        failure_codes = phase_failure.nothing_fitted_codes({"HAI_1": "not_estimable"})

    found = phase_failure.record_for("train", Unfitted(ASSIGNMENT))
    check(found == {"v": 1, "phase": "train", "codes": ["nothing_fitted", "hai_1_not_estimable"], "facts": {}}, f"{found}")
    check(ASSIGNMENT not in json.dumps(found), "the message of the error is never read")


def test_an_unknown_training_code_a_status_that_was_fitted_and_a_number_are_still_not_kept() -> None:
    for codes, read in (
        (["nothing_fitted", "hai_7_not_estimable"], ["nothing_fitted", "unknown_code"]),
        (["hai_1_fitted"], ["unknown_code"]),
        (["nothing_fitted", "hai_1_not_estimable_"], ["nothing_fitted", "unknown_code"]),
        (["NOTHING_FITTED"], None),
        (["nothing fitted"], None),
    ):
        found = ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "train", "codes": codes, "facts": {}}))
        check(
            (found or {}).get("codes") == read,
            f"the reader keeps the listed codes of {codes} and names the rest unknown, or rejects a name that is not a code: {found}",
        )
        listed = [code for code in codes if code in phase_failure.CODES]
        check(phase_failure.record("train", codes)["codes"] == (listed or ["unexpected_error"]), f"the writer keeps only the listed codes of {codes}")
    for facts in ({"memory": 5}, {"types": 1}, {"siblings": 1}):
        check(
            ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "train", "codes": ["nothing_fitted"], "facts": facts})) is None,
            f"a number {facts} is refused",
        )
    check(
        ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "train", "codes": ["nothing_fitted"] + ["hai_1_not_run"] * 2, "facts": {}})) is None, "a repeat"
    )
    check(
        ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "train", "codes": ["nothing_fitted", *(phase_failure.TRAINING_CODES[1:9])], "facts": {}}))
        is None,
        "more than the limit",
    )


# The evidence check of a publisher run names why it failed with closed codes only: one for each fixed reason a unit did not complete, one for each sort of
# problem of the check and ``evidence_other`` for anything else. No unit key, object key, number or text of a job is in any of them.
UNIT_KEY = "a" * 64
CHECK_FAILED = "phase check failed in container run: check error"


def test_the_evidence_and_publisher_codes_are_one_closed_list_in_the_writer_and_the_reader() -> None:
    check(tuple(phase_failure.EVIDENCE_CODES) == tuple(ecs_adapter.FAILURE_EVIDENCE_CODES), "the evidence codes")
    check(tuple(phase_failure.PUBLISHER_CODES) == tuple(ecs_adapter.FAILURE_PUBLISHER_CODES), "the publisher codes")
    check(all(code.startswith("evidence_") for code in phase_failure.EVIDENCE_CODES) and phase_failure.EVIDENCE_CODES[-1] == "evidence_other", "the shape")
    check(len(phase_failure.EVIDENCE_CODES) > phase_failure.MAX_CODES, "more evidence codes than a record holds, so the order of the list decides what is kept")
    check(set(phase_failure.EVIDENCE_CODES) <= set(phase_failure.CODES) and set(phase_failure.PUBLISHER_CODES) <= set(phase_failure.CODES), "all are in CODES")
    check(len(set(phase_failure.CODES)) == len(phase_failure.CODES), "a code is listed twice")
    for code in (*phase_failure.EVIDENCE_CODES, *phase_failure.PUBLISHER_CODES):
        check(ecs_adapter.FAILURE_TEMPLATES[code] != code.replace("_", " "), f"{code} has a template of its own")


def test_a_unit_reason_gets_its_own_code_and_a_reason_that_is_not_listed_gets_the_other_code() -> None:
    check(phase_failure.evidence_code("html_instead_of_data") == "evidence_html_instead_of_data", "the reason a failed unit of the publisher log names")
    for reason, code in (
        ("http_429", "evidence_http_429"),
        ("http_404", "evidence_http_client_error"),
        ("http_503", "evidence_http_server_error"),
        ("http_302", "evidence_http_other_status"),
        ("HTTPError", "evidence_http_error"),
        ("TimeoutError", "evidence_timeout"),
        ("api_validation_KeyError", "evidence_api_validation"),
        ("other", "evidence_other"),
    ):
        check(phase_failure.evidence_code(reason) == code, f"{reason} gives {code}: {phase_failure.evidence_code(reason)}")
    for text in (*HOSTILE, f"unit {UNIT_KEY}: the record differs", "", "evidence_html_instead_of_data", "html_instead_of_data ", "http_4040"):
        check(phase_failure.evidence_code(text) == "evidence_other", f"{text!r} is not a listed reason")


@pytest.mark.parametrize("text", HOSTILE)
def test_no_text_of_a_problem_reaches_a_check_failure_record(text: str) -> None:
    codes = ("check_error", *phase_failure.evidence_codes([text, "html_instead_of_data"]))
    found = phase_failure.record("check", codes)
    check(found["codes"] == ["check_error", "evidence_html_instead_of_data", "evidence_other"], f"{found}")
    check(text not in json.dumps(found) and ecs_adapter.parse_failure_line(phase_failure.line(found)) == found, "no text, and the reader returns the record")


def test_the_evidence_codes_are_deduplicated_and_in_the_order_of_the_list_whatever_the_order_of_the_problems() -> None:
    reasons = ["paused_not_attempted", "html_instead_of_data", "versions_changed", "html_instead_of_data", "something that is not listed"]
    expected = ("evidence_versions_changed", "evidence_html_instead_of_data", "evidence_paused_not_attempted", "evidence_other")
    check(phase_failure.evidence_codes(reasons) == expected, f"{phase_failure.evidence_codes(reasons)}")
    check(phase_failure.evidence_codes(reversed(reasons)) == expected, "the same order for the reverse")
    check(phase_failure.evidence_codes([]) == (), "no problem, no code")


def test_a_failed_evidence_check_names_its_reason_in_the_record_and_in_the_message_of_the_launch() -> None:
    codes = ("check_error", *phase_failure.evidence_codes(["html_instead_of_data"]))
    found = ecs_adapter.parse_failure_line(phase_failure.line(phase_failure.record("check", codes)))
    check(found == {"v": 1, "phase": "check", "codes": ["check_error", "evidence_html_instead_of_data"], "facts": {}}, f"{found}")
    if found is None:
        raise AssertionError("the record was not read")
    stored = ecs_adapter.stored_failure({**found, "facts": {"exit_code": 1}, "container": "run", "source": "job"})
    check(ecs_adapter.render_failure(stored) == f"{CHECK_FAILED}; a unit did not complete: html instead of data", ecs_adapter.render_failure(stored))


def test_a_code_outside_the_closed_list_is_still_dropped_from_a_check_failure() -> None:
    codes = ("check_error", "evidence_html_instead_of_data", "evidence_invented", "html_instead_of_data", ASSIGNMENT, UNIT_KEY, "evidence_" + UNIT_KEY)
    check(phase_failure.record("check", codes)["codes"] == ["check_error", "evidence_html_instead_of_data"], "the writer keeps only the listed codes")
    check(phase_failure.record("check", ("evidence_invented",))["codes"] == ["unexpected_error"], "and a record with none listed is the safe code")
    for read, sent in (
        (["check_error", "unknown_code"], ["check_error", "evidence_invented"]),
        (["unknown_code"], ["html_instead_of_data"]),
        (["check_error", "unknown_code"], ["check_error", "evidence_invented", "evidence_other_invented"]),
    ):
        found = ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "check", "codes": sent, "facts": {}}))
        check((found or {}).get("codes") == read, f"the reader keeps the listed codes of {sent} and names the rest unknown: {found}")
    for rejected in (
        ["check_error", "evidence_" + UNIT_KEY],
        ["evidence_html_instead_of_data "],
        ["check_error", "Evidence_Invented"],
        ["check_error", 7],
    ):
        check(ecs_adapter.parse_failure_line(marker({"v": 1, "phase": "check", "codes": rejected, "facts": {}})) is None, f"the reader rejects {rejected}")


def test_a_check_failure_with_more_reasons_than_a_record_holds_keeps_the_limit_and_the_first_in_the_list() -> None:
    reasons = [code.removeprefix("evidence_") for code in phase_failure.EVIDENCE_CODES]
    codes = ("check_error", *phase_failure.evidence_codes(reasons))
    found = phase_failure.record("check", codes)
    check(len(codes) > phase_failure.MAX_CODES and len(found["codes"]) == phase_failure.MAX_CODES, f"cut to the limit: {len(codes)} to {len(found['codes'])}")
    check(
        found["codes"] == ["check_error", *phase_failure.EVIDENCE_CODES[: phase_failure.MAX_CODES - 1]], f"the check code, then the first of the list: {found}"
    )
    written = phase_failure.line(found)
    check(len(written) <= phase_failure.MAX_LINE and ecs_adapter.parse_failure_line(written) == found, "the reader returns it")


def test_a_refused_launch_of_the_publisher_names_its_reason_with_a_closed_code() -> None:
    for code, text in (
        ("publisher_launch_refused", "the launch of the publisher was refused"),
        ("publisher_bootstrap_missing", "the capture root has no bootstrap run record"),
        ("publisher_original_run_missing", "the original run of the retry has no run record"),
        ("publisher_inputs_refused", "the inputs of the publisher were refused"),
    ):
        found = ecs_adapter.parse_failure_line(phase_failure.line(phase_failure.record("run", [code])))
        check(found is not None and found["codes"] == [code], f"{code} is kept and read: {found}")
        check(ecs_adapter.FAILURE_TEMPLATES[code] == text, f"{code} reads as {text!r}")


# A rollout is mixed for a while: CI can advance the code that the publisher runs (and the codes it writes) before the Airflow host's reader is refreshed, and a
# reader keeps end records that a later reader wrote. A reader that does not know a code keeps the codes it knows and names the rest ``unknown_code`` once. It
# never turns the whole line into a generic failure or refuses the end record.
CHECK_CODES = ["check_error", "evidence_html_instead_of_data"]
CHECK_WITH_REASON: dict[str, Any] = {"v": 1, "phase": "check", "codes": CHECK_CODES, "facts": {}}


def reader_before_the_publisher_codes(monkeypatch: pytest.MonkeyPatch) -> tuple[str, ...]:
    """Stands in for the reader of an Airflow host that was not refreshed: its list holds neither the publisher codes nor the evidence codes."""
    old = tuple(code for code in ecs_adapter.FAILURE_CODES if not code.startswith(("evidence_", "publisher_")))
    monkeypatch.setattr(ecs_adapter, "FAILURE_CODES", old)
    return old


def test_a_reader_that_does_not_know_the_publisher_codes_keeps_the_codes_it_knows_and_names_the_rest_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    written = phase_failure.line(phase_failure.record("check", CHECK_CODES))
    old = reader_before_the_publisher_codes(monkeypatch)
    check("evidence_html_instead_of_data" not in old and "check_error" in old, "the stand-in does not know the new code")
    found = ecs_adapter.parse_failure_line(written)
    check(
        found == {"v": 1, "phase": "check", "codes": ["check_error", "unknown_code"], "facts": {}}, f"the known code stays and the new one is unknown: {found}"
    )
    refused = ecs_adapter.parse_failure_line(phase_failure.line(phase_failure.record("run", ["publisher_inputs_refused"])))
    check(refused == {"v": 1, "phase": "run", "codes": ["unknown_code"], "facts": {}}, f"a line of only new codes is one unknown code: {refused}")
    tail = "noise\n" + written + "\n"
    check((ecs_adapter.failure_from_tail(tail) or {}).get("codes") == ["check_error", "unknown_code"], "and the tail reader returns it")


def test_an_end_record_with_a_code_that_this_reader_does_not_know_stays_readable(monkeypatch: pytest.MonkeyPatch) -> None:
    from orchestration.ecs_launch import parse_record

    stored = {**CHECK_WITH_REASON, "facts": {"exit_code": 1}, "container": "run", "source": "job"}
    end = {"schema_version": 1, "event": "end", "run_id": "r", "job": "j", "attempt": 1, "at": "2026-01-01T00:00:00+00:00"}
    raw = json.dumps({**end, "outcome": "failed", "exit_code": 1, "reason": "x", "task_arn": "", "failure": stored}).encode()
    reader_before_the_publisher_codes(monkeypatch)
    read = parse_record(raw, "end")["failure"]
    check(read == {**stored, "codes": ["check_error", "unknown_code"]}, f"the launcher reads the end record with the unknown code named: {read}")
    check("evidence_html_instead_of_data" not in json.dumps(read), "and keeps no raw name")
    shown = ecs_adapter.end_reason({"failure": stored})
    check(shown == "phase check failed in container run: check error; a code that this reader does not know", shown)
    check(ecs_adapter.stored_failure(stored)["codes"] == ["check_error", "unknown_code"], "the record that is read names the unknown code")


def test_unknown_codes_become_one_unknown_code_at_the_place_of_the_first() -> None:
    sent = ["evidence_a_future_reason", "check_error", "evidence_another_future_reason", "publisher_a_future_refusal"]
    found = ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": sent}))
    check((found or {}).get("codes") == ["unknown_code", "check_error"], f"one unknown code, at the place of the first: {found}")
    again = ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": ["unknown_code", "evidence_a_future_reason"]}))
    check((again or {}).get("codes") == ["unknown_code"], f"never twice: {again}")
    check(ecs_adapter.FAILURE_TEMPLATES["unknown_code"] == "a code that this reader does not know", "its template")


def test_an_unknown_code_keeps_the_limits_of_a_record_and_no_text_of_the_line() -> None:
    nine = [f"future_code_{number}" for number in range(9)]
    check(ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": nine})) is None, "more than the limit of codes is still refused, unknown or not")
    check(ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": ["future_code"] * 2})) is None, "a repeat is still refused")
    check(
        ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": ["future_code"], "facts": {"memory": 5}})) is None,
        "and so is a fact that fits no code",
    )
    check(ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": ["future_code"], "extra": 1})) is None, "and a key of another form")
    found = ecs_adapter.parse_failure_line(marker({**CHECK_WITH_REASON, "codes": ["check_error", "future_code"]}))
    check("future_code" not in json.dumps(found), f"the name of the unknown code is not kept: {found}")


def test_the_message_of_a_shared_sort_holds_the_key_phrases_of_every_problem_that_produces_it() -> None:
    from scripts.acquisition.tests.test_capture_mode import EVIDENCE_BRANCHES

    for sort, fragment, _, phrases in EVIDENCE_BRANCHES:
        stored = {"v": 1, "phase": "check", "codes": [phase_failure.evidence_code(sort)], "facts": {}, "container": "run", "source": "job"}
        shown = ecs_adapter.render_failure(ecs_adapter.stored_failure(stored))
        for phrase in phrases:
            check(phrase in shown, f"the message of {sort} names {phrase!r} of the branch {fragment!r}: {shown}")


def test_the_message_of_a_shared_sort_names_every_branch_of_its_code() -> None:
    """``counters_differ`` is counters that differ from the recorded writes and from the new intents of the listing. ``skip_unproven`` is the skip counters, a
    skip as complete with no completion record and a skip as stale with no recent stale record. ``manual_unproven`` is a missing unit with no seed file and no
    verified earlier capture, and a stale or missing unit with no stale record. ``intent_problem`` is a new intent that does not read, a stored unit with no
    intent and a claimed reversion whose newest record is not this run's."""
    for code, message in (
        ("evidence_counters_differ", "the counters of the run record differ from its writes, or from the intents in the storage listing"),
        (
            "evidence_skip_unproven",
            "the skip counters differ from the skipped units, a unit skipped as complete has no completion record, "
            "or a unit skipped as recently stale has no stale record from the retry interval",
        ),
        (
            "evidence_manual_unproven",
            "a manual unit has no seed file and no verified earlier capture, or a manual unit that the run lists as stale or missing has no stale record",
        ),
        (
            "evidence_intent_problem",
            "an intent does not read or is missing, or the newest record of a claimed reversion is not the reversion record of this run",
        ),
    ):
        stored = ecs_adapter.stored_failure(
            {"v": 1, "phase": "check", "codes": ["check_error", code], "facts": {"exit_code": 1}, "container": "run", "source": "job"}
        )
        check(ecs_adapter.render_failure(stored) == f"{CHECK_FAILED}; {message}", ecs_adapter.render_failure(stored))


def test_a_diagnosis_with_no_job_spec_is_the_record_of_the_task_state_and_reads_no_log() -> None:
    """The settle of a launch has only its claim, which holds no log settings and no container order. The record is then the one that the launch path gives
    a task whose containers logged nothing, ordered by name, and no log (the job's own record, the guard's time limit line) is read."""
    from orchestration.ecs_adapter import TaskReport
    from scripts.orchestration.ecs_launch_cases import Rig, spec

    rig = Rig()
    arn = "arn:aws:ecs:us-west-2:111111111111:task/cluster/0123456789abcdef0123456789abcdef"
    for name in ("build", "verify"):
        rig.logs.streams[f"gold/{name}/0123456789abcdef0123456789abcdef"] = [phase_failure.line(phase_failure.record(name, ["phase_failed"]))]
    rig.logs.streams["gold/guard/0123456789abcdef0123456789abcdef"] = ["guard: the task passed its time limit, so it stops"]
    failed = TaskReport("failed", 1, "Essential container in task exited", (("verify", 1), ("build", 1)), ())
    found = rig.launcher().diagnose(None, arn, failed)
    expected = {"v": 1, "phase": "build", "codes": ["phase_failed"], "facts": {"exit_code": 1}, "container": "build", "source": "task"}
    check(found.record == expected and found.logs == "", f"the record of the task state, the first container by name, and no log: {found}")
    check(ecs_adapter.end_reason({"failure": found.record}) == "phase build failed in container build: the phase failed (exit code 1)", "and it renders")
    timed_out = TaskReport("failed", 1, "Essential container in task exited", (("build", 0), ("guard", 1)), ())
    unseen = rig.launcher().diagnose(None, arn, timed_out).record
    check(
        unseen is not None and unseen["codes"] == ["phase_failed"] and unseen["source"] == "task", f"a guard's time limit is not seen without its log: {unseen}"
    )
    seen = rig.launcher().diagnose(spec(environment={"build": {}, "guard": {}}, log_prefix="gold"), arn, timed_out).record
    check(seen is not None and seen["codes"] == ["guard_timeout"], f"it is seen with a spec: {seen}")
