"""The bronze job creates the configured pseudonym key version once, when it is missing, at the first transform that needs it.

E2E with fakes: the Parameter Store client is a fake put through the seam that the production code already has (the client parameter), because the
real service is paid and cloud-based. One case also uses a real botocore client whose response is made in process (no socket), so that the SDK's own
request serialization and DEBUG log run. The run is not integrated proof; the real AWS create is an untested boundary until the owner applies the grant.
Every value is synthetic. No key, value or secret is written to a file; the fakes keep them in memory.
"""

from __future__ import annotations

import base64
import logging
import sys
import threading
import types
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts import data_key, pseudonym_core
from scripts.acquisition import cms_owners_contract
from scripts.lakehouse import bronze, person_fields, task_capacity
from scripts.project_names import DEFAULT_PROJECT
from tests.ssm_in_process import Hold, InProcessSsm, real_client
from tests.support import SYNTHETIC_DATA_KEY, check
from tests.test_bronze_person_fields import OWNER_ROWS, load

POLICY = Path("config/lakehouse/person_policies.json")
VERSION = person_fields.read_policies(POLICY)["key_version"]
NAME = pseudonym_core.PARAMETER_PREFIX + VERSION
PERSON_TABLE = "cms_hospital_owners"
PLAIN_TABLE = "cms_hai_hospital"


@pytest.fixture(autouse=True)
def keyed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The job definition gives the task the ARN of the data key. The project is the one of the rendered settings, which a clean checkout lacks."""
    monkeypatch.setattr(task_capacity, "rendered_project", lambda _root: DEFAULT_PROJECT)
    monkeypatch.setenv(data_key.VARIABLE, SYNTHETIC_DATA_KEY)


class FakeSsm:
    """The two Parameter Store calls the bronze task role may make on the key: GetParameters and a create-only PutParameter, with the service's rules."""

    def __init__(self, values: dict[str, str] | None = None, denied: str | None = None, rendezvous: int = 0) -> None:
        self.values = dict(values or {})
        self.read_holds: dict[int, Hold] = {}
        self.denied = denied
        self.lock = threading.Lock()
        self.reads: list[str] = []
        self.puts: list[dict[str, Any]] = []
        self.created: list[str] = []
        self.barrier = threading.Barrier(rendezvous, timeout=10) if rendezvous else None
        self.meetings = 0

    def get_parameters(self, Names: list[str], WithDecryption: bool) -> dict[str, Any]:
        with self.lock:
            self.reads.extend(Names)
            gate = self.read_holds.get(len(self.reads))
            found = [{"Name": name, "Type": "SecureString", "Value": self.values[name]} for name in Names if name in self.values]
            missing = [name for name in Names if name not in self.values]
        if gate is not None:
            gate.pause()
        # Both callers read before either writes, so both see the key missing: the race that the create-without-overwrite refusal must settle.
        if self.barrier is not None and missing and self.meetings < self.barrier.parties:
            self.meetings += 1
            self.barrier.wait()
        return {"Parameters": found, "InvalidParameters": missing}

    def put_parameter(self, **request: Any) -> dict[str, Any]:
        with self.lock:
            self.puts.append({key: value for key, value in request.items() if key != "Value"})
            if self.denied is not None:
                raise ClientError({"Error": {"Code": self.denied, "Message": "synthetic"}}, "PutParameter")
            if request["Name"] in self.values and not request.get("Overwrite", False):
                raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "synthetic"}}, "PutParameter")
            self.values[request["Name"]] = request["Value"]
            self.created.append(request["Name"])
            return {"Version": 1, "Tier": "Standard"}

    def hold_read(self, nth: int) -> Hold:
        """Stop the nth read until the test releases it; a watchdog ends a hold that a test forgot."""
        self.read_holds[nth] = Hold()
        return self.read_holds[nth]

    def put_calls(self) -> int:
        with self.lock:
            return len(self.puts)


def test_a_missing_key_version_is_created_once_and_is_the_text_the_loader_reads(caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]) -> None:
    fake = FakeSsm()
    with caplog.at_level(logging.DEBUG):
        created = person_fields.ensure_key(fake, DEFAULT_PROJECT)
    value = fake.values[NAME]
    check(created is True and fake.created == [NAME], f"the missing version must be created once: {fake.created}")
    check(
        fake.puts[0].get("Overwrite") is False and fake.puts[0].get("Type") == "SecureString",
        f"the create must be a SecureString without overwrite: {fake.puts}",
    )
    check(fake.puts[0].get("KeyId") == SYNTHETIC_DATA_KEY, f"the new version must be on the data key: {fake.puts}")
    check(len(pseudonym_core.load_key(VERSION, lambda _v: value)) == pseudonym_core.KEY_BYTES, "the key must be the 32 bytes the loader decodes")
    check(
        base64.urlsafe_b64decode(value) is not None and value not in caplog.text and value not in "".join(capsys.readouterr()),
        "the key must reach no log or output",
    )


def test_a_present_key_version_is_used_unchanged_and_sends_no_write() -> None:
    kept = base64.urlsafe_b64encode(b"k" * 32).decode()
    fake = FakeSsm({NAME: kept})
    check(person_fields.ensure_key(fake, DEFAULT_PROJECT) is False, "a present version is not created again")
    check(fake.put_calls() == 0 and fake.values[NAME] == kept, f"a present version must send no PutParameter and stay as it is: {fake.puts}")


@pytest.mark.parametrize("value", ["", "   ", "not-a-key", "QUJD"])
def test_a_present_value_that_is_not_a_key_stops_the_start_before_any_write(value: str) -> None:
    fake = FakeSsm({NAME: value})
    with pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(fake, DEFAULT_PROJECT)
    message = str(raised.value)
    check(NAME in message and (value not in message or value == ""), f"the refusal must name the secret and never show the value: {message}")
    check(fake.put_calls() == 0 and fake.values[NAME] == value, f"a present value is never written, empty or not: {fake.puts}")


@pytest.mark.parametrize("value", [None, "-", "alias/aws/ssm"])
def test_a_create_without_the_data_key_is_refused_and_a_present_version_needs_none(monkeypatch: pytest.MonkeyPatch, value: str | None) -> None:
    if value is None:
        monkeypatch.delenv(data_key.VARIABLE)
    else:
        monkeypatch.setenv(data_key.VARIABLE, value)
    fake = FakeSsm()
    with pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(fake, DEFAULT_PROJECT)
    check(NAME in str(raised.value) and data_key.VARIABLE in str(raised.value), f"the refusal must name the secret and the setting: {raised.value}")
    check(fake.put_calls() == 0 and fake.values == {}, f"no key may be created off the data key: {fake.puts}")
    present = FakeSsm({NAME: base64.urlsafe_b64encode(b"k" * 32).decode()})
    check(person_fields.ensure_key(present, DEFAULT_PROJECT) is False, "a present version is read whatever key it is on")


def test_a_rerun_after_the_create_sends_no_second_write() -> None:
    fake = FakeSsm()
    person_fields.ensure_key(fake, DEFAULT_PROJECT)
    first = fake.values[NAME]
    check(
        person_fields.ensure_key(fake, DEFAULT_PROJECT) is False and fake.put_calls() == 1 and fake.values[NAME] == first, "a second start must change nothing"
    )


def test_two_concurrent_starts_end_with_one_key_that_both_use() -> None:
    fake = FakeSsm(rendezvous=2)
    outcomes: list[bool] = []
    failures: list[BaseException] = []

    def start() -> None:
        try:
            outcomes.append(person_fields.ensure_key(fake, DEFAULT_PROJECT))
        except BaseException as error:
            failures.append(error)

    threads = [threading.Thread(target=start) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    check(not failures and sorted(outcomes) == [False, True], f"one start creates the key and the other uses it: {outcomes} {failures}")
    check(
        fake.put_calls() == 2 and fake.created == [NAME] and all(item.get("Overwrite") is False for item in fake.puts),
        f"the loser's create must be refused: {fake.puts}",
    )
    winner = fake.values[NAME]
    check(
        pseudonym_core.load_key(VERSION, pseudonym_core.parameter_store_reader(fake, DEFAULT_PROJECT)) == pseudonym_core.load_key(VERSION, lambda _v: winner),
        "both starts use the winner's key",
    )


def test_a_denied_create_stops_the_start_naming_the_secret_and_never_the_value(caplog: pytest.LogCaptureFixture) -> None:
    fake = FakeSsm(denied="AccessDeniedException")
    with caplog.at_level(logging.DEBUG), pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(fake, DEFAULT_PROJECT)
    message = str(raised.value)
    check(NAME in message and "AccessDeniedException" in message, f"the refusal must name the secret and the error code: {message}")
    check(fake.values == {} and fake.put_calls() == 1, "a denied create stores nothing and is not retried")
    check(all(token not in message + caplog.text for token in ("Value", "synthetic")), "the refusal must carry no request body")


def test_a_key_that_the_winner_never_makes_readable_ends_at_the_deadline() -> None:
    class Collision(FakeSsm):
        def put_parameter(self, **request: Any) -> dict[str, Any]:
            self.puts.append({})
            raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "synthetic"}}, "PutParameter")

    with pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(Collision(), DEFAULT_PROJECT, wait=0.5)
    check(NAME in str(raised.value), "the deadline error must name the secret")


def start_main(monkeypatch: pytest.MonkeyPatch, fake: FakeSsm, argv: list[str]) -> tuple[int, list[str]]:
    """Run the real ``bronze.main`` up to the point where it would open storage; the fake client stands in for Parameter Store."""
    steps: list[str] = []

    def stop(*_args: Any, **_kwargs: Any) -> Any:
        steps.append("storage")
        raise RuntimeError("stop after the start")

    monkeypatch.setattr(person_fields, "ssm_client", lambda: fake)
    monkeypatch.setattr(bronze, "S3Storage", stop)
    session = types.SimpleNamespace(job_memory=lambda: "1g", spark_session=lambda *_a, **_k: None)
    monkeypatch.setitem(sys.modules, "scripts.lakehouse.session", session)
    try:
        code = bronze.main(argv)
    except RuntimeError:
        code = -1
    return code, steps


def fresh_process_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start as a new process: no key version is remembered as ensured, and the environment names no AWS profile (an unknown one stops any boto3 session)."""
    monkeypatch.setattr(person_fields, "ENSURED", set())
    monkeypatch.delenv("AWS_PROFILE", raising=False)


@pytest.mark.parametrize(
    "argv",
    [
        ["--tables", PERSON_TABLE, "--bucket", "synthetic-bucket", "--task-role"],
        ["--tables", PLAIN_TABLE, "--bucket", "synthetic-bucket", "--task-role"],
        ["--bootstrap-all", "--diagnose", "--bucket", "synthetic-bucket", "--task-role"],
        ["--tables", PERSON_TABLE, "--copies-only", "--bucket", "synthetic-bucket", "--task-role"],
    ],
)
def test_the_bronze_start_touches_no_key_before_a_transform_needs_it(monkeypatch: pytest.MonkeyPatch, argv: list[str]) -> None:
    """A run that skips loading (unchanged metadata, nothing selected) must not fail on a key it never uses, so the start itself reads and writes none."""
    fresh_process_state(monkeypatch)
    fake = FakeSsm(denied="AccessDeniedException")
    code, steps = start_main(monkeypatch, fake, argv)
    check(
        code == -1 and steps == ["storage"] and fake.reads == [] and fake.put_calls() == 0, f"the start must leave the key alone: {code} {steps} {fake.reads}"
    )


def owner_headers() -> list[str]:
    return cms_owners_contract.HEADERS["v2"]


def test_the_first_transform_that_needs_the_key_creates_it_once_and_later_tables_reuse_it(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fresh_process_state(monkeypatch)
    fake = FakeSsm()
    monkeypatch.setattr(person_fields, "ssm_client", lambda: fake)
    first, _ = load(tmp_path, PERSON_TABLE, owner_headers(), OWNER_ROWS, None)
    check(fake.created == [NAME] and first["rows"] == 4, f"the first transform must create the key: {fake.created}")
    second_folder = tmp_path / "second"
    second_folder.mkdir()
    load(second_folder, PERSON_TABLE, owner_headers(), OWNER_ROWS, None)
    check(fake.put_calls() == 1, f"a later table must use the key and send no write: {fake.puts}")


def test_a_denied_create_stops_the_first_transform_with_the_secret_named(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fresh_process_state(monkeypatch)
    fake = FakeSsm(denied="AccessDeniedException")
    monkeypatch.setattr(person_fields, "ssm_client", lambda: fake)
    with pytest.raises(bronze.BronzeError) as raised:
        load(tmp_path, PERSON_TABLE, owner_headers(), OWNER_ROWS, None)
    check(NAME in str(raised.value) and "AccessDeniedException" in str(raised.value), f"the load must stop with the secret named: {raised.value}")
    check(not (tmp_path / "rows.jsonl").exists(), "the rows file that still holds published values must be removed")


def test_a_present_key_sends_no_write_at_the_first_transform(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fresh_process_state(monkeypatch)
    fake = FakeSsm({NAME: base64.urlsafe_b64encode(b"k" * 32).decode()})
    monkeypatch.setattr(person_fields, "ssm_client", lambda: fake)
    load(tmp_path, PERSON_TABLE, owner_headers(), OWNER_ROWS, None)
    check(fake.put_calls() == 0, f"a present version must be used unchanged: {fake.puts}")


def test_the_key_creation_leaves_no_key_in_the_sdk_debug_log(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    fresh_process_state(monkeypatch)
    answers = InProcessSsm()
    with caplog.at_level(logging.DEBUG):
        created = person_fields.ensure_key(real_client(answers), DEFAULT_PROJECT)
    key = answers.values[NAME]
    seen = caplog.text + repr([record.__dict__ for record in caplog.records])
    check(
        created is True and "PutParameter" in answers.actions and len(base64.urlsafe_b64decode(key)) == 32,
        f"the real client must have created the key: {answers.actions}",
    )
    check(key not in seen, "the SDK must not log the generated key at DEBUG")


def test_control_an_unprotected_put_logs_the_value_so_the_detector_can_fail(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    fresh_process_state(monkeypatch)
    answers = InProcessSsm()
    marker = "marker-" + base64.urlsafe_b64encode(b"m" * 24).decode()
    with caplog.at_level(logging.DEBUG):
        real_client(answers).put_parameter(Name="/control/name", Value=marker, Type="SecureString", Overwrite=False)
    check(marker in caplog.text, "the unprotected call must show its value in the DEBUG log, or the case above proves nothing")


def test_a_denied_create_through_the_real_client_names_the_secret_and_logs_no_key(caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    fresh_process_state(monkeypatch)
    answers = InProcessSsm(denied="AccessDeniedException")
    with caplog.at_level(logging.DEBUG), pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(real_client(answers), DEFAULT_PROJECT)
    check(NAME in str(raised.value) and "AccessDeniedException" in str(raised.value), f"the real error code must reach the message: {raised.value}")
    check('"Value"' not in caplog.text and "Value" not in str(raised.value), "no request body may reach a log or a message")


def settle() -> None:
    """Wait for the reads that a deadline abandoned, so that their end of the log guard cannot reach the next test."""
    for thread in threading.enumerate():
        if thread.name == "key-call":
            thread.join(timeout=5)


def test_a_read_that_overruns_the_deadline_is_not_accepted() -> None:
    """A read that starts inside the budget and is still unanswered at its end fails the start, and its late answer is not accepted."""
    fake = FakeSsm()
    held = fake.hold_read(2)  # read 1 finds the key missing, the create succeeds, read 2 is held
    try:
        with pytest.raises(person_fields.PersonFieldError) as raised:
            person_fields.ensure_key(fake, DEFAULT_PROJECT, wait=1.0)
        arrived, released, fired = held.arrived.is_set(), held.release.is_set(), held.watchdog_fired
    finally:
        held.release.set()
    settle()
    check(arrived, "the read must have been in flight when the budget ended")
    check(not released and not fired, "the start must give up while the read is still held")
    check(NAME in str(raised.value) and "did not finish before its deadline" in str(raised.value), f"the refusal must be the deadline error: {raised.value}")
    check(fake.created == [NAME], "the create itself happened once")


def test_no_read_starts_after_the_deadline() -> None:
    fake = FakeSsm()
    held = fake.hold_read(1)
    try:
        with pytest.raises(person_fields.PersonFieldError) as raised:
            person_fields.ensure_key(fake, DEFAULT_PROJECT, wait=1.0)
        arrived, released, fired = held.arrived.is_set(), held.release.is_set(), held.watchdog_fired
    finally:
        held.release.set()
    settle()
    check(arrived and not released and not fired, "the first read must be in flight and still held when the start gives up")
    check("did not finish before its deadline" in str(raised.value), f"the refusal must be the deadline error: {raised.value}")
    check(fake.put_calls() == 0 and len(fake.reads) == 1, f"nothing may start once the budget is spent: {fake.reads} {fake.puts}")


def test_the_key_is_created_with_the_project_tag(monkeypatch: pytest.MonkeyPatch) -> None:
    """Project fact 2: every resource carries Project = the project. The create sends exactly that tag (the real SDK serializes it)."""
    fresh_process_state(monkeypatch)
    answers = InProcessSsm()
    person_fields.ensure_key(real_client(answers), DEFAULT_PROJECT)
    check(answers.tags[NAME] == [{"Key": "Project", "Value": "healthcare_hai_prediction"}], f"the create must carry the Project tag: {answers.tags}")
