"""Every Parameter Store request of a key or secret creation stays inside one absolute deadline, and a malformed present record is never written over.

Each case uses a real botocore client whose answers come from ``tests/ssm_in_process.py``: botocore serializes, retries and decodes, and no socket opens.
Every value is synthetic. The real service is an untested boundary.
"""

from __future__ import annotations

import base64
import json
import threading
from pathlib import Path
from typing import Any

import pytest

from scripts import pseudonym_core
from scripts.acquisition import cms_owners_contract
from scripts.infrastructure import mlflow_reader_setup, secret_store
from scripts.lakehouse import bronze, person_fields, task_capacity
from scripts.project_names import DEFAULT_PROJECT
from tests.ssm_in_process import Hold, InProcessSsm, real_client
from tests.support import SYNTHETIC_DATA_KEY, check
from tests.test_bronze_person_fields import OWNER_ROWS

KEY_NAME = pseudonym_core.PARAMETER_PREFIX + person_fields.read_policies(person_fields.POLICY_PATH)["key_version"]
SECRET = secret_store.POSTGRES_PASSWORD
GOOD_KEY = base64.urlsafe_b64encode(b"k" * 32).decode()
BUDGET = 1.0  # long enough for the requests before the held one; the watchdog of the responder (8 s) is far beyond it


@pytest.fixture(autouse=True)
def named_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """A write of a secret names its key, so every test here has the setting, and the project of the rendered settings, which a clean checkout lacks."""
    monkeypatch.setattr(task_capacity, "rendered_project", lambda _root: DEFAULT_PROJECT)
    monkeypatch.setenv("DATA_KEY_ARN", SYNTHETIC_DATA_KEY)


def settle() -> None:
    """Wait for the calls that a deadline abandoned, so that none of them reaches the next test."""
    for thread in threading.enumerate():
        if thread.name in ("key-call", "secret-call"):
            thread.join(timeout=8)


def production_client(answers: InProcessSsm, options: dict[str, Any]) -> Any:
    return real_client(answers, options)


def fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(person_fields, "ENSURED", set())
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("DATA_KEY_ARN", SYNTHETIC_DATA_KEY)


def refuses_while_held(call: Any, hold: Hold, error: type[Exception], name: str) -> Exception:
    """Run ``call`` with one request held in the responder and require the deadline refusal while that request is still held.

    The request must have reached the responder (it was in flight when the budget ended), the refusal must be the module's own deadline error that names the
    secret, and it must come before the test releases the request and before the watchdog does: a caller that waited for the answer fails all three.
    """
    try:
        with pytest.raises(error) as raised:
            call()
        arrived, released, fired = hold.arrived.is_set(), hold.release.is_set(), hold.watchdog_fired
    finally:
        hold.release.set()
    settle()
    check(arrived, "the held request must have been in flight when the budget ended")
    check(not released and not fired, "the caller must refuse while the request is still held, not after its answer")
    check(name in str(raised.value) and "did not finish" in str(raised.value), f"the refusal must be the deadline error naming the secret: {raised.value}")
    return raised.value


def test_a_throttled_key_create_is_not_retried_after_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first create is in flight at the deadline and then answers ThrottlingException; botocore's retry must not send a second PutParameter."""
    fresh(monkeypatch)
    answers = InProcessSsm(throttle_puts=1)
    first = answers.hold("PutParameter", 1)
    client = production_client(answers, person_fields.pseudonymize.CLIENT_OPTIONS)
    refuses_while_held(lambda: person_fields.ensure_key(client, DEFAULT_PROJECT, wait=BUDGET), first, person_fields.PersonFieldError, KEY_NAME)
    check(answers.actions.count("PutParameter") == 1, f"exactly one create may reach the service, the retry must be refused: {answers.actions}")
    check(answers.values == {}, f"no key may be stored: {answers.values}")


def test_a_throttled_secret_create_is_not_retried_after_the_deadline() -> None:
    answers = InProcessSsm(throttle_puts=1)
    first = answers.hold("PutParameter", 1)
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    refuses_while_held(lambda: store.ensure(SECRET, lambda: "synthetic-" + "x" * 40, wait=BUDGET), first, secret_store.SecretStoreError, SECRET)
    check(answers.actions.count("PutParameter") == 1, f"exactly one create may reach the service, the retry must be refused: {answers.actions}")
    check(answers.values == {}, f"no secret may be stored: {answers.values}")


# After the create the store reads twice: the type check (the second GetParameter) and the readback of the value (the third).
@pytest.mark.parametrize("slow", [("GetParameter", 1), ("PutParameter", 1), ("GetParameter", 2), ("GetParameter", 3)])
def test_the_secret_store_budget_starts_before_the_first_read_and_covers_the_create_and_the_readback(slow: tuple[str, int]) -> None:
    answers = InProcessSsm()
    held = answers.hold(*slow)
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    refuses_while_held(lambda: store.ensure(SECRET, lambda: "synthetic-" + "y" * 40, wait=BUDGET), held, secret_store.SecretStoreError, SECRET)


@pytest.mark.parametrize("slow", [("GetParameters", 1), ("PutParameter", 1), ("GetParameters", 2)])
def test_the_key_budget_covers_the_first_read_the_create_and_the_readback(monkeypatch: pytest.MonkeyPatch, slow: tuple[str, int]) -> None:
    fresh(monkeypatch)
    answers = InProcessSsm()
    held = answers.hold(*slow)
    client = production_client(answers, person_fields.pseudonymize.CLIENT_OPTIONS)
    refuses_while_held(lambda: person_fields.ensure_key(client, DEFAULT_PROJECT, wait=BUDGET), held, person_fields.PersonFieldError, KEY_NAME)


def test_an_unblocked_create_inside_a_generous_budget_succeeds_and_tags_the_secret() -> None:
    """The control of the cases above: with no request held, the same call returns the new value, so a refusal above is the budget and nothing else."""
    answers = InProcessSsm()
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    value, created = store.ensure(SECRET, lambda: "synthetic-" + "w" * 40, wait=30, tags=store.tags)
    check(created is True and answers.values[SECRET] == value, "an unblocked create must succeed")
    check(answers.tags[SECRET] == [{"Key": "Project", "Value": "healthcare_hai_prediction"}], f"the create must carry the Project tag: {answers.tags}")


def test_an_untagged_create_sends_no_tags_and_a_tagged_overwrite_is_refused() -> None:
    answers = InProcessSsm()
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    store.ensure(SECRET, lambda: "synthetic-" + "v" * 40)
    check(answers.tags[SECRET] is None, f"a create without tags must send none: {answers.tags}")
    with pytest.raises(secret_store.SecretStoreError):
        store.send(SECRET, "synthetic-" + "u" * 40, overwrite=True, tags=store.tags)
    check(answers.actions.count("PutParameter") == 1, "a tagged overwrite must be refused before any request (the service refuses tags with an overwrite)")


def test_a_present_record_without_a_value_is_rejected_before_the_key_create(monkeypatch: pytest.MonkeyPatch) -> None:
    fresh(monkeypatch)
    answers = InProcessSsm(values={KEY_NAME: GOOD_KEY}, no_value={KEY_NAME})
    with pytest.raises(person_fields.PersonFieldError) as raised:
        person_fields.ensure_key(production_client(answers, person_fields.pseudonymize.CLIENT_OPTIONS), DEFAULT_PROJECT)
    check(KEY_NAME in str(raised.value) and "PutParameter" not in answers.actions, f"a present record is never written: {raised.value} {answers.actions}")


def test_a_present_record_without_a_value_is_rejected_before_a_secret_create() -> None:
    answers = InProcessSsm(values={SECRET: "synthetic"}, no_value={SECRET})
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    with pytest.raises(secret_store.SecretStoreError) as raised:
        store.ensure(SECRET, lambda: "synthetic-" + "z" * 40)
    check(SECRET in str(raised.value) and "PutParameter" not in answers.actions, f"a present record is never written: {raised.value} {answers.actions}")


def test_a_present_empty_secret_is_rejected_before_a_create() -> None:
    answers = InProcessSsm(values={SECRET: ""})
    store = secret_store.SecretStore(production_client(answers, secret_store.CLIENT_OPTIONS), project=DEFAULT_PROJECT)
    with pytest.raises(secret_store.SecretStoreError) as raised:
        store.ensure(SECRET, lambda: "synthetic-" + "z" * 40)
    check(SECRET in str(raised.value) and "PutParameter" not in answers.actions, f"an empty present value is not absence: {raised.value} {answers.actions}")


@pytest.mark.parametrize("record", ["empty", "no_value"])
def test_the_reader_password_setup_never_writes_over_a_present_record(record: str) -> None:
    name = secret_store.PREFIX + "mlflow_metadata_reader_password"
    answers = InProcessSsm(values={name: ""} if record == "empty" else {name: "synthetic"}, no_value={name} if record == "no_value" else set())
    with pytest.raises(mlflow_reader_setup.StepFailed) as raised:
        mlflow_reader_setup.stored_reader_login(production_client(answers, secret_store.CLIENT_OPTIONS), name, DEFAULT_PROJECT)
    check(name in str(raised.value) and "PutParameter" not in answers.actions, f"a present record is not absence: {raised.value} {answers.actions}")


def test_a_policy_that_selects_another_key_version_creates_and_caches_that_version_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The transform's own policy names v2 and v2 exists: v1 must not be read or created, and the cache is by the resolved key name."""
    fresh(monkeypatch)
    document = json.loads(person_fields.POLICY_PATH.read_text())
    document["key_version"] = "v2"
    policy = tmp_path / "person_policies.json"
    policy.write_text(json.dumps(document))
    v2 = pseudonym_core.PARAMETER_PREFIX + "v2"
    answers = InProcessSsm(values={v2: GOOD_KEY})
    client = production_client(answers, person_fields.pseudonymize.CLIENT_OPTIONS)
    monkeypatch.setattr(person_fields, "ssm_client", lambda: client)
    source = tmp_path / "owners.csv"
    headers = cms_owners_contract.HEADERS["v2"]
    source.write_text(",".join(headers) + "\n" + "\n".join(",".join(row.get(h, "") for h in headers) for row in OWNER_ROWS) + "\n")
    rows = tmp_path / "rows.jsonl"
    found = bronze.read_csv(source, rows, ["utf-8"], {})
    protected = person_fields.protect("cms_hospital_owners", found["headers"], found["labels"], rows, None, path=policy)
    check(protected is not None, "the owner layout must be protected under the v2 policy")
    check(set(answers.values) == {v2} and "PutParameter" not in answers.actions, f"only v2 may be touched: {sorted(answers.values)} {answers.actions}")
    check({v2} == person_fields.ENSURED, f"the cache must hold the resolved key name: {person_fields.ENSURED}")
