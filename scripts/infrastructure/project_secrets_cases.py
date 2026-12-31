"""Offline cases of the command that creates every project secret (``create_project_secrets``); no AWS service is contacted.

``run_secret_store_e2e`` runs them with the cases of the store. Each case runs the command on a scratch checkout with its own ``.env``, against the loopback
stand-in of Parameter Store and Secrets Manager and the loopback stand-in of the project bucket, which holds the record of the data key cutover.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

import boto3

from scripts import project_names
from scripts.infrastructure import (
    create_airflow_admin_password,
    create_model_api_redis_password,
    create_polaris_db_password,
    create_postgres_exporter_password,
    create_project_secrets,
    create_redis_exporter_password,
    create_serving_secrets,
    data_key_cutover,
    openmetadata_secrets,
    secret_store,
    secret_store_stand_in,
)
from scripts.infrastructure.secret_store import secret_name
from scripts.infrastructure.secret_store_cases import DATA_KEY, Case, captured, files_holding
from scripts.infrastructure.secret_store_stand_in import ACCOUNT, StandIn
from scripts.infrastructure.state_migration_s3_stand_in import StateBucket
from scripts.infrastructure.state_protection import deployment_digest
from scripts.serving import keys

PROJECT = secret_store.PREFIX.strip("/")
BUCKET, ACCESS_KEY = "example-project-data", "AKIAPROJECTSTANDIN"
PIPE_SECONDS = 3
COMMAND = "scripts.infrastructure.create_project_secrets"
KEY_NAMES = tuple(secret_name(name) for name in ("streamlit_model_api_key", "canary_replay_model_api_key", "model_api_key_hashes"))
SHARED_NAMES = ("bls_api_key", "census_api_key", "hud_api_key", "jev_api_key", "dhi_token")
# Every secret that the command creates, written out here and not read from the code that creates it.
CREATED = frozenset(
    secret_name(name)
    for name in (
        "postgres_password",
        "polaris_root_secret",
        "airflow_db_password",
        "airflow_fernet_key",
        "airflow_jwt_secret",
        "airflow_api_secret_key",
        "redis_password",
        "mlflow_db_password",
        "mlflow_admin_password",
        "polaris_db_password",
        "airflow_admin",
        "model_api_redis_password",
        "redis_exporter_password",
        "postgres_exporter_password",
        "openmetadata_admin_password",
        "openmetadata_db_password",
        "grafana_admin_password",
        "streamlit_model_api_key",
        "canary_replay_model_api_key",
        "model_api_key_hashes",
        "model_api_mlflow_user",
        "model_api_mlflow_credential",
    )
)


@dataclass
class Scene:
    """A scratch checkout and the two stand-ins that its commands reach."""

    root: Path
    parameters: StandIn
    began: float

    def run(self, *arguments: str) -> tuple[int, str]:
        """The exit code of the command and everything it printed or logged, the debug log included."""
        return captured(lambda: create_project_secrets.main(["--root", str(self.root), *arguments], self.parameters.endpoint))

    def leaks(self, text: str) -> list[str]:
        """The parameters whose value the text or a file written since the scene began holds. The MLflow user name is no secret."""
        held = {name: value for name, value in self.parameters.values.items() if name != secret_name("model_api_mlflow_user")}
        return [name for name, value in held.items() if value in text] + files_holding(held.values(), [self.root], self.began)


@contextmanager
def scene(root: Path, stage: str | None = data_key_cutover.KEYED[-1], project: str = PROJECT) -> Iterator[Scene]:
    """A checkout whose bucket records the cutover stage ``stage`` (``None``: no record), with the project profile and no key setting in the environment."""
    with tempfile.TemporaryDirectory(prefix="project_secrets_cases_") as scratch, StandIn() as parameters:
        checkout, home = Path(scratch).resolve() / "checkout", Path(scratch).resolve() / "home"
        home.mkdir()
        shutil.copytree(root / "infra", checkout / "infra", ignore=lambda folder, names: [name for name in names if not wanted(Path(folder) / name)])
        (checkout / ".env").write_text(
            f"AWS_ACCOUNT_ID={ACCOUNT}\nAWS_PROFILE={project}_dev\nAWS_REGION=us-west-2\nENVIRONMENT=dev\nPROJECT_NAME={project}\nS3_BUCKET={BUCKET}\n",
            encoding="utf-8",
        )
        (home / "credentials").write_text(f"[{project}_dev]\naws_access_key_id={ACCESS_KEY}\naws_secret_access_key=stand-in\n", encoding="utf-8")
        (home / "config").write_text(f"[profile {project}_dev]\nregion=us-west-2\n", encoding="utf-8")
        with StateBucket({ACCESS_KEY: "project"}, name=BUCKET) as bucket, mock.patch.dict(os.environ):
            for name in [name for name in os.environ if name.startswith("AWS_") or name == "DATA_KEY_ARN"]:
                del os.environ[name]
            os.environ |= {
                "AWS_SHARED_CREDENTIALS_FILE": str(home / "credentials"),
                "AWS_CONFIG_FILE": str(home / "config"),
                "AWS_EC2_METADATA_DISABLED": "true",
                "AWS_ENDPOINT_URL_S3": bucket.endpoint,
            }
            if stage is not None:
                held = data_key_cutover.Record(stage, "" if stage == data_key_cutover.PRE_KEY else DATA_KEY)
                bucket.objects[data_key_cutover.RECORD_KEY] = data_key_cutover.encoded(held, deployment_digest(BUCKET, ACCOUNT))
            parameters.lock_name = project_names.for_project(secret_store.APPLY_LOCK, project)
            yield Scene(checkout, parameters, time.time() - 1)


def wanted(path: Path) -> bool:
    """The Terraform files of the stacks, without the tests and the downloaded providers."""
    return path.suffix == ".tf" if path.is_file() else path.name not in ("tests", ".terraform")


def full_set() -> dict[str, str]:
    """A made-up value for every secret that the command creates, with hashes that fit the two keys."""
    values = {name: "kept-" + os.urandom(16).hex() for name in CREATED}
    page, replay, hashes = KEY_NAMES
    values[hashes] = json.dumps({"streamlit": keys.hash_key(values[page]), "canary_replay": keys.hash_key(values[replay])})
    return values


def a_full_set_is_left_alone(root: Path) -> dict[str, bool]:
    """The set that runs today: neither the create commands that existed before nor the new command writes anything to it."""
    values = full_set()
    before: dict[str, Callable[[Path, str], int]] = {
        "create_polaris_db_password": create_polaris_db_password.run,
        "create_airflow_admin_password": create_airflow_admin_password.run,
        "create_model_api_redis_password": create_model_api_redis_password.run,
        "create_redis_exporter_password": create_redis_exporter_password.run,
        "create_postgres_exporter_password": create_postgres_exporter_password.run,
        "openmetadata_secrets": lambda folder, endpoint: openmetadata_secrets.main(["--root", str(folder)], endpoint),
        "create_serving_secrets": create_serving_secrets.run,
    }
    checks: dict[str, bool] = {}
    with scene(root) as made:
        store = made.parameters
        store.values.update(values)
        for name, call in before.items():
            code, _ = captured(partial(call, made.root, store.endpoint))
            checks[f"{name} exits 0 and changes nothing"] = code == 0 and store.values == values and not store.changed() and not store.lock_requests
        store.decrypted.clear()
        code, text = made.run()
        checks["the new command exits 0 on a full set"] = code == 0
        checks["it writes nothing and takes no lock"] = store.values == values and not store.changed() and not store.lock_requests
        checks["it reads no value of the full set"] = not store.decrypted
        checks["it shows no value"] = not made.leaks(text)
    return checks


def a_new_set_is_created(root: Path) -> dict[str, bool]:
    """On an empty store one run creates every secret under the data key, in an order that works, and a second run changes nothing."""
    with scene(root) as made:
        store = made.parameters
        code, text = made.run()
        created, order, stored = set(store.values), [name for _, name in store.changed()], dict(store.values)
        page, replay, hashes = KEY_NAMES
        entries = json.loads(stored.get(hashes, "{}"))
        leaked = made.leaks(text)
        again, second = made.run()
        return {
            "the run exits 0": code == 0,
            "it creates exactly the secrets of the list, each once": created == CREATED and sorted(order) == sorted(CREATED),
            "each write names the data key of the cutover record": {item["key"] for item in store.writes_seen} == {DATA_KEY},
            "no write overwrites": {action for action, _ in store.changed()} == {"CreateParameter"},
            "the two keys come before their hashes, and the hashes fit them": hashes in order
            and max(order.index(page), order.index(replay)) < order.index(hashes)
            and entries == {"streamlit": keys.hash_key(stored[page]), "canary_replay": keys.hash_key(stored[replay])},
            "every generated value is different": len(set(stored.values())) == len(stored),
            "the output names each secret": all(name in text for name in CREATED),
            "no value is in the output, the log or a file": bool(stored) and not leaked,
            "the output does not hold the key": DATA_KEY not in text and ACCOUNT not in text,
            "the apply lock is given back": store.apply_lock is None,
            "a second run exits 0 and changes nothing": again == 0 and store.values == stored and len(store.changed()) == len(order),
            "the second run shows no value": not made.leaks(second),
        }


def a_partial_run_is_finished(root: Path) -> dict[str, bool]:
    """A run that a refused write stops names the secret and says that nothing is lost; the next run creates the rest and keeps what the first one made."""
    checks: dict[str, bool] = {}
    for short in ("airflow_jwt_secret", "redis_exporter_password", "openmetadata_db_password", "model_api_key_hashes"):
        refused = secret_name(short)
        with scene(root) as made:
            store = made.parameters
            store.values[secret_name("redis_password")] = "kept-" + os.urandom(16).hex()
            store.refused_names.add(refused)
            store.echo_values = True
            code, text = made.run()
            first = dict(store.values)
            writes = len(store.changed())
            store.refused_names.clear()
            again, second = made.run()
            checks[f"a refused write of {short} stops the run with exit 1 and its name"] = code == 1 and refused not in first and f"{refused} failed" in text
            checks[f"the run that {short} stopped made some secrets and not all"] = 1 < len(first) < len(CREATED)
            checks[f"the stopped run says that a second run finishes it ({short})"] = "Run this command again" in text
            checks[f"the run after {short} creates only the rest"] = (
                again == 0
                and set(store.values) == CREATED
                and first.items() <= store.values.items()
                and len(store.changed()) == writes + len(CREATED) - len(first)
            )
            checks[f"neither run shows a value ({short})"] = not made.leaks(text + second)
    return checks


def too_early_is_refused(root: Path) -> dict[str, bool]:
    """Before the key policy lets the project write secrets, and with settings that name another project, the command says what to do and sends no request."""
    checks: dict[str, bool] = {}
    for stage in (None, *data_key_cutover.STAGES[:-1]):
        with scene(root, stage) as made:
            code, text = made.run()
            checks[f"the stage {stage} is refused with the step that comes first"] = code == 1 and "too early" in text and "Order of a new account" in text
            checks[f"the stage {stage} creates nothing"] = not made.parameters.log and not made.parameters.lock_requests
    with scene(root, project="another_project") as made:
        code, text = made.run()
        checks["settings that name another project than the rendered ones are refused"] = code == 1 and "PROJECT_NAME" in text and not made.parameters.log
    with scene(root) as made:
        (made.root / ".env").unlink()
        code, text = made.run()
        checks["a checkout without settings is refused"] = code == 1 and ".env" in text and not made.parameters.log
    return checks


def an_unclear_store_is_refused(root: Path) -> dict[str, bool]:
    """Nothing is created while the state of one secret is unknown, and nothing that exists is changed to make a value fit."""
    checks: dict[str, bool] = {}
    with scene(root) as made:
        made.parameters.denied.add("GetParameter")
        code, text = made.run()
        checks["a denied check stops the run before a write"] = code == 1 and not made.parameters.changed() and "AccessDenied" in text
    with scene(root) as made:
        plain = secret_name("model_api_mlflow_credential")
        made.parameters.values[plain], made.parameters.types[plain] = "plain-" + os.urandom(8).hex(), "String"
        code, text = made.run()
        checks["a secret that is no SecureString stops the run before a write"] = code == 1 and not made.parameters.changed() and plain in text
    page, replay, hashes = KEY_NAMES
    for lost in (page, replay):
        with scene(root) as made:
            store, values = made.parameters, full_set()
            values[hashes] = json.dumps({"streamlit": keys.hash_key(values[page])})
            del values[lost]
            store.values.update(values)
            code, text = made.run()
            checks[f"hashes without their key {lost} are left as they are"] = code == 1 and store.values == values and not store.changed()
            checks[f"the refusal for {lost} names the command that decides"] = hashes in text and "create_serving_secrets" in text and not made.leaks(text)
    return checks


def the_values_have_their_form(root: Path) -> dict[str, bool]:
    """Each generated value has the form that its reader takes, and a value in another form is never stored."""
    [form] = re.findall(r'^PASSWORD = re\.compile\(r"(.+)"\)$', (root / "services/mlflow/start_server.py").read_text(encoding="utf-8"), re.MULTILINE)
    checks: dict[str, bool] = {}
    with scene(root) as made:
        made.run()
        value = {name: made.parameters.values.get(secret_name(name), "") for name in create_project_secrets.GENERATED}
        checks["the Fernet key is a Fernet key"] = secret_store.is_fernet_key(value["airflow_fernet_key"])
        checks["the MLflow start accepts the administrator password"] = re.fullmatch(form, value["mlflow_admin_password"]) is not None
        checks["the token secret has the 64 bytes of HS512"] = len(value["airflow_jwt_secret"].encode()) >= 64
        checks["every other value is safe in an address and at least 32 characters"] = all(
            re.fullmatch(r"[A-Za-z0-9_-]{32,}", text) for name, text in value.items() if name != "airflow_fernet_key"
        )
    for name, bad in (("airflow_fernet_key", "A" * 44), ("airflow_jwt_secret", "a" * 63), ("mlflow_admin_password", "p@ss/word" * 5)):
        kind = create_project_secrets.GENERATED[name]
        with scene(root) as made, mock.patch.dict(create_project_secrets.GENERATED, {name: (lambda bad=bad: bad, kind[1])}):
            code, text = made.run()
            checks[f"a value for {name} in another form is refused, not stored and not shown"] = (
                code == 1 and secret_name(name) not in made.parameters.values and secret_name(name) in text and bad not in text
            )
    return checks


def the_rest_is_listed(root: Path) -> dict[str, bool]:
    """The secrets that a later step makes and those that a person brings are listed with their state, and neither changes the outcome."""
    later, bot = secret_name("aws_polaris_reader_client_id"), secret_name("openmetadata_bot_lineage")
    checks: dict[str, bool] = {}
    with scene(root) as made:
        (made.root / ".env").write_text((made.root / ".env").read_text() + "HUD_SECRET_NAME=another_hud_name\n", encoding="utf-8")
        store = made.parameters
        store.values[later] = "later-" + os.urandom(16).hex()
        store.shared["dhi_token"] = "brought-" + os.urandom(16).hex()
        code, text = made.run()
        lines = text.splitlines()

        def line(name: str) -> str:
            return next((line for line in lines if line.startswith(f"{name}: ")), "")

        checks["missing later and brought secrets leave the exit code 0"] = code == 0
        checks["a later secret shows its state and its command"] = "present" in line(later) and "catalog-setup principal --identity reader" in line(later)
        checks["a later secret that is absent shows that it comes later"] = "comes later" in line(bot) and "host_session" in line(bot)
        checks["a brought secret that can be read shows it"] = "readable" in line("dhi_token")
        checks["a brought secret that is absent shows it"] = "missing" in line("bls_api_key") and "missing" in line("jev_api_key")
        checks["the name that .env sets is the one checked and shown"] = "missing" in line("another_hud_name") and not line("hud_api_key")
        checks["no brought value is shown"] = store.shared["dhi_token"] not in text and not made.leaks(text)
        checks["nothing is written for them"] = set(store.values) == CREATED | {later} and set(store.shared) == {"dhi_token"}
    with scene(root) as made:
        made.parameters.denied.add("GetSecretValue")
        code, text = made.run()
        checks["a brought secret that the project may not read says so"] = code == 0 and "dhi_token: not readable (AccessDeniedException)" in text
    with scene(root) as made:
        made.parameters.values[later], made.parameters.types[later] = "later-" + os.urandom(16).hex(), "String"
        code, text = made.run()
        checks["a later secret that cannot be checked says why and is not called absent"] = (
            code == 0 and f"{later}: not checked (" in text and "exists as String" in text and not made.leaks(text)
        )
    with scene(root) as made:
        (made.root / ".env").unlink()
        code, text = made.run("--list")
        lines = text.splitlines()
        checks["the list alone needs no settings and sends no request"] = code == 0 and not made.parameters.log and not made.parameters.lock_requests
        checks["the list names each secret with a command"] = all(
            any(line.startswith(f"{name}: ") and "python -m scripts." in line for line in text.splitlines()) for name in CREATED
        )
        parts = ("  Where: ", "  Without it: ", "  Runs without it: ")
        after = {name: lines[at + 1 : at + 4] for name in SHARED_NAMES for at, line in enumerate(lines) if line.startswith(f"{name}: ")}
        checks["each brought secret says where it comes from, what stops without it and whether the project runs without it"] = set(after) == set(
            SHARED_NAMES
        ) and all(len(found) == 3 and all(text.startswith(part) for text, part in zip(found, parts, strict=True)) for found in after.values())
        checks["the list says when the command runs"] = "before the services stack" in text
    return checks


def noted(shown: list[str], store: StandIn, say: Callable[[str], None], line: str) -> None:
    """Print a line, and keep it behind the number of writes that the store had taken by then."""
    shown.append(f"{len(store.changed())} {line}")
    say(line)


def every_state_is_read_first(root: Path) -> dict[str, bool]:
    """The command asks for every secret that it may ask for, and shows what it found, before it writes the first one."""
    short = {name for name in create_project_secrets.LISTED if name != create_project_secrets.PSEUDONYM}
    wanted = {("GetParameter", secret_name(name)) for name in short} | {("GetSecretValue", name) for name in SHARED_NAMES}
    checks: dict[str, bool] = {}
    for label, denied in (("missing", False), ("denied", True)):
        with scene(root) as made:
            store = made.parameters
            if denied:
                store.denied.add("GetSecretValue")
            shown: list[str] = []
            with mock.patch.object(create_project_secrets, "say", partial(noted, shown, store, create_project_secrets.say)):
                code, _ = made.run()
            requests = list(store.log)
            first = next((at for at, (action, _) in enumerate(requests) if action == "PutParameter"), 0)
            checks[f"every state is asked for before the first write ({label} shared secrets)"] = first > 0 and wanted <= set(requests[:first])
            checks[f"each shared secret is shown before the first write ({label})"] = all(
                any(line.startswith(f"0 {name}: ") for line in shown) for name in SHARED_NAMES
            )
            checks[f"each later secret is shown before the first write ({label})"] = all(
                any(line.startswith(f"0 {secret_name(name)}: ") for line in shown)
                for step in create_project_secrets.LATER
                for name in step.names
                if name != create_project_secrets.PSEUDONYM
            )
            checks[f"the shared secrets hold back no creation ({label})"] = code == 0 and set(store.values) == CREATED
            checks[f"no pseudonym key is asked for ({label})"] = not any("pseudonym" in name for _, name in requests)
    with scene(root) as made:
        store = made.parameters
        store.server_errors.add("GetSecretValue")
        code, text = made.run()
        checks["a shared secret whose service fails holds back no creation and says so"] = (
            code == 0 and set(store.values) == CREATED and "bls_api_key: not readable (" in text
        )
    return checks


def unlisted_secrets_stop_the_run(root: Path) -> dict[str, bool]:
    """A secret of the store that the list does not hold is named before anything is created. A String parameter and a key version stop nothing."""
    unlisted = [secret_name(name) for name in ("new_password", "redis_password-2", "pseudonym_key_other")]
    version, plain = secret_name("pseudonym_key_v1"), secret_name("host_launch_hold")
    checks: dict[str, bool] = {}
    for label, kept in (("a new set", {}), ("a full set", full_set())):
        with scene(root) as made:
            store = made.parameters
            store.values.update({**kept, **{name: "unlisted-" + os.urandom(16).hex() for name in unlisted}})
            before = dict(store.values)
            code, text = made.run()
            refusal = text.partition("does not list")[0].splitlines()[-1]
            checks[f"a secret that is not listed stops the run with its name ({label})"] = (
                code == 1 and all(name in refusal for name in unlisted) and not made.leaks(text)
            )
            checks[f"nothing is created beside it ({label})"] = store.values == before and not store.changed() and not store.lock_requests
    with scene(root) as made:
        store = made.parameters
        store.values.update({version: "key-" + os.urandom(16).hex(), plain: "open"})
        store.types[plain] = "String"
        code, text = made.run()
        checks["a String parameter and a pseudonym key version stop nothing"] = code == 0 and set(store.values) == CREATED | {version, plain}
        checks["neither is reported"] = plain not in text and version not in text
        checks["the value of the key is not asked for"] = version not in {name for _, name in store.log} | set(store.decrypted)
    with scene(root) as made, mock.patch.object(secret_store_stand_in, "DESCRIBE_PAGE", 0):
        made.parameters.values[version] = "key-" + os.urandom(16).hex()
        code, text = made.run()
        checks["a listing that does not end stops the run before a write"] = code == 1 and "the listing did not end" in text and not made.parameters.changed()
    with scene(root) as made:
        made.parameters.denied.add("DescribeParameters")
        code, text = made.run()
        checks["a denied listing stops the run before a write"] = code == 1 and "AccessDenied" in text and not made.parameters.changed()
    return checks


def sessions_at(endpoint: str) -> type[boto3.Session]:
    """The sessions of the AWS library, with the two secret stores at the stand-in."""

    class Session(boto3.Session):
        def client(self, service_name: str, *arguments: Any, **options: Any) -> Any:
            if service_name in ("ssm", "secretsmanager"):
                options["endpoint_url"] = endpoint
            made: Any = super()
            return made.client(service_name, *arguments, **options)

    return Session


def another_project_has_its_own_names(root: Path) -> dict[str, bool]:
    """A set with another PROJECT_NAME: every name that the command asks for, writes and prints is in the folder of that project. The command runs without a
    stand-in endpoint, so it takes the project, the profile and the region from the rendered settings; only its clients then reach the stand-in."""
    project = "another_project"
    mine = {project_names.for_project(name, project) for name in CREATED}
    version, stray = f"/{project}/pseudonym_key_v1", f"/{project}/new_password"
    checks: dict[str, bool] = {}
    with scene(root, project=project) as made, mock.patch.object(boto3, "Session", sessions_at(made.parameters.endpoint)):
        store = made.parameters
        settings = {"aws_profile": f"{project}_dev", "aws_region": "us-west-2", "project_name": project}
        (made.root / project_names.SETTINGS_FILE).write_text(json.dumps(settings), encoding="utf-8")

        def run(*arguments: str) -> tuple[int, str]:
            return captured(lambda: create_project_secrets.main(["--root", str(made.root), *arguments]))

        store.values[version] = "key-" + os.urandom(16).hex()
        code, text = run()
        asked = {name for action, name in store.log if action in ("GetParameter", "PutParameter")}
        checks["the run exits 0 and creates every secret under the new name"] = code == 0 and set(store.values) == mine | {version}
        checks["no request and no printed line holds the committed project"] = secret_store.PREFIX not in text and not any(PROJECT in name for name in asked)
        checks["every created secret is printed under the new name"] = all(f"{name}: missing" in text for name in mine)
        store.values[stray] = "unlisted-" + os.urandom(16).hex()
        code, text = run()
        checks["a secret of the new folder that is not listed stops the run"] = code == 1 and f"holds {stray}, which" in text
        code, text = run("--list")
        checks["the list alone shows the new names"] = code == 0 and secret_store.PREFIX not in text and all(f"{name}: " in text for name in mine)
    return checks


def a_pipe_shows_the_states_first(root: Path) -> dict[str, bool]:
    """With the output in a pipe, the whole list has arrived when the first create reaches the store."""
    names = [*(secret_name(name) for name in create_project_secrets.LISTED if name != create_project_secrets.PSEUDONYM), *SHARED_NAMES]
    last = f"{SHARED_NAMES[-1]}: "
    received, at_create = bytearray(), bytearray()
    arrived = threading.Event()
    reading, writing = os.pipe()

    def read() -> None:
        while part := os.read(reading, 65536):
            received.extend(part)
            if all(f"\n{name}: " in received.decode(errors="ignore") for name in names):
                arrived.set()

    def first_create() -> None:
        arrived.wait(PIPE_SECONDS)
        at_create.extend(received)

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    try:
        with scene(root) as made:
            made.parameters.before["CreateParameter"] = first_create
            with open(writing, "w", encoding="utf-8") as output, contextlib.redirect_stdout(output):
                code = create_project_secrets.main(["--root", str(made.root)], made.parameters.endpoint)
            created = set(made.parameters.values) == CREATED
    finally:
        reader.join(PIPE_SECONDS)
        os.close(reading)
    before = at_create.decode()
    return {
        "the run through a pipe creates every secret": code == 0 and created,
        "the pipe held the state of every secret when the first create arrived": all(f"\n{name}: " in before for name in names),
        "the pipe held the last lines of the list too": last in received.decode() and "Runs without it" in before.rpartition(last)[2],
    }


CASES: dict[str, Case] = {
    "a_full_set_is_left_alone": a_full_set_is_left_alone,
    "a_new_set_is_created": a_new_set_is_created,
    "a_partial_run_is_finished": a_partial_run_is_finished,
    "too_early_is_refused": too_early_is_refused,
    "an_unclear_store_is_refused": an_unclear_store_is_refused,
    "the_values_have_their_form": the_values_have_their_form,
    "the_rest_is_listed": the_rest_is_listed,
    "every_state_is_read_first": every_state_is_read_first,
    "unlisted_secrets_stop_the_run": unlisted_secrets_stop_the_run,
    "another_project_has_its_own_names": another_project_has_its_own_names,
    "a_pipe_shows_the_states_first": a_pipe_shows_the_states_first,
}
