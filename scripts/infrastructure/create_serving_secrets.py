"""Create the serving secrets once in Parameter Store and run the shared model API account check; no value is printed, logged or kept in a file.

Run from the repository root with the project profile; the owner opens a port forward to the MLflow tracking server first (``--mlflow-url`` must be a
loopback address)::

    .venv/bin/python -m scripts.infrastructure.create_serving_secrets --hai-types HAI_1,HAI_2 --mlflow-url http://127.0.0.1:5000

1. ``grafana_admin_password``: a random SecureString, created when absent.
2. The two callers of the model API: ``streamlit_model_api_key`` (the page) and ``canary_replay_model_api_key`` (the canary phase of the promote job), both
   random, and ``model_api_key_hashes``, the JSON object ``{"streamlit": "<SHA-256 of the key>", "canary_replay": "<SHA-256 of the key>"}`` that
   ``scripts/serving/keys.py`` reads. Each is created when absent. Hashes that exist without a ``canary_replay`` entry gain that one entry, every other entry
   stays, and the model API knows the key after its next start. No key and no entry is ever replaced: hashes without a ``streamlit`` entry, an entry with
   another hash and an entry whose key is missing are refused by name. Run one copy of the tool at a time, because the store has no conditional overwrite.
3. ``model_api_mlflow_user`` (value ``model_api``) and ``model_api_mlflow_credential`` (random), created when absent. With ``--mlflow-url`` the tool then
   reads the administrator password from ``mlflow_admin_password`` into memory only and calls ``ensure_account`` of ``infra/services/scripts/mlflow_user.py``,
   the one owner of the model API account: that check creates the MLflow user (the credential travels in a JSON body, never in an address or the command
   line), logs in with the stored credential and refuses a user that has another password, grants READ on registered model ``hai_model_<T>`` and experiment
   ``hai_training_<T>`` of each served type, also before its first training run, and refuses a DENY. The restore task (``mlflow_user``) runs the same check
   after every host start. This tool holds no account or grant logic of its own.

The served types come from ``--hai-types`` (the ``MODEL_API_HAI_TYPES`` text), else ``--preparation-inputs`` (the reviewed services input file: the setting
``model_api_hai_types`` sits under its ``variables`` object, as ``data_contracts/infrastructure/services_preparation.schema.json`` defines; a file without
the setting serves the default of the ``model_api_hai_types`` variable in ``infra/services/model_api.tf``; the file is read like the deployment inputs,
so a repeated JSON member is refused), else the ``MODEL_API_HAI_TYPES`` environment variable.
The output says ``created`` or ``present`` for each secret, or ``canary_replay added`` for hashes that gained the entry, and gives the lines of the check.
A secret that cannot be set refuses by name, the other independent values are still made and the exit code is 1.
The account check ends at one run deadline of ``RUN_SECONDS`` for the whole MLflow step, response bodies included.
"""

from __future__ import annotations

import argparse
import functools
import importlib.util
import json
import os
import re
import secrets
import sys
import time
import urllib.parse
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.infrastructure import secret_store
from scripts.infrastructure.capture_reader import CaptureError, read_capture_with_digest
from scripts.sdk_logs import quiet_sdk_logs
from scripts.serving import keys

REPO_ROOT = Path(__file__).resolve().parents[2]
ACCOUNT_CHECK = "infra/services/scripts/mlflow_user.py"
# Read by path: this tool stays light and imports nothing from the render modules.
SERVICES_SCHEMA = REPO_ROOT / "data_contracts/infrastructure/services_preparation.schema.json"
# The Terraform variable that declares the default served types: the one source of the default for a reviewed file that omits the setting.
SERVICES_MODEL_API = REPO_ROOT / "infra/services/model_api.tf"
MLFLOW_USER_VALUE = "model_api"
ADMIN_USER = "admin"
PAGE_KEY_ID = "streamlit"
REPLAY_KEY_ID = "canary_replay"
API_KEY_BYTES = 24
TYPE_LIST = re.compile(r"HAI_[1-6](,HAI_[1-6]){0,5}")


class ServingSecretsError(RuntimeError):
    """A serving secret or MLflow step was refused or failed; the message names the secret or object and the action, never a value."""


def new_api_key() -> str:
    """A model API key: 24 random bytes as hex, the text its caller presents and the key ring hashes."""
    return secrets.token_hex(API_KEY_BYTES)


def reviewed_types(inputs: Path) -> str:
    """The ``model_api_hai_types`` setting, under ``variables``, of a services input file that must follow the services preparation schema."""
    # Imported here so that only a run that reads a services input file loads the package.
    from jsonschema import Draft202012Validator

    try:
        document, _ = read_capture_with_digest(inputs)
        schema = json.loads(SERVICES_SCHEMA.read_text(encoding="utf-8"))
        if next(Draft202012Validator(schema).iter_errors(document), None) is not None:
            raise ServingSecretsError("the services input file does not follow the services preparation schema")
        variables = document["variables"]
        if "model_api_hai_types" in variables:
            return str(variables["model_api_hai_types"])
        return secret_store.terraform_variables(SERVICES_MODEL_API)["model_api_hai_types"]
    except CaptureError as error:
        raise ServingSecretsError(f"the services input file is refused: {error}") from None
    except (OSError, ValueError, KeyError):
        raise ServingSecretsError("the default of model_api_hai_types cannot be read") from None


def served_types(flag: str | None, inputs: Path | None, environ: Mapping[str, str]) -> tuple[str, ...]:
    """The served HAI types from the flag, else the reviewed services input file, else ``MODEL_API_HAI_TYPES``; distinct and from HAI_1 to HAI_6."""
    if flag is not None:
        text = flag
    elif inputs is not None:
        text = reviewed_types(inputs)
    elif environ.get("MODEL_API_HAI_TYPES") is not None:
        text = environ["MODEL_API_HAI_TYPES"]
    else:
        raise ServingSecretsError("no served HAI types: pass --hai-types or --preparation-inputs, or set MODEL_API_HAI_TYPES")
    types = tuple(text.split(",")) if isinstance(text, str) else ()
    if not isinstance(text, str) or not TYPE_LIST.fullmatch(text) or len(set(types)) != len(types):
        raise ServingSecretsError("the served HAI types must be distinct types from HAI_1 to HAI_6 separated by commas")
    return types


def loopback_address(url: str) -> tuple[str, int]:
    """The host and port of an ``http`` loopback address without a user, path or query; anything else is refused before a password is read."""
    try:
        parsed = urllib.parse.urlparse(url)
        port = parsed.port or 80
    except ValueError:
        raise ServingSecretsError("the MLflow address is not valid") from None
    if (
        parsed.scheme != "http"
        or parsed.hostname not in secret_store.LOOPBACK
        or parsed.username
        or parsed.password
        or parsed.path not in ("", "/")
        or parsed.query
    ):
        raise ServingSecretsError(
            "the MLflow address must be an http loopback address such as http://127.0.0.1:5000 (open a port forward); it must not hold a user"
        )
    return str(parsed.hostname), port


def say(line: str) -> None:
    sys.stdout.write(line + "\n")


def state(created: bool) -> str:
    return "created" if created else "present"


def ensure_grafana(store: secret_store.SecretStore) -> bool:
    _, created = store.ensure(secret_store.GRAFANA_ADMIN_PASSWORD, secret_store.new_password)
    say(f"{store.named(secret_store.GRAFANA_ADMIN_PASSWORD)}: {state(created)}")
    return True


def hash_entries(name: str, text: str) -> dict[str, str]:
    """The entries of the hashes stored under ``name``, refused when they are not a key ring; the message names the parameter only."""
    try:
        entries: dict[str, str] = json.loads(text)
        keys.KeyRing.from_hashes(entries)
    except (ValueError, TypeError, AttributeError, keys.KeyRingInvalid):
        raise ServingSecretsError(f"{name}: is not a JSON object of key identifiers to SHA-256 hashes; left unchanged") from None
    return entries


def check_entry(name: str, entries: Mapping[str, str], key_id: str, key_name: str, key: str) -> None:
    """Refuse hashes stored under ``name`` whose entry for the caller is missing or is not the SHA-256 of its key; the message names the parameters only."""
    if key_id not in entries:
        raise ServingSecretsError(f"{name}: has no {key_id} entry for {key_name}; left unchanged")
    if entries[key_id] != keys.hash_key(key):
        raise ServingSecretsError(f"{name}: its {key_id} entry is not the SHA-256 of {key_name}; left unchanged")


def ensure_api_keys(store: secret_store.SecretStore) -> bool:
    """Create the page key, the canary replay key and the hashes that name both, or add the replay entry to hashes that lack it.

    Everything that exists is checked before anything is created, so a refusal leaves the store as it was. The replay key is stored before its entry, so a run
    that ends in between is finished by the next one with the same key."""
    wanted = (secret_store.STREAMLIT_MODEL_API_KEY, secret_store.CANARY_REPLAY_MODEL_API_KEY, secret_store.MODEL_API_KEY_HASHES)
    page_name, replay_name, hashes_name = (store.named(name) for name in wanted)
    text, hashes_state = store.find(hashes_name), state(False)
    if text is not None:
        entries = hash_entries(hashes_name, text)
        for key_id, key_name in ((PAGE_KEY_ID, page_name), (REPLAY_KEY_ID, replay_name)):
            key = store.find(key_name)
            if key is None and (key_id in entries or key_id == PAGE_KEY_ID):
                raise ServingSecretsError(f"{hashes_name}: exists and {key_name} does not, so no new key can match its {key_id} entry; left unchanged")
            if key is not None and (key_id in entries or key_id == PAGE_KEY_ID):
                check_entry(hashes_name, entries, key_id, key_name, key)
    page_key, page_created = store.ensure(page_name, new_api_key)
    replay_key, replay_created = store.ensure(replay_name, new_api_key)
    if text is None:
        made = {PAGE_KEY_ID: keys.hash_key(page_key), REPLAY_KEY_ID: keys.hash_key(replay_key)}
        text, created = store.ensure(hashes_name, lambda: json.dumps(made))
        hashes_state = state(created)
    entries = hash_entries(hashes_name, text)
    check_entry(hashes_name, entries, PAGE_KEY_ID, page_name, page_key)
    if REPLAY_KEY_ID not in entries:
        store.put(hashes_name, json.dumps({**entries, REPLAY_KEY_ID: keys.hash_key(replay_key)}))
        hashes_state = f"{REPLAY_KEY_ID} added"
    else:
        check_entry(hashes_name, entries, REPLAY_KEY_ID, replay_name, replay_key)
    say(f"{page_name}: {state(page_created)}")
    say(f"{replay_name}: {state(replay_created)}")
    say(f"{hashes_name}: {hashes_state}")
    return True


def ensure_mlflow_login(store: secret_store.SecretStore) -> tuple[str, str]:
    """Create the model API's MLflow user name and credential parameters and return both values."""
    user, user_created = store.ensure(secret_store.MODEL_API_MLFLOW_USER, lambda: MLFLOW_USER_VALUE)
    credential, credential_created = store.ensure(secret_store.MODEL_API_MLFLOW_CREDENTIAL, secret_store.new_password)
    say(f"{store.named(secret_store.MODEL_API_MLFLOW_USER)}: {state(user_created)}")
    say(f"{store.named(secret_store.MODEL_API_MLFLOW_CREDENTIAL)}: {state(credential_created)}")
    return user, credential


@functools.cache
def account_check(root: Path) -> Any:
    """The shared account check module, loaded from its file in the services scripts (the task runs the same file)."""
    path = root / ACCOUNT_CHECK
    spec = importlib.util.spec_from_file_location("mlflow_user_check", path)
    if spec is None or spec.loader is None:
        raise ServingSecretsError(f"{ACCOUNT_CHECK} cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(module)
    except (OSError, SyntaxError) as error:
        raise ServingSecretsError(f"{ACCOUNT_CHECK} cannot be loaded ({type(error).__name__})") from None
    return module


def check_account(root: Path, store: secret_store.SecretStore, host: str, port: int, login: tuple[str, str], hai_types: tuple[str, ...]) -> bool:
    """Read the MLflow administrator password into memory and run the shared account check; a refusal of the check is this tool's refusal."""
    check = account_check(root)
    address = f"http://[{host}]:{port}" if ":" in host else f"http://{host}:{port}"
    try:
        check.ensure_account(
            address, (ADMIN_USER, store.get(secret_store.MLFLOW_ADMIN_PASSWORD)), login[0], login[1], hai_types, time.monotonic() + check.RUN_SECONDS
        )
    except check.Refused as refusal:
        raise ServingSecretsError(f"the MLflow account check at {host}:{port} refused: {refusal}") from None
    return True


def attempt(call: Callable[[], Any]) -> Any:
    """The call's result, or ``None`` after the refusal went to standard error; a refusal of one value never stops the independent ones."""
    try:
        return call()
    except (secret_store.SecretStoreError, ServingSecretsError) as error:
        sys.stderr.write(f"{error}\n")
        return None


def run(root: Path, endpoint: str | None = None, mlflow_url: str | None = None, hai_types: tuple[str, ...] = ()) -> int:
    """Create the absent secrets and, with ``mlflow_url``, run the shared account check. Return 0, or 1 after a refusal or failure; ``endpoint`` is for tests.

    The AWS SDK writes the body of a put request, which holds the value, to its debug log, so its debug logs stay off for the whole run.
    """
    with quiet_sdk_logs():
        return run_steps(root, endpoint, mlflow_url, hai_types)


def run_steps(root: Path, endpoint: str | None, mlflow_url: str | None, hai_types: tuple[str, ...]) -> int:
    """The steps of ``run``, with the SDK debug logs already off."""
    try:
        address = loopback_address(mlflow_url) if mlflow_url else None
        store = secret_store.open_store(root, endpoint)
    except (secret_store.SecretStoreError, ServingSecretsError) as error:
        sys.stderr.write(f"{error}\n")
        return 1
    failed = False
    for step in (ensure_grafana, ensure_api_keys):
        failed = attempt(functools.partial(step, store)) is None or failed
    login = attempt(lambda: ensure_mlflow_login(store))
    if login is None:
        return 1
    if address is not None:
        host, port = address
        failed = attempt(lambda: check_account(root, store, host, port, login, hai_types)) is None or failed
    return 1 if failed else 0


def parser() -> argparse.ArgumentParser:
    """The command line; no option takes a secret."""
    command = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    command.add_argument(
        "--root", type=Path, default=REPO_ROOT, help="the repository folder that holds the rendered deployment variables and the account check"
    )
    command.add_argument("--hai-types", action=Once, help="the served HAI types as the MODEL_API_HAI_TYPES text, for example HAI_1,HAI_2")
    command.add_argument("--preparation-inputs", type=Path, help="the reviewed services input file; its variables.model_api_hai_types names the served types")
    command.add_argument("--mlflow-url", help="a loopback address of the MLflow tracking server (a port forward): run the model API account check")
    return command


def main(argv: list[str] | None = None, endpoint: str | None = None) -> int:
    """Run the tool for the command line; ``endpoint`` is only for a loopback stand-in in tests."""
    arguments = parser().parse_args(sys.argv[1:] if argv is None else argv)
    types: tuple[str, ...] = ()
    if arguments.mlflow_url:
        try:
            types = served_types(arguments.hai_types, arguments.preparation_inputs, os.environ)
        except ServingSecretsError as error:
            sys.stderr.write(f"{error}\n")
            return 1
    return run(arguments.root, endpoint, arguments.mlflow_url, types)


if __name__ == "__main__":
    raise SystemExit(main())
