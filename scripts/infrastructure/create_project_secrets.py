"""List every secret of the project with the command that makes it, and create the missing ones that need nothing but the store.

Run from the repository root with the project profile, after the data key and the IAM roles exist and before the services stack is applied::

    .venv/bin/python -m scripts.infrastructure.create_project_secrets --list    # the list alone: no settings, no AWS call
    .venv/bin/python -m scripts.infrastructure.create_project_secrets           # the list with each state, then the missing secrets

The key policy lets the project write a secret from the cutover stage ``parameters-named`` on, so an earlier run is refused before any call to Parameter Store.
Every secret is written under the key of that record. The command reads and shows the state of every secret before it writes the first one, and creates nothing
while one of its own cannot be checked or the store holds a secret that the list does not name. It then runs the create command of each missing secret and makes
the values that have no command of their own. It never overwrites, and a value is in memory only. The first failure ends the run, and the next run creates what
is still missing.

Two more groups are listed with their state and hold back nothing: the secrets that a later step makes and the shared secrets that a person brings.
"""

from __future__ import annotations

import argparse
import functools
import os
import re
import secrets
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

from scripts import data_key, project_names
from scripts.infrastructure import (
    create_airflow_admin_password,
    create_model_api_redis_password,
    create_polaris_db_password,
    create_postgres_exporter_password,
    create_redis_exporter_password,
    create_serving_secrets,
    external_secrets,
    openmetadata_secrets,
    secret_store,
)
from scripts.infrastructure.render_project_config import ConfigurationError, load_configuration, secret_name_inputs
from scripts.infrastructure.secret_metadata_apply import DeploymentReads, MetadataApplyError, is_key_version, recorded_key
from scripts.infrastructure.secret_store import SecretStore, SecretStoreError, secret_name
from scripts.sdk_logs import quiet_sdk_logs

REPO_ROOT = Path(__file__).resolve().parents[2]
PYTHON = ".venv/bin/python -m "
# A command that writes a secret on its own takes the key from the environment.
KEYED = f'{data_key.VARIABLE}="$(terraform -chdir=infra output -raw data_key_arn)" {PYTHON}'
OWN = PYTHON + "scripts.infrastructure.create_project_secrets"
WHEN = "Run it after the data key and the IAM roles exist and before the services stack is applied."
TOO_EARLY = (
    "too early: the key policy does not let the project write secrets yet, so nothing was created. First finish step 7 of 'Order of a new account' in "
    "docs/terraform_state_migration.md, which records the stage parameters-named"
)
# Airflow signs its tokens with HS512, whose key has at least 64 bytes (RFC 7518, section 3.2).
TOKEN_SECRET_BYTES = 64


@dataclass(frozen=True)
class Step:
    """Secrets that one command creates. ``create`` takes the store, the checkout and the endpoint of a test, and is false after a refusal that it printed."""

    names: tuple[str, ...]
    command: str
    create: Callable[[SecretStore, Path, str | None], bool]


@dataclass(frozen=True)
class Later:
    """Secrets that another step of the project makes, because their values come from a running service."""

    names: tuple[str, ...]
    command: str
    when: str


@dataclass(frozen=True)
class Brought:
    """A shared secret that a person puts in Secrets Manager by hand."""

    where: str
    without: str
    runs_without: str


def url_safe(value: str) -> bool:
    """Whether a value fits every reader of a generated password: an address, the MLflow start (16 to 128 characters) and a Redis user line."""
    return re.fullmatch(r"[A-Za-z0-9_-]{32,128}", value) is not None


def long_url_safe(value: str) -> bool:
    return url_safe(value) and len(value) >= TOKEN_SECRET_BYTES


# The values that no other command makes without starting a service: how each is made and the form that it must have before it is stored.
GENERATED: dict[str, tuple[Callable[[], str], Callable[[str], bool]]] = {
    "postgres_password": (secret_store.new_password, url_safe),
    "polaris_root_secret": (secret_store.new_password, url_safe),
    "airflow_db_password": (secret_store.new_password, url_safe),
    "airflow_fernet_key": (secret_store.new_fernet_key, secret_store.is_fernet_key),
    "airflow_jwt_secret": (functools.partial(secrets.token_urlsafe, TOKEN_SECRET_BYTES), long_url_safe),
    "airflow_api_secret_key": (secret_store.new_password, url_safe),
    "redis_password": (secret_store.new_password, url_safe),
    "mlflow_db_password": (secret_store.new_password, url_safe),
    "mlflow_admin_password": (secret_store.new_password, url_safe),
}


def new_value(name: str, shown: str) -> str:
    """A new value for the secret, which messages call ``shown``, refused before it reaches the store when it has not the form that its reader needs."""
    make, accepts = GENERATED[name]
    value = make()
    if not accepts(value):
        raise SecretStoreError(f"the value made for {shown} does not have the form that its reader needs, so it was not stored")
    return value


def generate(name: str, store: SecretStore, root: Path, endpoint: str | None) -> bool:
    shown = store.named(secret_name(name))
    _, created = store.ensure(secret_name(name), functools.partial(new_value, name, shown))
    say(f"{shown}: {'created' if created else 'present'}")
    return True


def model_api_keys(store: SecretStore, root: Path, endpoint: str | None) -> bool:
    """The two keys and their hashes. Hashes that exist without one of the keys are refused, because ``ensure_api_keys`` may replace them with new ones."""
    hashes = secret_name("model_api_key_hashes")
    if store.present(hashes):
        raise SecretStoreError(f"{store.named(hashes)} exists without one of its keys and this command changes nothing that exists; run {KEYED}{SERVING}")
    return create_serving_secrets.ensure_api_keys(store)


SERVING = "scripts.infrastructure.create_serving_secrets"
CREATED = (
    *(Step((name,), OWN, functools.partial(generate, name)) for name in GENERATED),
    Step(("polaris_db_password",), KEYED + create_polaris_db_password.__name__, lambda _, root, end: create_polaris_db_password.run(root, end) == 0),
    Step(("airflow_admin",), KEYED + create_airflow_admin_password.__name__, lambda _, root, end: create_airflow_admin_password.run(root, end) == 0),
    Step(
        ("model_api_redis_password",),
        KEYED + create_model_api_redis_password.__name__,
        lambda _, root, end: create_model_api_redis_password.run(root, end) == 0,
    ),
    Step(
        ("redis_exporter_password",),
        KEYED + create_redis_exporter_password.__name__,
        lambda _, root, end: create_redis_exporter_password.run(root, end) == 0,
    ),
    Step(
        ("postgres_exporter_password",),
        KEYED + create_postgres_exporter_password.__name__,
        lambda _, root, end: create_postgres_exporter_password.run(root, end) == 0,
    ),
    Step(
        ("openmetadata_admin_password", "openmetadata_db_password"),
        KEYED + openmetadata_secrets.__name__,
        lambda _, root, end: openmetadata_secrets.main(["--root", str(root)], end) == 0,
    ),
    Step(("grafana_admin_password",), KEYED + SERVING, lambda store, _, end: create_serving_secrets.ensure_grafana(store)),
    Step(("streamlit_model_api_key", "canary_replay_model_api_key", "model_api_key_hashes"), KEYED + SERVING, model_api_keys),
    Step(
        ("model_api_mlflow_user", "model_api_mlflow_credential"),
        KEYED + SERVING,
        lambda store, _, end: bool(create_serving_secrets.ensure_mlflow_login(store)),
    ),
)
HOST = PYTHON + "scripts.infrastructure.host_session "
NAMESPACES = "namespaces that are absent also need --namespace-approval <approval ID>"
LOCAL = "only for the catalog on your own computer"
PSEUDONYM = "pseudonym_key_"
LATER = (
    *(
        Later(
            (f"aws_polaris_{identity}_client_id", f"aws_polaris_{identity}_client_secret"),
            f"{HOST}catalog-setup principal --identity {identity}",
            f"host on; {NAMESPACES}",
        )
        for identity in ("reader", "e2e", "bronze", "silver", "gold", "features", "serving")
    ),
    Later(
        ("mlflow_metadata_reader_password",),
        f"AWS_PROFILE=<project profile> AWS_REGION=<region> MLFLOW_TRACKING_URI=http://localhost:5100 {KEYED}scripts.infrastructure.mlflow_reader_setup",
        "MLflow running, reached through a port forward to port 5100",
    ),
    Later(
        ("openmetadata_bot_lineage", "openmetadata_bot_ingestion"),
        HOST + "start",
        "the first start with the metadata catalog makes them; the first start of a new account also needs --new-databases --keep-on",
    ),
    Later(
        (PSEUDONYM,),
        PYTHON + "scripts.orchestration.trigger_dag --dag bronze_dag --mode real --run-id bronze_<ingestion run ID without ingestion_> --wait-seconds 14400",
        "the bronze job makes the key of each version when it first needs it; it follows an ingestion run that passed, so ingestion_0123abcd_2 gives "
        "bronze_0123abcd_2; for a retry take the run ID of the run that it retried",
    ),
    Later(("polaris_reader_client_id", "polaris_reader_client_secret"), KEYED + "scripts.lakehouse.catalog up", LOCAL),
    Later(("polaris_silver_client_id", "polaris_silver_client_secret"), KEYED + "scripts.lakehouse.silver_writer_setup", LOCAL),
    Later(("polaris_gold_client_id", "polaris_gold_client_secret"), KEYED + "scripts.lakehouse.gold_writer_setup", LOCAL),
)
# Every secret of the project's folder, by its short name.
LISTED: tuple[str, ...] = (*(name for step in CREATED for name in step.names), *(name for step in LATER for name in step.names))
SOURCE_KEY = "the first capture cannot take the {0} {1} units of its queue, so it ends as not complete"
# By the IAM variable that names the secret. The unit counts are those of config/acquisition/baseline_run/required_secrets.json.
BROUGHT = {
    "dhi_token_secret_name": Brought(
        "a read-only access token of the Docker account in DHI_USERNAME (https://docs.docker.com/security/access-tokens/)",
        "no image on a hardened base of dhi.io can be built or checked, and a new account has no image yet",
        "no",
    ),
    "bls_secret_name": Brought("https://data.bls.gov/registrationEngine/", SOURCE_KEY.format(260, "BLS"), "no: the first capture must be complete"),
    "census_secret_name": Brought("https://api.census.gov/data/key_signup.html", SOURCE_KEY.format(173, "Census"), "no: the first capture must be complete"),
    "hud_secret_name": Brought(
        "https://www.huduser.gov/portal/dataset/uspszip-api.html", SOURCE_KEY.format(20, "HUD"), "no: the first capture must be complete"
    ),
    "jev_secret_name": Brought(
        "your Jev account", "nothing in the project stops, because no code of it reads this key; external_secrets reports it as missing", "yes"
    ),
}


def say(line: str) -> None:
    sys.stdout.write(line + "\n")


def named(name: str, project: str) -> str:
    """The whole parameter name of the secret in the folder of ``project``."""
    return project_names.for_project(secret_name(name), project)


def brought_names(root: Path) -> dict[str, str]:
    """The Secrets Manager name of each shared secret by its variable: the one that ``.env`` sets, else the committed default."""
    named = secret_name_inputs(dict(dotenv_values(root / ".env", interpolate=False)))
    declared = secret_store.terraform_variables(root / secret_store.VARIABLES, named)
    return {variable: declared[variable] for variable in BROUGHT}


def show_rest(names: dict[str, str], later: Callable[[Later, str], str], brought: dict[str, str], project: str) -> None:
    """The later secrets and the shared ones, each with its state."""
    say("\nMade by a later step:")
    for step in LATER:
        for name in step.names:
            shown = f"{name}<version>" if name == PSEUDONYM else name
            say(f"{named(shown, project)}: {later(step, name)} ({step.command}; {step.when})")
    say("\nBrought by you, in Secrets Manager, by hand (.venv/bin/python -m scripts.infrastructure.external_secrets shows how):")
    for variable, name in names.items():
        about = BROUGHT[variable]
        say(f"{name}: {brought.get(name, 'not checked')}\n  Where: {about.where}\n  Without it: {about.without}\n  Runs without it: {about.runs_without}")


def show_list(root: Path) -> int:
    """The list alone, with no request, for the project of ``.env`` or, before there is one, the committed project."""
    names = brought_names(root)
    given = dotenv_values(root / ".env", interpolate=False).get("PROJECT_NAME")
    project = str(given) if project_names.usable(given) else project_names.DEFAULT_PROJECT
    say(f"{WHEN}\n\nCreated by {OWN}:")
    for step in CREATED:
        for name in step.names:
            say(f"{named(name, project)}: {step.command}")
    show_rest(names, lambda step, name: "later", {}, project)
    return 0


def require_in_time(root: Path, project: str) -> str:
    """The key that every secret is written under, refused before the project may use it and for settings of another project than ``project``, the one of the
    rendered inputs, whose folder the store writes to."""
    storage, _ = load_configuration(root / ".env", None)
    if storage["project_name"] != project:
        raise SecretStoreError(f"PROJECT_NAME in .env is not the project of the rendered inputs, {project}; render them again first. Nothing was created")
    key = recorded_key(root)
    if key == data_key.MANAGED_KEY:
        raise SecretStoreError(TOO_EARLY)
    return key


def state_of_later(store: SecretStore, step: Later, name: str) -> str:
    """Whether a later secret exists. The project may not read a pseudonym key."""
    if name == PSEUDONYM:
        return "not checked, the project may not read it"
    try:
        return "present" if store.present(secret_name(name)) else "comes later"
    except SecretStoreError as error:
        return f"not checked ({error})"


def require_listed(store: SecretStore, root: Path) -> None:
    """Refuse while the project's folder holds a secret that the list does not name. The names come from the store itself, with no value."""
    storage, _ = load_configuration(root / ".env", None)
    held = DeploymentReads(storage, lambda settings, service: store.parameters).secret_keys()
    listed = {named(name, store.project) for name in LISTED if name != PSEUDONYM}
    if unlisted := sorted(name for name in held if name not in listed and not is_key_version(name, store.project)):
        raise SecretStoreError(
            f"Parameter Store holds {', '.join(unlisted)}, which this command does not list, so nothing was created. Add each secret that the project uses to "
            "the list, with the command that makes it, and delete each one that nothing uses"
        )


def create_missing(root: Path, endpoint: str | None) -> int:
    """Look at every secret and show its state, then create the missing ones step by step. The first refusal ends the run."""
    names = brought_names(root)
    checker, store = secret_store.open_store(root, endpoint, writable=tuple(map(secret_name, LISTED))), secret_store.open_store(root, endpoint)
    os.environ[data_key.VARIABLE] = require_in_time(root, store.project)

    # Every read comes before the first write, so the person sees what is missing before anything changes.
    absent = {step: [name for name in step.names if not checker.present(secret_name(name))] for step in CREATED}
    say("Created by this command or by the command in brackets:")
    for step in CREATED:
        for name in step.names:
            say(f"{named(name, store.project)}: {'missing' if name in absent[step] else 'present'} ({step.command})")
    show_rest(names, functools.partial(state_of_later, checker), external_secrets.check_secrets(root, endpoint, list(names.values())), store.project)
    say("")
    sys.stdout.flush()
    require_listed(checker, root)
    for step in CREATED:
        if absent[step] and not step.create(store, root, endpoint):
            raise SecretStoreError(f"not every secret of this step was created: {', '.join(named(name, store.project) for name in step.names)}")
    say(f"\nEvery secret that this command creates is in place ({sum(len(step.names) for step in CREATED)}).")
    return 0


def build_parser() -> argparse.ArgumentParser:
    """The options of this command."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="the checkout that holds .env, the Terraform stacks and the rendered inputs")
    parser.add_argument("--list", action="store_true", help="print the list alone and make no AWS call")
    return parser


def main(argv: list[str] | None = None, endpoint: str | None = None) -> int:
    """Run the command line; ``endpoint`` is only for a loopback stand-in in tests."""
    arguments = build_parser().parse_args(sys.argv[1:] if argv is None else argv)
    try:
        with quiet_sdk_logs():
            return show_list(arguments.root) if arguments.list else create_missing(arguments.root, endpoint)
    except (SecretStoreError, create_serving_secrets.ServingSecretsError, ConfigurationError, MetadataApplyError) as error:
        sys.stderr.write(f"{error}\nRun this command again after that: it creates only what is missing.\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
