"""Read, create and put the project's managed secrets in AWS Systems Manager Parameter Store; a value lives in memory and nowhere else.

The 21 managed names are the committed defaults of the root variables in ``infra/iam/variables.tf``; ``terraform_defaults`` reads them back so a check
can compare the two. Each is a SecureString parameter named ``/healthcare_hai_prediction/<name_with_underscores>`` on the standard tier, encrypted with
the AWS managed key ``aws/ssm``. The five shared secrets stay in Secrets Manager, created by hand; this module only reads them. The project profile and
region come from the rendered ``infra/deployment.auto.tfvars.json``. Errors name the secret and the action, never a value.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
import secrets
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from scripts.sdk_logs import guard_client, quiet_sdk_logs, request_deadline

PREFIX = "/healthcare_hai_prediction/"
# Project fact 2: every resource carries Project = the project. A creator whose grant allows ssm:AddTagsToResource passes this to ``ensure``.
PROJECT_TAGS: list[dict[str, str]] = [{"Key": "Project", "Value": PREFIX.strip("/")}]
POSTGRES_PASSWORD = PREFIX + "postgres_password"
POLARIS_ROOT_SECRET = PREFIX + "polaris_root_secret"
POLARIS_READER_CLIENT_ID = PREFIX + "polaris_reader_client_id"
POLARIS_READER_CLIENT_SECRET = PREFIX + "polaris_reader_client_secret"
POLARIS_GOLD_CLIENT_ID = PREFIX + "polaris_gold_client_id"
POLARIS_GOLD_CLIENT_SECRET = PREFIX + "polaris_gold_client_secret"
POLARIS_SILVER_CLIENT_ID = PREFIX + "polaris_silver_client_id"
POLARIS_SILVER_CLIENT_SECRET = PREFIX + "polaris_silver_client_secret"
AIRFLOW_DB_PASSWORD = PREFIX + "airflow_db_password"
AIRFLOW_FERNET_KEY = PREFIX + "airflow_fernet_key"
AIRFLOW_JWT_SECRET = PREFIX + "airflow_jwt_secret"
AIRFLOW_API_SECRET_KEY = PREFIX + "airflow_api_secret_key"
AIRFLOW_ADMIN = PREFIX + "airflow_admin"
REDIS_PASSWORD = PREFIX + "redis_password"
MLFLOW_DB_PASSWORD = PREFIX + "mlflow_db_password"
MLFLOW_ADMIN_PASSWORD = PREFIX + "mlflow_admin_password"
GRAFANA_ADMIN_PASSWORD = PREFIX + "grafana_admin_password"
REDIS_EXPORTER_PASSWORD = PREFIX + "redis_exporter_password"
POSTGRES_EXPORTER_PASSWORD = PREFIX + "postgres_exporter_password"
MODEL_API_KEY_HASHES = PREFIX + "model_api_key_hashes"
MODEL_API_MLFLOW_USER = PREFIX + "model_api_mlflow_user"
MODEL_API_MLFLOW_CREDENTIAL = PREFIX + "model_api_mlflow_credential"
MODEL_API_REDIS_PASSWORD = PREFIX + "model_api_redis_password"
STREAMLIT_MODEL_API_KEY = PREFIX + "streamlit_model_api_key"
MANAGED = (
    POSTGRES_PASSWORD,
    POLARIS_ROOT_SECRET,
    POLARIS_READER_CLIENT_ID,
    POLARIS_READER_CLIENT_SECRET,
    POLARIS_GOLD_CLIENT_ID,
    POLARIS_GOLD_CLIENT_SECRET,
    POLARIS_SILVER_CLIENT_ID,
    POLARIS_SILVER_CLIENT_SECRET,
    AIRFLOW_DB_PASSWORD,
    AIRFLOW_FERNET_KEY,
    AIRFLOW_JWT_SECRET,
    AIRFLOW_API_SECRET_KEY,
    REDIS_PASSWORD,
    MLFLOW_DB_PASSWORD,
    MLFLOW_ADMIN_PASSWORD,
    GRAFANA_ADMIN_PASSWORD,
    REDIS_EXPORTER_PASSWORD,
    POSTGRES_EXPORTER_PASSWORD,
    MODEL_API_KEY_HASHES,
    MODEL_API_MLFLOW_USER,
    MODEL_API_MLFLOW_CREDENTIAL,
    MODEL_API_REDIS_PASSWORD,
    STREAMLIT_MODEL_API_KEY,
)
READ_ONLY = (AIRFLOW_ADMIN,)
# The five shared Secrets Manager secrets (project rule 35, amended Dec 15 2026): the four API keys and the Docker Hardened Images read token. The owner
# creates each one by hand, because several projects share them; this module and the project user only read them. Each name is a root variable whose committed
# default is the name below, and .env may set another name (render_project_config.SECRET_NAME_SETTINGS).
SHARED = ("bls_api_key", "census_api_key", "hud_api_key", "jev_api_key", "dhi_token")
API_KEY_VARIABLES = ("census_secret_name", "bls_secret_name", "hud_secret_name", "jev_secret_name")
SHARED_VARIABLES = (*API_KEY_VARIABLES, "dhi_token_secret_name")
DOCKER_READ_NAME_VARIABLE = "dhi_token_secret_name"
READ_ONLY_VARIABLES = ("airflow_admin_secret_name",)
JOB_READER_VARIABLES = ("aws_polaris_reader_client_id_name", "aws_polaris_reader_client_secret_name")
# Twelve of the fourteen AWS Polaris pair names: outside the 21 managed names, written only by the AWS catalog setup (scripts/lakehouse/aws_catalog_setup.py).
# The other two, the features pair, are declared beside the job writer variables (FEATURES_PAIR_VARIABLES).
AWS_POLARIS_VARIABLES = (
    *JOB_READER_VARIABLES,
    *(f"aws_polaris_{identity}_client_{part}_name" for identity in ("e2e", "bronze", "silver", "gold", "serving") for part in ("id", "secret")),
)
ROLE_VARIABLES = ("lakehouse_reader_role_name", "lakehouse_writer_role_name")
# The two catalog password names and the registry reader password name are declared beside the catalog's own IAM variables, not in variables.tf. Only the setup
# that creates each one writes it. The project user reads the registry reader password and nothing more.
OPENMETADATA_VARIABLES = ("openmetadata_admin_password_name", "openmetadata_db_password_name", "mlflow_metadata_reader_password_name")
OPENMETADATA_FILES = ("openmetadata.tf", "openmetadata_persistent.tf")
# The launch hold and apply lock parameter names are declared beside the Airflow launch role, which reads them; the services apply command manages them as the
# project user.
LAUNCH_HOLD_VARIABLES = ("host_launch_hold_parameter_name", "services_apply_lock_parameter_name")
LAUNCH_HOLD_FILES = ("airflow_launch.tf",)
# The names the project user must not touch under the project folder are the pseudonym key prefix (every key version) and the two catalog bot tokens; the
# project user's parameter grant covers the folder. The bot token names are a map variable beside the catalog's own IAM variables.
PSEUDONYM_PREFIX_VARIABLE, PSEUDONYM_FILES = "pseudonym_key_prefix", ("bronze_writer_variables.tf",)
BOT_TOKEN_VARIABLE, BOT_TOKEN_FILES = "openmetadata_bot_token_names", ("openmetadata_persistent.tf",)
FEATURES_PAIR_VARIABLES = ("aws_polaris_features_client_id_name", "aws_polaris_features_client_secret_name")
FEATURES_PAIR_FILES = ("job_writer_variables.tf",)
DEPLOYMENT = "infra/deployment.auto.tfvars.json"
VARIABLES = "infra/iam/variables.tf"
LOOPBACK = {"127.0.0.1", "localhost"}
STAND_IN_CREDENTIAL = "stand-in"
CLIENT_OPTIONS: dict[str, Any] = {
    "retries": {"total_max_attempts": 2, "mode": "standard"},
    "connect_timeout": 5,
    "read_timeout": 10,
    "ignore_configured_endpoint_urls": True,
}
FERNET_KEY_BYTES = 32
MAX_VALUE_BYTES = 4096
PARAMETER_TIER = "Standard"
PARAMETER_TYPE = "SecureString"
FETCH_DEADLINE_SECONDS = 30.0
COLLISION_WAIT_SECONDS = 10.0
COLLISION_POLL_SECONDS = 0.25


class SecretStoreError(RuntimeError):
    """A secret operation failed; the message names the secret and the action, never a value."""


class SecretMissing(SecretStoreError):
    """The secret does not exist or holds an empty value."""


def new_password() -> str:
    """A URL-safe random value for a database password or a client secret."""
    return secrets.token_urlsafe(32)


def new_fernet_key() -> str:
    """A new Fernet key: 32 random bytes, URL-safe base64."""
    return base64.urlsafe_b64encode(secrets.token_bytes(FERNET_KEY_BYTES)).decode()


def is_fernet_key(value: str) -> bool:
    """True when the value is the URL-safe base64 text of exactly 32 bytes that Fernet requires."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}=", value):
        return False
    try:
        return len(base64.urlsafe_b64decode(value)) == FERNET_KEY_BYTES
    except (binascii.Error, ValueError):
        return False


def shared_secret_name_max(variables: Path) -> int:
    """The longest name that the five shared secret variables accept: ``local.shared_secret_name_max`` of ``variables.tf``, the limit they share."""
    found = re.search(r"^\s*shared_secret_name_max\s*=\s*([0-9]+)\s*$", variables.read_text(), flags=re.MULTILINE)
    if found is None:
        raise SecretStoreError(f"{variables.name} declares no shared_secret_name_max")
    return int(found.group(1))


def terraform_variables(variables: Path, overrides: Mapping[str, str] | None = None) -> dict[str, str]:
    """The string default of every root variable in a ``variables.tf``, by variable name, in file order; a variable without a string default is left out.

    ``overrides`` replaces the default of a variable that has one: the secret names that ``.env`` sets (``render_project_config.secret_name_inputs``).
    """
    text = variables.read_text()
    found: dict[str, str] = {}
    for block in re.finditer(r'^variable "([a-z0-9_]+)" \{\n(.*?)^\}', text, flags=re.DOTALL | re.MULTILINE):
        default = re.search(r'^\s*default\s*=\s*"([^"]*)"', block.group(2), flags=re.MULTILINE)
        if default:
            found[block.group(1)] = default.group(1)
    return {name: (overrides or {}).get(name, value) for name, value in found.items()}


def terraform_defaults(root: Path) -> list[str]:
    """The default of every secret variable in ``infra/iam/variables.tf`` that is under the project prefix, in file order, without the
    shared administrator password, which the project only reads, and the ten AWS Polaris pair names, which have their own statements."""
    return [
        value
        for name, value in terraform_variables(root / VARIABLES).items()
        if value.startswith(PREFIX) and name not in (*READ_ONLY_VARIABLES, *AWS_POLARIS_VARIABLES)
    ]


def policy_names(variables: Path, overrides: Mapping[str, str] | None = None) -> dict[str, list[str]]:
    """The names the project user's policy files grant, read from the variable defaults (or the ``.env`` ``overrides``), sorted: one list for each placeholder.

    ``SHARED_SECRET_NAME`` is the five Secrets Manager secrets (read only), ``API_KEY_SECRET_NAME`` the four API keys among them (the delivery boundary
    describes these four and no more), ``READ_PARAMETER_NAME`` the 17 parameters the user may read and ``MANAGED_PARAMETER_NAME`` the 16 it may also put.
    The ten AWS Polaris pair names have their own statements and single-name placeholders.
    These variable defaults and the ``.env`` names are the only source of the names: no policy file lists one.
    """
    defaults = terraform_variables(variables, overrides)
    missing = [name for name in (*SHARED_VARIABLES, *READ_ONLY_VARIABLES) if name not in defaults]
    if missing:
        raise SecretStoreError(f"{variables.name} has no default for: {', '.join(missing)}")
    managed = [value for name, value in defaults.items() if value.startswith(PREFIX) and name not in (*READ_ONLY_VARIABLES, *AWS_POLARIS_VARIABLES)]
    names = {
        "SHARED_SECRET_NAME": sorted(defaults[name] for name in SHARED_VARIABLES),
        "API_KEY_SECRET_NAME": sorted(defaults[name] for name in API_KEY_VARIABLES),
        "READ_PARAMETER_NAME": sorted([*(defaults[name] for name in READ_ONLY_VARIABLES), *managed]),
        "MANAGED_PARAMETER_NAME": sorted(managed),
    }
    empty = [placeholder for placeholder, values in names.items() if not values]
    if empty:
        raise SecretStoreError(f"{variables.name} holds no names for: {', '.join(empty)}")
    return names


def variable_names(variables: Path, overrides: Mapping[str, str] | None = None) -> dict[str, str]:
    """The single names that a policy template may take from one variable, by placeholder (the variable name in upper case).

    These are the two lakehouse role names, the Docker read token's secret name (``DHI_TOKEN_SECRET_NAME``, which the delivery boundary names on its own) and
    every parameter name under the project prefix, for example ``POSTGRES_PASSWORD_NAME``. The IAM stack passes the same variables to its own policy templates,
    so the Python checks and Terraform read one default per name.
    """
    defaults = terraform_variables(variables, overrides)
    missing = [name for name in (*ROLE_VARIABLES, *AWS_POLARIS_VARIABLES, DOCKER_READ_NAME_VARIABLE) if name not in defaults]
    if missing:
        raise SecretStoreError(f"{variables.name} has no default for: {', '.join(missing)}")
    wanted = [
        name for name, value in defaults.items() if name in (*ROLE_VARIABLES, *AWS_POLARIS_VARIABLES, DOCKER_READ_NAME_VARIABLE) or value.startswith(PREFIX)
    ]
    return {name.upper(): defaults[name] for name in wanted}


def beside_names(variables: Path, files: tuple[str, ...], wanted: tuple[str, ...]) -> dict[str, str]:
    """The defaults of the wanted variables by placeholder, read from IAM variable files beside ``variables.tf``."""
    found: dict[str, str] = {}
    for file in files:
        try:
            found.update(terraform_variables(variables.parent / file))
        except OSError:
            raise SecretStoreError(f"{file} is missing beside {variables.name}") from None
    missing = [name for name in wanted if name not in found]
    if missing:
        raise SecretStoreError(f"{variables.parent.name}/ has no default for: {', '.join(missing)}")
    return {name.upper(): found[name] for name in wanted}


def openmetadata_names(variables: Path) -> dict[str, str]:
    """The two catalog password names and the registry reader password name by placeholder, read from the catalog's IAM variable files beside ``variables.tf``.

    Only the policy renderer needs them (``render_policy.terraform_names``), so ``variable_names`` stays readable from a lone ``variables.tf``.
    """
    return beside_names(variables, OPENMETADATA_FILES, OPENMETADATA_VARIABLES)


def terraform_map_default(path: Path, variable: str) -> dict[str, str]:
    """The string values of the map default of one root variable, by key: ``default = { key = "value" }``."""
    block = re.search(rf'^variable "{re.escape(variable)}" \{{\n(.*?)^\}}', path.read_text(), flags=re.DOTALL | re.MULTILINE)
    mapping = re.search(r"^\s*default\s*=\s*\{(.*?)^\s*\}", block.group(1), flags=re.DOTALL | re.MULTILINE) if block else None
    return dict(re.findall(r'^\s*([a-z0-9_]+)\s*=\s*"([^"]*)"', mapping.group(1), flags=re.MULTILINE)) if mapping else {}


def protected_names(variables: Path) -> dict[str, str]:
    """The folder of the project user's parameter grant and the names it must never reach, by placeholder, read from the IAM variable files.

    ``PARAMETER_FOLDER_NAME`` is the project folder (``PREFIX`` without its trailing slash): every managed name is under it. ``PSEUDONYM_KEY_PREFIX`` and
    the two bot token names lie under it and stay denied. Only the policy renderer needs them (``render_policy.terraform_names``).
    """
    prefix = beside_names(variables, PSEUDONYM_FILES, (PSEUDONYM_PREFIX_VARIABLE,))
    tokens: dict[str, str] = {}
    for file in BOT_TOKEN_FILES:
        try:
            tokens.update(terraform_map_default(variables.parent / file, BOT_TOKEN_VARIABLE))
        except OSError:
            raise SecretStoreError(f"{file} is missing beside {variables.name}") from None
    missing = [kind for kind in ("lineage", "ingestion") if kind not in tokens]
    if missing:
        raise SecretStoreError(f"{BOT_TOKEN_VARIABLE} has no default for: {', '.join(missing)}")
    return {
        "PARAMETER_FOLDER_NAME": PREFIX.removesuffix("/"),
        **prefix,
        "OPENMETADATA_BOT_LINEAGE_TOKEN_NAME": tokens["lineage"],
        "OPENMETADATA_BOT_INGESTION_TOKEN_NAME": tokens["ingestion"],
    }


def launch_hold_names(variables: Path) -> dict[str, str]:
    """The launch hold and apply lock parameter names by placeholder, read from the Airflow launch variables beside ``variables.tf``.

    Only the policy renderer needs them (``render_policy.terraform_names``), for the project user's grant on those two parameters.
    """
    return beside_names(variables, LAUNCH_HOLD_FILES, LAUNCH_HOLD_VARIABLES)


def features_pair_names(variables: Path) -> dict[str, str]:
    """The two features pair names by placeholder, read from the job writer variables beside ``variables.tf``.

    Only the policy renderer needs them (``render_policy.terraform_names``), for the project user's AWS Polaris pair grant.
    """
    return beside_names(variables, FEATURES_PAIR_FILES, FEATURES_PAIR_VARIABLES)


def project_settings(root: Path) -> dict[str, str]:
    """The project AWS profile and region from the rendered Terraform variables."""
    path = root / DEPLOYMENT
    try:
        values = json.loads(path.read_text())
        return {key: str(values[key]) for key in ("aws_profile", "aws_region")}
    except (OSError, KeyError, ValueError):
        raise SecretStoreError(f"{DEPLOYMENT} is missing or incomplete; render the configuration first") from None


class SecretStore:
    """The managed secrets through one Parameter Store client; the shared secrets, read only, through a Secrets Manager client made on first use."""

    def __init__(self, parameters: Any, shared: Callable[[], Any] | None = None, writable: tuple[str, ...] = ()) -> None:
        self.parameters = parameters
        guard_client(parameters)
        self.shared = shared
        self.shared_client: Any = None
        self.writable = writable

    def secrets_manager(self) -> Any:
        """The Secrets Manager client, made on first use; a store opened without one refuses."""
        if self.shared_client is None:
            if self.shared is None:
                raise SecretStoreError("this store has no Secrets Manager client")
            self.shared_client = self.shared()
        return self.shared_client

    def check(self, name: str, write: bool = False) -> None:
        """Refuse a name outside the allowed set before a request.

        A write takes the managed names and the extra names that this store was opened for; a read also takes the read-only and shared names.
        """
        allowed = (*MANAGED, *self.writable) if write else (*MANAGED, *self.writable, *READ_ONLY, *SHARED)
        if name not in allowed:
            raise SecretStoreError(f"{name} is not a managed secret name")

    @staticmethod
    def code(error: ClientError | BotoCoreError) -> str:
        """The error code of a failed call, or the exception class when the call never reached the service."""
        return str(error.response.get("Error", {}).get("Code") or type(error).__name__) if isinstance(error, ClientError) else type(error).__name__

    def failure(self, action: str, name: str, error: ClientError | BotoCoreError) -> SecretStoreError:
        """The error for a failed call: the secret, the action and the error code, never a response body."""
        return SecretStoreError(f"{action} on secret {name} failed: {self.code(error)}")

    def read(self, name: str) -> str | None:
        """The stored value, or ``None`` when the secret does not exist; a parameter is read with decryption, a shared key from Secrets Manager."""
        self.check(name)
        try:
            if name in SHARED:
                client = self.secrets_manager()
                with quiet_sdk_logs():
                    value = client.get_secret_value(SecretId=name).get("SecretString")
            else:
                with quiet_sdk_logs():
                    value = self.parameters.get_parameter(Name=name, WithDecryption=True).get("Parameter", {}).get("Value")
                if not isinstance(value, str):
                    raise SecretStoreError(f"secret {name} is present but its record holds no text value")
        except (ClientError, BotoCoreError) as error:
            if self.code(error) not in ("ParameterNotFound", "ResourceNotFoundException"):
                raise self.failure("reading", name, error) from None
            return None
        return value if isinstance(value, str) else ""

    def find(self, name: str) -> str | None:
        """The stored value, or ``None`` when the secret is missing or empty."""
        return self.read(name) or None

    def get(self, name: str) -> str:
        """The stored value; a missing or empty secret raises ``SecretMissing`` naming it."""
        value = self.find(name)
        if value is None:
            raise SecretMissing(f"secret {name} is missing or empty")
        return value

    def present(self, name: str) -> bool:
        """Whether the parameter exists as a SecureString. The read asks for no decryption, so the reply holds the encrypted value and never the plain one.

        A parameter of the name with another type (String, StringList) raises ``SecretStoreError`` naming the type: it is not counted as present, and the
        tools never overwrite it."""
        self.check(name)
        try:
            with quiet_sdk_logs():
                found = self.parameters.get_parameter(Name=name, WithDecryption=False)
        except (ClientError, BotoCoreError) as error:
            if self.code(error) == "ParameterNotFound":
                return False
            raise self.failure("checking", name, error) from None
        kind = found.get("Parameter", {}).get("Type")
        if kind != PARAMETER_TYPE:
            raise SecretStoreError(f"secret {name} exists as {kind}, not {PARAMETER_TYPE}; the owner deletes it and runs the step again")
        return True

    def send(self, name: str, value: str, overwrite: bool, tags: list[dict[str, str]] | None = None) -> bool:
        """One ``put_parameter`` call: a SecureString on the standard tier under the AWS managed key; false when ``overwrite`` is off and the name exists.

        ``tags`` go with a create only: the service refuses tags together with an overwrite, so that pair is refused here before any request. After the
        write ``present`` reads the parameter back and requires a SecureString; the callers of a create that finds the name taken read the winner back the
        same way. A written value is also read back and compared.
        """
        self.check(name, write=True)
        if tags and overwrite:
            raise SecretStoreError(f"secret {name} cannot be tagged by an overwrite")
        if not value:
            raise SecretStoreError(f"secret {name} cannot hold an empty value")
        if len(value.encode()) > MAX_VALUE_BYTES:
            raise SecretStoreError(f"secret {name} value is larger than {MAX_VALUE_BYTES} bytes")
        try:
            with quiet_sdk_logs():
                self.parameters.put_parameter(
                    Name=name, Value=value, Type=PARAMETER_TYPE, Tier=PARAMETER_TIER, Overwrite=overwrite, **({"Tags": tags} if tags else {})
                )
        except (ClientError, BotoCoreError) as error:
            if not overwrite and self.code(error) == "ParameterAlreadyExists":
                return False
            raise self.failure("putting a value to" if overwrite else "creating", name, error) from None
        if not self.present(name):
            raise SecretStoreError(f"secret {name} is not in the store after the write")
        stored = self.read(name)
        if stored != value:
            raise SecretStoreError(f"readback of secret {name} after the write did not match what was written")
        return True

    def put(self, name: str, value: str) -> None:
        """Store a new value, creating the parameter when it does not exist, and read it back; callers that update one secret from many processes serialize."""
        self.send(name, value, overwrite=True)

    def ensure(self, name: str, make: Callable[[], str], wait: float = COLLISION_WAIT_SECONDS, tags: list[dict[str, str]] | None = None) -> tuple[str, bool]:
        """The stored value, generated and created first when the secret is confirmed absent; the flag is true when this call created it.

        Only an explicit "does not exist" answer is absence: a record that exists with an empty value, or without a value, stops the call before any value is
        generated or written. The create never overwrites: after a collision this call never writes and reads the winner's value, which must be a
        SecureString. One budget of ``wait`` seconds starts before the first read and covers the create, its readback and every collision read: no call starts
        after it, none is waited for past it, no request is sent after it (the client's gate refuses a retry of an abandoned call) and an answer that arrives
        later is not accepted. ``tags`` go with the create only.
        """
        self.check(name, write=True)
        end = time.monotonic() + wait

        def bounded[T](call: Callable[[], T], action: str) -> T:
            remaining = end - time.monotonic()
            if remaining <= 0:
                raise SecretStoreError(f"{action} secret {name} did not start within {wait:g} s")
            result = within(remaining, call, f"{action} secret {name}", end)
            if time.monotonic() > end:
                raise SecretStoreError(f"{action} secret {name} finished after its {wait:g} s budget")
            return result

        value = bounded(lambda: self.read(name), "reading")
        if value is not None:
            if not value:
                raise SecretStoreError(f"secret {name} is present but empty")
            return value, False
        made = make()
        if bounded(lambda: self.send(name, made, overwrite=False, tags=tags), "creating"):
            return made, True
        while True:
            winner = bounded(lambda: self.read(name), "reading")
            if winner is not None and not winner:
                raise SecretStoreError(f"secret {name} is present but empty")
            if winner and bounded(lambda: self.present(name), "checking"):
                return winner, False
            if time.monotonic() >= end:
                raise SecretStoreError(f"secret {name} was created by another caller but cannot be read after {wait:g} s")
            time.sleep(min(COLLISION_POLL_SECONDS, max(0.0, end - time.monotonic())))


def within[T](seconds: float, call: Callable[[], T], what: str, end: float | None = None) -> T:
    """Run ``call`` in a thread and wait for it at most ``seconds``; a call still running then is abandoned and ``what`` is reported as not finished.

    The thread is marked with the deadline ``end`` (default: ``seconds`` from now), so a guarded client sends no request for it after that time, a retry
    included. An abandoned call ends by its own request limits. The call's own errors reach the caller unchanged.
    """
    outcome: list[T] = []
    failure: list[BaseException] = []
    deadline = time.monotonic() + seconds if end is None else end

    def work() -> None:
        try:
            with request_deadline(deadline):
                outcome.append(call())
        except BaseException as error:
            failure.append(error)

    thread = threading.Thread(target=work, name="secret-call", daemon=True)
    thread.start()
    thread.join(seconds)
    if failure:
        raise failure[0]
    if not outcome:
        raise SecretStoreError(f"{what} did not finish within {seconds:g} s")
    return outcome[0]


def fetch_all(root: Path, endpoint: str | None, names: Sequence[str], seconds: float = FETCH_DEADLINE_SECONDS) -> dict[str, str | SecretStoreError]:
    """Read each named secret under one absolute deadline that covers the client setup, every read and every retry.

    Each name maps to its value or to the error that stopped it (``SecretMissing`` for a missing or empty secret). The reads run in one thread
    that this call abandons at the deadline; that thread ends by its own request limits and its late results are dropped.
    """
    end = time.monotonic() + seconds
    results: dict[str, str | SecretStoreError] = {}
    lock = threading.Lock()
    abandoned = threading.Event()

    def record(name: str, outcome: str | SecretStoreError) -> None:
        with lock:
            if not abandoned.is_set():
                results[name] = outcome

    def work() -> None:
        try:
            store = open_store(root, endpoint)
        except SecretStoreError as error:
            for name in names:
                record(name, error)
            return
        for name in names:
            if abandoned.is_set() or time.monotonic() >= end:
                return
            try:
                record(name, store.get(name))
            except SecretStoreError as error:
                record(name, error)
            except Exception as error:
                record(name, SecretStoreError(f"reading secret {name} failed: {type(error).__name__}"))

    thread = threading.Thread(target=work, name="secret-fetch", daemon=True)
    thread.start()
    thread.join(max(0.0, end - time.monotonic()))
    with lock:
        abandoned.set()
        found = dict(results)
    return {name: found.get(name) or SecretStoreError(f"reading secret {name} did not finish within {seconds:g} s") for name in names}


def client_config() -> Config:
    """Short timeouts, two requests in all and no endpoint from the environment or the AWS files; only a test registry's stand-in changes the endpoint."""
    return Config(**CLIENT_OPTIONS)


def open_store(root: Path, endpoint: str | None = None, writable: tuple[str, ...] = ()) -> SecretStore:
    """The store for the project profile and region; ``endpoint`` is a loopback stand-in that only a test registry names.

    ``writable`` adds names that only one setup script writes, such as the catalog passwords; a store opened without it refuses to write them.
    """
    import boto3

    settings = {"aws_profile": "", "aws_region": "us-west-2"} if endpoint else project_settings(root)
    config = client_config()
    if endpoint is not None and urllib.parse.urlparse(endpoint).hostname not in LOOPBACK:
        raise SecretStoreError("a stand-in endpoint must be on the loopback address")
    try:
        if endpoint is None:
            session = boto3.Session(profile_name=settings["aws_profile"], region_name=settings["aws_region"])
            return SecretStore(session.client("ssm", config=config), lambda: session.client("secretsmanager", config=config), writable)
        session = boto3.Session(aws_access_key_id=STAND_IN_CREDENTIAL, aws_secret_access_key=STAND_IN_CREDENTIAL, region_name=settings["aws_region"])
        return SecretStore(
            session.client("ssm", config=config, endpoint_url=endpoint),
            lambda: session.client("secretsmanager", config=config, endpoint_url=endpoint),
            writable,
        )
    except (BotoCoreError, ValueError) as error:
        raise SecretStoreError(f"setting up the Parameter Store client failed: {type(error).__name__}") from None
