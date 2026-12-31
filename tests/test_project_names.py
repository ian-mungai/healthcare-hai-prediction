"""Every command and job names its AWS resources after the project of the settings, and a missing name is refused.

Each case enters through the function that a command or a job calls and reads the name that the AWS request would carry. The project is a made-up one, so a name
that keeps the committed project fails. ``run_project_name_e2e`` checks the rendered inputs, plans and policies the same way.
"""

from __future__ import annotations

import http.server
import json
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import boto3
import pytest

from infra.iam.scripts import manage_policies
from orchestration import pipeline_session
from orchestration.ecs_adapter import FamilyNames
from scripts import project_names, pseudonym_core
from scripts.features import feast_aws
from scripts.infrastructure import alert_email, data_key_policy, iam_preflight, mlflow_reader_setup, run_project_name_e2e, secret_metadata_apply, secret_store
from scripts.lakehouse import aws_catalog_setup, person_fields
from scripts.process import run_command
from tests.support import check

PROJECT = "example_project"
COMMITTED = "healthcare_hai_prediction"
ACCOUNT = "1" * 12
KEY_ARN = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0123abcd-0123-4567-89ab-0123456789ab"
VALUE = "synthetic-value"


class Parameters:
    """Parameter Store in memory. It records the names that were asked for and the tags of each create."""

    def __init__(self, values: dict[str, str] | None = None) -> None:
        self.values = dict(values or {})
        self.asked: list[str] = []
        self.tags: dict[str, Any] = {}

    def get_parameter(self, Name: str, WithDecryption: bool = False) -> dict[str, Any]:
        self.asked.append(Name)
        if Name not in self.values:
            raise missing_parameter()
        return {"Parameter": {"Name": Name, "Value": self.values[Name], "Type": "SecureString", "Version": 1, "DataType": "text"}}

    def get_parameters(self, Names: list[str], WithDecryption: bool = False) -> dict[str, Any]:
        self.asked += Names
        found = [{"Name": name, "Value": self.values[name], "Type": "SecureString"} for name in Names if name in self.values]
        return {"Parameters": found, "InvalidParameters": [name for name in Names if name not in self.values]}

    def put_parameter(self, Name: str, Value: str, Tags: Any = None, **_options: Any) -> dict[str, Any]:
        self.asked.append(Name)
        self.values[Name] = Value
        if Tags:
            self.tags[Name] = Tags
        return {"Version": 1}

    def delete_parameter(self, Name: str) -> dict[str, Any]:
        self.asked.append(Name)
        del self.values[Name]
        return {}


def missing_parameter() -> Exception:
    from botocore.exceptions import ClientError

    return ClientError({"Error": {"Code": "ParameterNotFound", "Message": "synthetic"}}, "GetParameter")


@pytest.fixture
def parameters(monkeypatch: pytest.MonkeyPatch) -> Parameters:
    """The Parameter Store that every client of this process reaches."""
    store = Parameters()

    class Session:
        def __init__(self, **_options: Any) -> None:
            return

        def client(self, _service: str, **_options: Any) -> Parameters:
            return store

    monkeypatch.setattr(boto3, "Session", Session)
    monkeypatch.setattr(boto3, "client", lambda _service, **_options: store)
    monkeypatch.setattr(secret_store, "guard_client", lambda _client: None)
    monkeypatch.setattr(person_fields, "guard_client", lambda _client: None)
    monkeypatch.setenv("DATA_KEY_ARN", KEY_ARN)
    monkeypatch.delenv("ECS_CONTAINER_METADATA_URI_V4", raising=False)
    return store


def rendered(root: Path, **changes: Any) -> Path:
    """A checkout whose rendered Terraform variables name the made-up project; a change to ``None`` leaves the setting out."""
    settings = {
        "aws_profile": f"{PROJECT}_dev",
        "aws_region": "us-west-2",
        "expected_account_id": ACCOUNT,
        "project_name": PROJECT,
        **changes,
    }
    path = root / "infra" / "deployment.auto.tfvars.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({name: value for name, value in settings.items() if value is not None}), encoding="utf-8")
    return root


@contextmanager
def task_metadata(family: str) -> Iterator[str]:
    """The metadata address of a running ECS task of ``family``."""

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            payload = json.dumps({"Family": family, "Limits": {"CPU": 1, "Memory": 1024}}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/v4/task"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(5)


def only_the_project(names: list[str]) -> None:
    check(bool(names) and all(name.startswith(f"/{PROJECT}/") for name in names), f"a request left the folder of the project: {names}")


def test_the_secret_store_reads_and_creates_under_the_project_of_the_settings(tmp_path: Path, parameters: Parameters) -> None:
    store = secret_store.open_store(rendered(tmp_path))
    created, was_made = store.ensure(secret_store.REDIS_PASSWORD, lambda: VALUE, tags=store.tags)
    check(created == VALUE and was_made, "the secret is created")
    check(store.get(secret_store.REDIS_PASSWORD) == VALUE and store.present(secret_store.REDIS_PASSWORD), "the secret is read back")
    only_the_project(parameters.asked)
    check(f"/{PROJECT}/services_apply_lock" in parameters.asked, "the write holds the lock of the project")
    check(parameters.tags[f"/{PROJECT}/redis_password"] == [{"Key": "Project", "Value": PROJECT}], "the tag names the project")


def test_an_error_of_the_secret_store_names_the_parameter_of_the_project(tmp_path: Path, parameters: Parameters) -> None:
    store = secret_store.open_store(rendered(tmp_path))
    with pytest.raises(secret_store.SecretMissing) as raised:
        store.get(secret_store.REDIS_PASSWORD)
    check(f"/{PROJECT}/redis_password" in str(raised.value) and COMMITTED not in str(raised.value), str(raised.value))


def test_a_name_that_is_not_managed_stays_refused_for_another_project(tmp_path: Path, parameters: Parameters) -> None:
    store = secret_store.open_store(rendered(tmp_path))
    for name in (f"/{PROJECT}/other", f"/{COMMITTED}/other", "/other_project/redis_password"):
        with pytest.raises(secret_store.SecretStoreError, match="not a managed secret name"):
            store.find(name)
    check(parameters.asked == [], "no request was sent")


def test_the_extra_writable_names_of_a_setup_follow_the_project(tmp_path: Path, parameters: Parameters) -> None:
    name = secret_store.PREFIX + "openmetadata_admin_password"
    store = secret_store.open_store(rendered(tmp_path), writable=(name,))
    store.put(name, VALUE)
    check(parameters.values == {f"/{PROJECT}/openmetadata_admin_password": VALUE}, f"stored under {sorted(parameters.values)}")


@pytest.mark.parametrize("project", [None, "", "Not A Name"])
def test_the_secret_store_refuses_settings_without_a_project_name(tmp_path: Path, parameters: Parameters, project: str | None) -> None:
    with pytest.raises(secret_store.SecretStoreError, match="render the configuration first"):
        secret_store.open_store(rendered(tmp_path, project_name=project))
    check(parameters.asked == [], "no request was sent")


@pytest.mark.parametrize(("role", "kind"), [(pipeline_session.READER, "reader"), (pipeline_session.WRITER, "writer")])
def test_a_job_session_asks_for_the_lakehouse_role_of_the_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str, kind: str) -> None:
    asked: list[str] = []

    class Client:
        def call(self, _service: str, _action: str, arguments: list[str]) -> dict[str, Any]:
            asked.append(arguments[arguments.index("--role-arn") + 1])
            return {
                "Credentials": {
                    "AccessKeyId": "ASIASYNTHETIC",
                    "SecretAccessKey": "synthetic",
                    "SessionToken": "synthetic",
                    "Expiration": "2100-01-01T00:00:00Z",
                }
            }

    monkeypatch.setattr(pipeline_session, "client_for", lambda *_arguments: Client())
    settings = pipeline_session.deployment_settings(rendered(tmp_path))
    pipeline_session.fetch(role, settings=settings, endpoint=None, test_registry=False, deadline_utc=1000, session_name="hai-x", now=lambda: 0.0)
    check(asked == [f"arn:aws:iam::{ACCOUNT}:role/{PROJECT}_lakehouse_{kind}"], f"the session asked for {asked}")


def test_a_job_session_refuses_settings_without_a_project_name(tmp_path: Path) -> None:
    with pytest.raises(pipeline_session.SessionError, match="render the configuration first"):
        pipeline_session.deployment_settings(rendered(tmp_path, project_name=None))


@pytest.mark.parametrize("family", [f"{PROJECT}_job_bronze_host_dev", f"{PROJECT}_job_bronze_stage_host_prod", f"{PROJECT}_job_x_job_bronze_host_dev"])
def test_a_bronze_task_reads_the_pseudonym_key_of_its_own_project(parameters: Parameters, monkeypatch: pytest.MonkeyPatch, family: str) -> None:
    monkeypatch.setattr(person_fields, "ENSURED", set())
    project = family.rsplit("_job_", 1)[0]
    with task_metadata(family) as address:
        monkeypatch.setenv("ECS_CONTAINER_METADATA_URI_V4", address)
        key = person_fields.parameter_store_reader("v1")("v1")
    name = f"/{project}/pseudonym_key_v1"
    check(key == parameters.values[name] and set(parameters.asked) == {name}, f"the task asked for {parameters.asked}")
    check(parameters.tags[name] == [{"Key": "Project", "Value": project}], "the created key carries the tag of the project")


@pytest.mark.parametrize(
    "family",
    [
        "",
        "bronze",
        "_job_bronze_host_dev",
        "Bad Name_job_bronze_host_dev",
        f"{PROJECT}_job_",
        f"{PROJECT}_job_bronze",
        f"{PROJECT}_job_bronze_dev",
        f"{PROJECT}_job_bronze_host_",
        f"{PROJECT}_job_bronze_host_test",
        f"{PROJECT}_job_other_host_dev",
        f"{PROJECT}_job_bronze_other_host_dev",
        f"{PROJECT}_job_bronze_job_bad",
        f"{PROJECT}_job_bronze_host_dev:7",
        f"{PROJECT}_job_bronze_host_dev\n",
    ],
)
def test_a_task_whose_family_names_no_project_reads_nothing(parameters: Parameters, monkeypatch: pytest.MonkeyPatch, family: str) -> None:
    monkeypatch.setattr(person_fields, "ENSURED", set())
    with task_metadata(family) as address:
        monkeypatch.setenv("ECS_CONTAINER_METADATA_URI_V4", address)
        with pytest.raises(ValueError, match="names no project"):
            person_fields.parameter_store_reader("v1")
    check(parameters.asked == [], "no request was sent")


def registered_jobs() -> list[str]:
    return list(json.loads((Path(__file__).parents[1] / "config/orchestration/host_jobs.json").read_text(encoding="utf-8"))["jobs"])


@pytest.mark.parametrize("environment", ["dev", "prod"])
def test_every_registered_job_family_names_its_project(environment: str) -> None:
    jobs = registered_jobs()
    for project in (PROJECT, COMMITTED, f"{PROJECT}_job_bronze_host_dev"):
        found = {job: project_names.family_project(FamilyNames.deployment(project, environment).of(job)) for job in jobs}
        check(found == dict.fromkeys(jobs, project), f"the families of {project} name {found}")


def test_the_families_that_a_task_accepts_are_exactly_the_registered_jobs() -> None:
    check(set(registered_jobs()) == project_names.JOB_FAMILIES, "a job was registered or removed without its family")


def test_the_feature_jobs_read_the_redis_password_of_their_project(parameters: Parameters, monkeypatch: pytest.MonkeyPatch) -> None:
    parameters.values = {f"/{PROJECT}/redis_password": VALUE + "-of-32-characters-or-more-0000"}
    with task_metadata(f"{PROJECT}_job_features_host_dev") as address:
        monkeypatch.setenv("ECS_CONTAINER_METADATA_URI_V4", address)
        feast_aws.fetch_password(lambda: feast_aws.open_ssm("us-west-2"), 5.0)
    check(parameters.asked == [f"/{PROJECT}/redis_password"], f"the job asked for {parameters.asked}")


def test_the_pseudonym_reader_of_the_core_names_the_project_it_is_given(parameters: Parameters) -> None:
    reader = pseudonym_core.parameter_store_reader(parameters, PROJECT)
    check(reader("v7") is None and parameters.asked == [f"/{PROJECT}/pseudonym_key_v7"], f"the reader asked for {parameters.asked}")


def test_the_registry_reader_setup_uses_the_parameters_of_the_project(tmp_path: Path, parameters: Parameters) -> None:
    code = mlflow_reader_setup.main([], {"MLFLOW_TRACKING_URI": "http://127.0.0.1:5100"}, ssm=parameters, root=rendered(tmp_path))
    check(code == 1 and parameters.asked == [f"/{PROJECT}/mlflow_admin_password"], f"the setup asked for {parameters.asked}")


@pytest.mark.parametrize(
    ("setting", "name"),
    [("ADMIN_PARAMETER", f"/{COMMITTED}/mlflow_admin_password"), ("READER_PARAMETER", "/other_project/mlflow_metadata_reader_password")],
)
def test_the_registry_reader_setup_takes_no_parameter_name_from_its_environment(tmp_path: Path, parameters: Parameters, setting: str, name: str) -> None:
    parameters.values = {f"/{COMMITTED}/mlflow_admin_password": VALUE, f"/{PROJECT}/mlflow_admin_password": VALUE}
    environment = {"MLFLOW_TRACKING_URI": "http://127.0.0.1:5100", setting: name}

    def no_reader_yet(_method: str, url: str, _headers: Any, _body: bytes | None) -> tuple[int, Any]:
        return (404, {"error_code": "RESOURCE_DOES_NOT_EXIST"}) if "users/get?" in url else (200, {"roles": []})

    mlflow_reader_setup.main([], environment, http=no_reader_yet, ssm=parameters, root=rendered(tmp_path))
    only_the_project(parameters.asked)
    check(f"/{PROJECT}/mlflow_metadata_reader_password" in parameters.asked, f"the setup did not reach the reader's parameter: {parameters.asked}")


def test_the_registry_reader_setup_refuses_settings_without_a_project_name(tmp_path: Path, parameters: Parameters, capsys: pytest.CaptureFixture[str]) -> None:
    code = mlflow_reader_setup.main([], {"MLFLOW_TRACKING_URI": "http://127.0.0.1:5100"}, ssm=parameters, root=tmp_path)
    check(code == 1 and "render the configuration first" in capsys.readouterr().err and parameters.asked == [], "the setup stops before any request")


def catalog_setup(prefix: str) -> aws_catalog_setup.HostServices:
    """The catalog setup task with the settings that its stack passes and the family prefix ``prefix``."""
    return aws_catalog_setup.HostServices(
        {
            "DATA_BUCKET_NAME": "example-data-bucket",
            "AWS_REGION": "us-west-2",
            "CATALOG_SETUP_ROLE_ARN": f"arn:aws:iam::{ACCOUNT}:role/{PROJECT}_host_catalog_setup_task_dev",
            "CATALOG_SETUP_LOCK_PARAMETER": f"/{PROJECT}/services_apply_lock",
            "CATALOG_SETUP_CLUSTER": f"{PROJECT}_cluster_dev",
            "CATALOG_SETUP_FAMILY_PREFIX": prefix,
            "CATALOG_SETUP_FAMILY_SUFFIX": "_host_dev",
        }
    )


@pytest.mark.parametrize("prefix", ["_job_", PROJECT, f"{PROJECT}_job", f"{PROJECT}_job_bronze_host_dev", f"{PROJECT}_job_bronze_", "Bad Name_job_"])
def test_a_catalog_setup_whose_family_prefix_names_no_project_opens_no_store(parameters: Parameters, prefix: str) -> None:
    with pytest.raises(ValueError, match="names no project"):
        catalog_setup(prefix).vault()
    check(parameters.asked == [], "no request was sent")


def test_the_catalog_setup_reads_a_project_whose_name_holds_the_word_job(parameters: Parameters) -> None:
    vault = catalog_setup(f"{PROJECT}_job_x_job_").vault()
    vault.describe(next(iter(aws_catalog_setup.configured_pairs().values()))[0])
    check(bool(parameters.asked) and all(name.startswith(f"/{PROJECT}_job_x/") for name in parameters.asked), f"asked for {parameters.asked}")


def test_the_catalog_setup_reads_and_writes_the_pairs_of_its_project(parameters: Parameters) -> None:
    vault = catalog_setup(f"{PROJECT}_job_").vault()
    for pair in aws_catalog_setup.configured_pairs().values():
        for name in pair:
            described = vault.describe(name)
            check(described == {"name": f"/{PROJECT}/{name.rsplit('/', 1)[1]}", "present": False}, f"described {described}")
    only_the_project(parameters.asked)


def test_the_key_policy_names_the_lakehouse_roles_of_the_project() -> None:
    tables = data_key_policy.load(Path(__file__).parents[1])
    for project in (PROJECT, COMMITTED):
        uses = data_key_policy.role_uses(tables, project, "dev")
        lakehouse = {name: use for name, use in uses.items() if "lakehouse" in name}
        check(lakehouse == {f"{project}_lakehouse_reader": "read", f"{project}_lakehouse_writer": "write"}, f"the key policy names {lakehouse}")


def test_the_permission_check_names_the_parameters_and_lakehouse_roles_of_the_project() -> None:
    table = {"roles": {"reader": {"name": "${LAKEHOUSE_READER_ROLE_NAME}"}, "writer": {"name": "${LAKEHOUSE_WRITER_ROLE_NAME}"}}, "checks": []}
    values = {
        "AWS_ACCOUNT_ID": ACCOUNT,
        "AWS_REGION": "us-west-2",
        "PROJECT_NAME": PROJECT,
        "ENVIRONMENT": "dev",
        "DATA_BUCKET_NAME": "example-data-bucket",
    }
    rows = iam_preflight.key_rows(table, None, Path(__file__).parents[1], values)
    named = {row["role"]: row["principal"] for row in rows if row["role"] in table["roles"]}
    check(named == {"reader": f"{PROJECT}_lakehouse_reader", "writer": f"{PROJECT}_lakehouse_writer"}, f"the check names {named}")
    names = iam_preflight.infra_names(project=PROJECT)
    kept = [key for key, value in names.items() if COMMITTED in value]
    check(names["REDIS_PASSWORD_NAME"] == f"/{PROJECT}/redis_password" and not kept, f"the check asks for the committed {kept}")


@pytest.mark.parametrize("module", [manage_policies, secret_metadata_apply])
def test_a_typed_confirmation_names_the_project(module: Any) -> None:
    what = "policies" if module is manage_policies else "secret-metadata"
    check(module.confirm_word(PROJECT) == f"apply-example-project-{what}", "the word names the project")
    check(module.confirm_word(COMMITTED) == f"apply-healthcare-hai-prediction-{what}", "the word of the present project stays")


def test_the_alert_step_reads_the_policy_plan_of_the_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = {
        "AWS_ACCOUNT_ID": ACCOUNT,
        "AWS_PROFILE": f"{PROJECT}_dev",
        "AWS_REGION": "us-west-2",
        "ENVIRONMENT": "dev",
        "PROJECT_NAME": PROJECT,
        "S3_BUCKET": "example-data-bucket",
    }
    (tmp_path / ".env").write_text("".join(f"{name}={value}\n" for name, value in env.items()), encoding="utf-8")
    (tmp_path / "infra" / "alerts").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    config = alert_email.settings()
    steps = [
        "KEEP POLICY    {0}_s3_policy",
        "CREATE POLICY  {0}_sns_policy (denies only)",
        "NARROW POLICY  {0}_sns_policy (denies only)",
        "UPDATE POLICY  {0}_sns_policy",
        "ATTACH POLICY  {0}_sns_policy -> " + config.platform_group,
        "DETACH USER    {0}_sns_policy -> " + config.user,
    ]
    read = [step for step in steps if alert_email.reviewed_policy_step(step.format(PROJECT), config)]
    check(read == steps, f"the steps of the project that are read: {read}")
    check(not any(alert_email.reviewed_policy_step(step.format(COMMITTED), config) for step in steps), "a step of another project is refused")


DEFAULTS = f"""variable "redis_password_name" {{
  type    = string
  default = "/{COMMITTED}/redis_password"
}}

variable "token_names" {{
  type = map(string)
  default = {{
    reader = "/{COMMITTED}/token_reader"
    writer = "/{COMMITTED}/token_writer"
  }}
}}
"""


def tracked(root: Path, files: dict[str, str]) -> Path:
    """A repository whose tracked files are ``files``."""
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text, encoding="utf-8")
    for arguments in (["init", "--quiet"], ["add", "--force", "."]):
        check(run_command("git", ["-C", str(root), *arguments], timeout=30).returncode == 0, "the repository of the case could not be made")
    return root


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("scripts/owner_steps.sh", f"aws ssm get-parameter --name /{COMMITTED}/{COMMITTED}_ssm_policy.json"),
        ("scripts/owner_steps.sh", f"aws iam get-policy --policy-name {COMMITTED}_ssm_policy.json"),
        ("config/example.json", '{"$id": "https://healthcare-hai-prediction.invalid/another.schema.json"}'),
        ("infra/jobs/locals.tf", f'locals {{\n  name = "/{COMMITTED}/redis_password"\n}}\n'),
        ("infra/jobs/variables.tf", f'\nlocals {{\n  name = "/{COMMITTED}/redis_password"\n}}\n'),
        ("infra/jobs/keys.tf", f'variable "keys" {{\n  default = {{\n    {COMMITTED}_key = "/{COMMITTED}/token_reader"\n  }}\n}}\n'),
        ("infra/jobs/extra.tf", f'variable "other_name" {{\n  description = "/{COMMITTED}/redis_password"\n  default = "other"\n}}\n'),
    ],
)
def test_the_name_guard_explains_a_name_only_by_its_exact_file_and_text(tmp_path: Path, name: str, text: str) -> None:
    files = {f"infra/iam/policies/{COMMITTED}_ssm_policy.json": "{}\n", "infra/jobs/variables.tf": DEFAULTS}
    files[name] = files.get(name, "") + text
    problems = run_project_name_e2e.differences("the file", run_project_name_e2e.committed_words(tracked(tmp_path, files)), {})
    check(len(problems) == 1 and problems[0].startswith(f"the file {name} line "), f"the guard found {problems}")


RENDERED = {
    "redis_password_name": f"/{PROJECT}/redis_password",
    "token_names": {"reader": f"/{PROJECT}/token_reader", "writer": f"/{PROJECT}/token_writer"},
}


@pytest.mark.parametrize(
    ("inputs", "missed"),
    [
        ({"a.auto.tfvars.json": RENDERED}, []),
        ({"a.auto.tfvars.json": {}, "b.auto.tfvars.json": RENDERED}, []),
        ({}, ["redis_password_name", "token_names", "token_names"]),
        ({"a.auto.tfvars.json": {**RENDERED, "redis_password_name": f"/{COMMITTED}/redis_password"}}, ["redis_password_name"]),
        ({"a.auto.tfvars.json": {**RENDERED, "redis_password_name": "/other_project/redis_password"}}, ["redis_password_name"]),
        ({"a.auto.tfvars.json": {**RENDERED, "token_names": {"reader": f"/{PROJECT}/token_reader"}}}, ["token_names"]),
        ({"a.auto.tfvars.json": RENDERED, "b.auto.tfvars.json": {"redis_password_name": f"/{COMMITTED}/redis_password"}}, ["redis_password_name"]),
    ],
)
def test_the_name_guard_asks_for_a_rendered_value_of_every_committed_default(tmp_path: Path, inputs: dict[str, Any], missed: list[str]) -> None:
    source = tracked(tmp_path / "source", {"infra/jobs/variables.tf": DEFAULTS})
    checkout = tracked(tmp_path / "checkout", {f"infra/jobs/{name}": json.dumps(values) for name, values in inputs.items()} | {"infra/other.txt": ""})
    problems = run_project_name_e2e.unrendered_defaults(source, checkout, PROJECT)
    check([problem.split(" gives ", 1)[1].split(" ", 1)[0] for problem in problems] == missed, f"the guard found {problems}")


@pytest.mark.parametrize("broken", ["", "source", "default", "output"])
def test_the_name_guard_command_fails_for_a_finding_of_each_of_its_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], broken: str
) -> None:
    """The command with the slow render replaced: one text of the committed project, planted for one check at a time."""
    planted = f"/{COMMITTED}/planted"
    default = f'variable "planted" {{\n  default = "{planted}"\n}}\n'
    files = {"infra/iam/variables.tf": default if broken == "default" else "", "scripts/words.sh": planted if broken == "source" else ""}
    guard = run_project_name_e2e
    monkeypatch.setattr(guard, "REPO_ROOT", tracked(tmp_path / "source", files))
    monkeypatch.setattr(guard, "ALLOWED_SOURCE", {})
    monkeypatch.setattr(guard, "render_project", lambda *_: {"plan": {"name": planted if broken == "output" else "mine"}})
    monkeypatch.setattr(sys, "argv", ["guard", "--output-directory", str(tmp_path / "out")])
    code, printed = guard.main(), capsys.readouterr().out
    check((code, printed.count("FAIL ")) == ((1, 1) if broken else (0, 0)) and ("planted" in printed) == bool(broken), f"exit {code}: {printed}")
