"""Render the whole project for a made-up project name and account, and refuse any output that still holds the committed name.

The committed defaults hold the name ``project_names.DEFAULT_PROJECT``. A person who sets the project up in another account writes another ``PROJECT_NAME`` in
``.env``, and every name must follow it. This run copies the tracked files into a scratch checkout, writes a ``.env`` with a made-up name of the longest
allowed length, account, region, bucket and environment and runs the real commands there:

1. the renderers of the storage, IAM, platform, services, jobs and alerts inputs, with a stand-in ``terraform`` that answers only ``output``
2. the policy renderer, for the policies of the project user and for the permissions boundaries, and both again for a short name in a second ``.env``
3. a plan of each stack on a mock provider, and the parameter names of the secrets stack as its own command evaluates them

No output may hold the committed name, with underscores or hyphens. The source scan then reads every tracked file that is no document, test or recorded data.
A name in it must be the default of a Terraform variable, at the line of that default, or an entry of ``ALLOWED_SOURCE`` for its file. That list is exact: an
entry that nothing uses any more is refused too. Each such default must have a rendered value in its own folder that names the made-up project, so no stack can
fall back to the committed one. Nothing calls AWS.

Run: ``.venv/bin/python -m scripts.infrastructure.run_project_name_e2e --output-directory data/e2e/<new folder>``
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.infrastructure import github_stand_in, terraform_eval
from scripts.infrastructure.data_key_cutover import RECORD_KEY, Record, encoded
from scripts.infrastructure.data_key_policy import PARAMETERS_NAMED
from scripts.infrastructure.policy_workspace import temporary_workspace
from scripts.infrastructure.stack_settings import MAP_DEFAULT, MAP_ENTRY, SCALAR_DEFAULT, VARIABLE_BLOCK
from scripts.infrastructure.state_migration_s3_stand_in import StateBucket
from scripts.infrastructure.state_protection import deployment_digest
from scripts.process import run_command
from scripts.project_names import MAX_LENGTH, committed, for_project, longest_bucket

REPO_ROOT = Path(__file__).resolve().parents[2]
COMMITTED_NAME = re.compile(r"healthcare[_-]hai[_-]prediction", re.IGNORECASE)
COMMAND_SECONDS = 300.0
KEY_ID = "0123abcd-0123-4567-89ab-0123456789ab"
HOST_IP = "10.0.0.5"
ADMIN_PROFILE = "example_administrator"
STAND_IN_KEY = "AKIAPROJECTSTANDIN"
# The test file of each stack whose mock provider gives the values that a plan reads from AWS, by the folder of the stack.
MOCKS = {
    "infra": "tests/storage.tftest.hcl",
    "infra/iam": "tests/policies.tftest.hcl",
    "infra/platform": "tests/platform.tftest.hcl",
    "infra/services": "tests/defaults.tftest.hcl",
    "infra/jobs": "tests/defaults.tftest.hcl",
    "infra/alerts": "tests/alerts.tftest.hcl",
}
STAND_IN = """#!{python}
import json, pathlib, sys
outputs = json.loads(pathlib.Path({outputs!r}).read_text())
arguments = sys.argv[1:]
stack = pathlib.Path(arguments[0].removeprefix("-chdir=")).name
if arguments[1:3] != ["output", "-json"] or stack not in outputs:
    sys.exit("the stand-in answers output -json only")
name = arguments[3] if len(arguments) > 3 else None
print(json.dumps(outputs[stack][name] if name else {{key: {{"value": value}} for key, value in outputs[stack].items()}}))
"""


@dataclass(frozen=True)
class Deployment:
    """The settings of one made-up ``.env``."""

    project: str
    environment: str
    account: str
    region: str
    bucket: str
    key_id: str = KEY_ID
    extra: tuple[tuple[str, str], ...] = ()

    @property
    def data_key(self) -> str:
        return f"arn:aws:kms:{self.region}:{self.account}:key/{self.key_id}"

    def settings(self) -> dict[str, str]:
        return {
            "AWS_ACCOUNT_ID": self.account,
            "AWS_PROFILE": f"{self.project}_{self.environment}",
            "AWS_REGION": self.region,
            "ENVIRONMENT": self.environment,
            "PROJECT_NAME": self.project,
            "S3_BUCKET": self.bucket,
            "GITHUB_REPOSITORY": github_stand_in.REPOSITORY,
            "ALERT_EMAIL": "alerts@example.com",
            **dict(self.extra),
        }

    def outputs(self, repositories: Sequence[str], log_groups: Sequence[str]) -> dict[str, dict[str, Any]]:
        """The stack outputs that the renderers read, by stack folder, as the stacks name them."""
        role = f"arn:aws:iam::{self.account}:role/{self.project}_%s_{self.environment}"
        registry = f"{self.account}.dkr.ecr.{self.region}.amazonaws.com/{self.project}"
        return {
            "infra": {"data_key_arn": self.data_key},
            "platform": {
                "alerts_topic_arn": f"arn:aws:sns:{self.region}:{self.account}:{self.project}_alerts_{self.environment}",
                "cluster_name": f"{self.project}_cluster_{self.environment}",
                "control_plane_task_role_arn": role % "control_plane_task",
                "data_mount_path": "/data",
                "ec2_capacity_provider_name": f"{self.project}_host_{self.environment}",
                "ecr_repository_urls": {name: f"{registry}_{name}_{self.environment}" for name in repositories},
                "execution_role_arn": role % "task_execution",
                "host_private_ip": HOST_IP,
                "log_group_names": {name: f"{self.project}_{name}_{self.environment}" for name in log_groups},
                "polaris_task_role_arn": role % "polaris_task",
                "project_tag": self.project,
            },
            "services": {
                "host_capacity_binding": "job_memory_mib=21616 usable_memory_mib=32768 system_reserve_mib=2048 service_reservations_mib=9104",
            },
        }


# The longest names that .env accepts together, so the size limits of the policies are held at their bound.
LONGEST, REGION = "p" + "x" * (MAX_LENGTH - 1), "ap-southeast-2"
MADE_UP = Deployment(LONGEST, "prod", "222222222222", REGION, "example".ljust(longest_bucket(LONGEST, REGION, "prod"), "0"))
SHORT = Deployment("infection_rates", "dev", "333333333333", "us-east-2", "infection-rates-dev-example")
LOG_GROUPS = ("airflow", "jobs", "mlflow", "monitoring", "openmetadata", "polaris", "postgres", "redis")
REPOSITORY = "ian-mungai/healthcare-hai-prediction"
# Files whose text names no resource: documents, tests and their recorded data, records of past acquisitions and the lists that the quality tools write.
NO_PRODUCT = re.compile(
    r"\.md$|^docs/|(^|/)tests/|^config/(acquisition|quality)/|_(cases?|e2e|plants|defects|stand_ins|fakes)\.(py|sh)$|\.golden\.json$|^uv\.lock$"
)
WORD = re.compile(r"[\w.:/@${}<>*-]*healthcare[_-]hai[_-]prediction[\w.:/@${}<>*-]*", re.IGNORECASE)
RECORD_SCHEMAS = "https://healthcare-hai-prediction.invalid/orchestration/"
REPOSITORY_PAGE = f"https://github.com/{REPOSITORY}"
CONTRACTS = "data_contracts/orchestration"
# Each other word of a product file that may hold the committed name, by file: the constant itself, the name of this repository, the identifiers of its
# schemas, the names of its policy files, comments and the made-up mistakes of a check.
ALLOWED_SOURCE: dict[str, frozenset[str]] = {
    "config/orchestration/ecs_broker_jobs.schema.json": frozenset({f"{RECORD_SCHEMAS}ecs_broker_jobs.schema.json"}),
    f"{CONTRACTS}/dbt_lineage_record.schema.json": frozenset(
        {f"{RECORD_SCHEMAS}dbt_lineage_record.schema.json", f"{RECORD_SCHEMAS}submission_request.schema.json"}
    ),
    f"{CONTRACTS}/ecs_input_map.schema.json": frozenset({f"{RECORD_SCHEMAS}ecs_input_map.schema.json"}),
    f"{CONTRACTS}/ecs_outputs.schema.json": frozenset({f"{RECORD_SCHEMAS}ecs_outputs.schema.json"}),
    f"{CONTRACTS}/input_snapshot_record.schema.json": frozenset(
        {f"{RECORD_SCHEMAS}input_snapshot_record.schema.json", f"{RECORD_SCHEMAS}submission_request.schema.json"}
    ),
    f"{CONTRACTS}/launch_lineage_facet.schema.json": frozenset({f"{REPOSITORY_PAGE}/blob/main/{CONTRACTS}/launch_lineage_facet.schema.json"}),
    f"{CONTRACTS}/launch_spec.schema.json": frozenset({f"{RECORD_SCHEMAS}launch_spec.schema.json"}),
    f"{CONTRACTS}/ledger_line.schema.json": frozenset(
        {
            f"{RECORD_SCHEMAS}dbt_lineage_record.schema.json",
            f"{RECORD_SCHEMAS}input_snapshot_record.schema.json",
            f"{RECORD_SCHEMAS}ledger_line.schema.json",
            f"{RECORD_SCHEMAS}snapshot_record.schema.json",
            f"{RECORD_SCHEMAS}submission_request.schema.json",
        }
    ),
    f"{CONTRACTS}/raw_file_receipt_facet.schema.json": frozenset({f"{REPOSITORY_PAGE}/blob/main/{CONTRACTS}/raw_file_receipt_facet.schema.json"}),
    f"{CONTRACTS}/snapshot_record.schema.json": frozenset({f"{RECORD_SCHEMAS}snapshot_record.schema.json", f"{RECORD_SCHEMAS}submission_request.schema.json"}),
    f"{CONTRACTS}/submission_request.schema.json": frozenset({f"{RECORD_SCHEMAS}submission_request.schema.json"}),
    "data_contracts/training/extract_manifest.schema.json": frozenset({"https://healthcare-hai-prediction.invalid/training/extract_manifest.schema.json"}),
    "infra/iam/github_oidc.tf": frozenset(
        {
            "healthcare_hai_prediction_code_staging_boundary_policy.json",
            "healthcare_hai_prediction_delivery_boundary_policy.json",
            "healthcare_hai_prediction_deploy_boundary_policy.json",
        }
    ),
    "infra/iam/main.tf": frozenset({"infra/iam/policies/healthcare_hai_prediction_iam_policy.json"}),
    "infra/iam/project_boundaries.tf": frozenset(
        {
            "healthcare_hai_prediction_catalog_boundary_policy.json",
            "healthcare_hai_prediction_host_boundary_policy.json",
            "healthcare_hai_prediction_ingest_boundary_policy.json",
            "healthcare_hai_prediction_launch_boundary_policy.json",
            "healthcare_hai_prediction_role_boundary_policy.json",
        }
    ),
    "orchestration/ecs_lineage.py": frozenset({REPOSITORY_PAGE}),
    "scripts/acquisition/transport.py": frozenset({f"{REPOSITORY_PAGE}/releases/download/"}),
    "scripts/ci/groups/terraform_checks.sh": frozenset({"infra/iam/policies/healthcare_hai_prediction_sns_policy.json"}),
    "scripts/ci/groups/terraform_services_checks.sh": frozenset({"infra/iam/policies/healthcare_hai_prediction_sns_policy.json"}),
    "scripts/infrastructure/host_launch_settle.py": frozenset({"infra/iam/policies/healthcare_hai_prediction_s3_policy.json"}),
    "scripts/infrastructure/role_boundary_checks.py": frozenset(
        {
            "/healthcare_hai_prediction/pseudonym_key_",
            "boundary/healthcare_hai_prediction_catalog_boundary_policy.json",
            "boundary/healthcare_hai_prediction_role_boundary_policy.json",
            "healthcare_hai_prediction_ingest_boundary_policy.json",
            "healthcare_hai_prediction_no_such_boundary_policy.json",
        }
    ),
    "scripts/infrastructure/services_apply.py": frozenset(
        {
            "/healthcare_hai_prediction/services_apply_lock",
            "/healthcare_hai_prediction/host_launch_hold",
        }
    ),
    "scripts/project_names.py": frozenset({"healthcare_hai_prediction"}),
    "services/lineage/identity_facet.schema.json": frozenset({REPOSITORY_PAGE}),
    "services/lineage/snapshot_status_facet.schema.json": frozenset({REPOSITORY_PAGE}),
}


class ProjectNameError(RuntimeError):
    """A command failed or gave no usable answer."""


def tracked_files(root: Path) -> list[str]:
    result = run_command("git", ["-C", str(root), "ls-files", "-z"], timeout=COMMAND_SECONDS)
    if result.returncode != 0:
        raise ProjectNameError("the tracked files could not be listed")
    return [name for name in result.stdout.split("\0") if name and (root / name).is_file()]


def copy_checkout(root: Path, destination: Path) -> None:
    """A copy of every tracked file as it is in the working tree."""
    for name in tracked_files(root):
        (destination / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / name, destination / name)


def write_settings(path: Path, deployment: Deployment) -> None:
    path.write_text("".join(f"{key}={value}\n" for key, value in deployment.settings().items()), encoding="utf-8")


def texts(node: object, path: str = "") -> Iterator[tuple[str, str]]:
    """Every string of a JSON document, keys included, with its place."""
    if isinstance(node, dict):
        for key, value in node.items():
            yield f"{path}.{key}", str(key)
            yield from texts(value, f"{path}.{key}")
    elif isinstance(node, list):
        for position, value in enumerate(node):
            yield from texts(value, f"{path}[{position}]")
    elif isinstance(node, str):
        yield path, node


def run_module(root: Path, environment: Mapping[str, str], module: str, *arguments: str) -> str:
    """What a command of the checkout ``root`` prints. A command that fails ends the check with its message."""
    result = run_command(sys.executable, ["-m", module, *arguments], cwd=root, env={**environment, "PYTHONDONTWRITEBYTECODE": "1"}, timeout=COMMAND_SECONDS)
    if result.returncode != 0:
        raise ProjectNameError(f"{module} {' '.join(arguments)} failed: {result.stderr.strip()[-2000:]}")
    return result.stdout


@dataclass
class Checkout:
    """A scratch checkout with the ``.env`` of one deployment, in which the real commands run."""

    root: Path
    deployment: Deployment
    stand_in: Path
    endpoint: str

    def render(self) -> dict[str, Any]:
        """Run every renderer and return the inputs that each one wrote, by file."""
        images = json.loads((self.root / "infra/services/images.json").read_text(encoding="utf-8"))["images"]
        digests = {name: "sha256:" + "a" * 64 for name in images}
        (self.root / "infra/services/images.auto.tfvars.json").write_text(json.dumps({"image_digests": digests}), encoding="utf-8")
        # The renderers read the outputs of the other stacks from a stand-in Terraform.
        environment = {
            **terraform_eval.environment(),
            "PATH": f"{self.stand_in}:{os.environ['PATH']}",
            "AWS_SHARED_CREDENTIALS_FILE": str(self.stand_in / "aws_credentials"),
            "AWS_ENDPOINT_URL_S3": self.endpoint,
        }
        run_module(self.root, environment, "scripts.infrastructure.render_project_config", "--stack", "both")
        for stack in ("platform", "services", "alerts"):
            run_module(self.root, environment, "scripts.infrastructure.render_platform_config", "--stack", stack)
        run_module(self.root, environment, "scripts.infrastructure.render_jobs_config")
        run_module(self.root, environment, "scripts.infrastructure.render_project_config", "--stack", "dvc")
        found: dict[str, Any] = {
            str(path.relative_to(self.root)): json.loads(path.read_text(encoding="utf-8")) for path in sorted((self.root / "infra").rglob("*.auto.tfvars.json"))
        }
        found[".dvc/config.local"] = (self.root / ".dvc/config.local").read_text(encoding="utf-8")
        return found

    def policies(self, deployment: Deployment) -> dict[str, Any]:
        """The rendered policies of the project user and the rendered boundaries of ``deployment``, by kind and file."""
        found: dict[str, Any] = {}
        env_file = self.root / f"{deployment.project}.env"
        write_settings(env_file, deployment)
        for kind, extra in {"policies": [], "boundaries": ["--boundary"]}.items():
            output = self.root / "rendered" / deployment.project / kind
            arguments = ["--env-file", str(env_file), "--output-directory", str(output), "--data-key-arn", deployment.data_key]
            printed = run_module(self.root, terraform_eval.environment(), "infra.iam.scripts.render_policy", *arguments, *extra)
            found[f"{kind} of {deployment.project}, printed"] = printed.splitlines()
            found |= {f"{kind} of {deployment.project}/{path.name}": json.loads(path.read_text(encoding="utf-8")) for path in sorted(output.iterdir())}
        return found

    def plans(self) -> dict[str, Any]:
        """The plan of every stack, two at a time. The folders are initialized one after the other: a shared provider cache takes one ``init`` at a time."""
        for stack in MOCKS:
            terraform_eval.initialize(self.root / stack)
        with ThreadPoolExecutor(max_workers=2) as pool:
            return dict(zip([f"plan of {stack}" for stack in MOCKS], pool.map(self.plan, MOCKS), strict=True))

    def plan(self, stack: str) -> dict[str, Any]:
        """The plan of a stack with its rendered inputs on the mock provider of one of its own test files."""
        folder = self.root / stack
        block = re.search(r'^mock_provider "aws" \{(?:\}|.*?^\})\n', (folder / MOCKS[stack]).read_text(encoding="utf-8"), re.DOTALL | re.MULTILINE)
        if block is None:
            raise ProjectNameError(f"{MOCKS[stack]} has no mock provider")
        mock = block.group(0).replace("example_project", self.deployment.project).replace("_dev", f"_{self.deployment.environment}")
        mock = mock.replace("eu-west-1", self.deployment.region).replace("111111111111", self.deployment.account)
        mock = mock.replace("example-project-ci-bucket", self.deployment.bucket).replace(
            "key/00000000-0000-0000-0000-000000000000", f"key/{self.deployment.key_id}"
        )
        admin = f'variables {{\n  admin_profile = "{ADMIN_PROFILE}"\n}}\n\n' if stack == "infra/iam" else ""
        if stack == "infra/iam":
            # AWS gives the ARN of the sign-in provider when it is made. The trust policies of the GitHub roles hold it, so a plan without it hides them.
            arn = f"arn:aws:iam::{self.deployment.account}:oidc-provider/token.actions.githubusercontent.com"
            target = f'target = aws_iam_openid_connect_provider.github\n  override_during = plan\n  values = {{ arn = "{arn}" }}'
            admin += f"override_resource {{\n  {target}\n}}\n\n"
        tests = folder / "project_name_tests"
        tests.mkdir()
        (tests / "plan.tftest.hcl").write_text(f'{mock}\n{admin}run "plan" {{\n  command = plan\n}}\n', encoding="utf-8")
        status, out, error = terraform_eval.terraform(
            folder, ["test", "-json", "-verbose", "-test-directory=project_name_tests"], seconds=terraform_eval.TEST_SECONDS
        )
        events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
        plans = [event["test_plan"] for event in events if isinstance(event.get("test_plan"), dict)]
        if status != 0 or len(plans) != 1:
            raise ProjectNameError(f"the plan of {stack} failed: {' | '.join(terraform_eval.diagnostics(events)) or terraform_eval.first_lines(error)}")
        return {key: value for key, value in plans[0].items() if key not in ("configuration", "variables", "provider_schemas", "provider_format_version")}

    def secret_names(self) -> dict[str, str]:
        """The parameter names of the secrets stack, as the command that applies it evaluates them for the verified settings."""
        folder = self.root / "infra/secrets"
        terraform_eval.initialize(folder)
        text = run_module(self.root, terraform_eval.environment(), "scripts.infrastructure.run_project_name_e2e", "--secret-names")
        return dict(json.loads(text))


def print_secret_names() -> int:
    """Print the parameter names of the secrets stack of this checkout, whose rendered settings stand for the verified ones."""
    from scripts.infrastructure import secret_metadata_apply
    from scripts.infrastructure.render_project_config import load_configuration, write_or_check

    storage, _ = load_configuration(REPO_ROOT / ".env")
    folder = REPO_ROOT / "infra/secrets"
    environment = {key: value for key, value in terraform_eval.environment().items() if not key.startswith("TF_") or key == "TF_IN_AUTOMATION"}
    root = secret_metadata_apply.secrets_root(folder, environment, storage)
    write_or_check(folder / secret_metadata_apply.RENDERED_INPUTS, {**(root.deployment or {}), **root.names}, False)
    found = secret_metadata_apply.expectation(root)
    if found is None:
        raise ProjectNameError("the names of the secrets stack could not be evaluated")
    sys.stdout.write(json.dumps(found.names))
    return 0


def render_project(source: Path, workspace: Path, deployment: Deployment, policies_of: Sequence[Deployment]) -> dict[str, Any]:
    """Every rendered output of the project for ``deployment``, by file or stack, and the rendered policies of each set in ``policies_of``."""
    root = workspace / "checkout"
    copy_checkout(source, root)
    write_settings(root / ".env", deployment)
    stand_in = workspace / "bin"
    stand_in.mkdir()
    images = json.loads((root / "infra/services/images.json").read_text(encoding="utf-8"))["images"]
    outputs = workspace / "outputs.json"
    outputs.write_text(json.dumps(deployment.outputs(sorted(images), LOG_GROUPS)), encoding="utf-8")
    (stand_in / "terraform").write_text(STAND_IN.format(python=sys.executable, outputs=str(outputs)), encoding="utf-8")
    (stand_in / "terraform").chmod(0o755)
    github_stand_in.write_gh(stand_in)
    for arguments in (["init", "-q"], ["config", "remote.origin.url", github_stand_in.ORIGIN]):
        if run_command("git", ["-C", str(root), *arguments], timeout=COMMAND_SECONDS).returncode != 0:
            raise ProjectNameError(f"git {arguments[0]} failed in the scratch checkout")
    profile = deployment.settings()["AWS_PROFILE"]
    (stand_in / "aws_credentials").write_text(f"[{profile}]\naws_access_key_id={STAND_IN_KEY}\naws_secret_access_key=stand-in\n", encoding="utf-8")
    with StateBucket({STAND_IN_KEY: "project"}, name=deployment.bucket) as bucket:
        bucket.owner = deployment.account
        bucket.objects[RECORD_KEY] = encoded(Record(PARAMETERS_NAMED, deployment.data_key), deployment_digest(deployment.bucket, deployment.account))
        checkout = Checkout(root, deployment, stand_in, bucket.endpoint)
        found = checkout.render()
    found |= checkout.plans()
    with ThreadPoolExecutor(max_workers=2) as pool:
        for policies in pool.map(checkout.policies, policies_of):
            found |= policies
    found["parameter names of infra/secrets"] = checkout.secret_names()
    return found


def committed_texts(rendered: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    """The texts of each output that hold the committed name, its own name included, with one place of each."""
    found: dict[str, dict[str, str]] = {}
    for name, document in rendered.items():
        for place, text in [("(its name)", name), *texts(document)]:
            if COMMITTED_NAME.search(text):
                found.setdefault(name, {}).setdefault(text, place)
    return found


@dataclass(frozen=True)
class NamedDefault:
    """A Terraform variable default that names the committed project: ``key`` is the key of a map entry, or None for a plain text."""

    variable: str
    key: str | None
    value: str


def named_defaults(text: str) -> dict[int, NamedDefault]:
    """The defaults of a Terraform file that name the committed project, by line number."""
    found: dict[int, NamedDefault] = {}
    for block in VARIABLE_BLOCK.finditer(text):
        places: list[tuple[int, str | None, str]] = []
        if scalar := SCALAR_DEFAULT.search(block["body"]):
            places.append((scalar.start("value"), None, scalar["value"]))
        elif mapping := MAP_DEFAULT.search(block["body"]):
            places += [(mapping.start("entries") + entry.start("value"), entry["key"], entry["value"]) for entry in MAP_ENTRY.finditer(mapping["entries"])]
        for position, key, value in places:
            if committed(value):
                found[text.count("\n", 0, block.start("body") + position) + 1] = NamedDefault(block["name"], key, value)
    return found


def product_files(root: Path) -> Iterator[tuple[str, str]]:
    """The name and the text of every tracked file that is no document, test or recorded data."""
    for name in tracked_files(root):
        if not NO_PRODUCT.search(name):
            try:
                yield name, (root / name).read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue


def committed_words(root: Path) -> dict[str, dict[str, str]]:
    """The words of the product files that hold the committed name and are no Terraform default, with the line of each."""
    found: dict[str, dict[str, str]] = {}
    for name, text in product_files(root):
        defaults = named_defaults(text) if name.endswith(".tf") else {}
        for number, line in enumerate(text.split("\n"), 1):
            for word in WORD.findall(line):
                if number not in defaults or word != defaults[number].value:
                    found.setdefault(name, {}).setdefault(word, f"line {number}")
    return found


def unrendered_defaults(root: Path, checkout: Path, project: str) -> list[str]:
    """The Terraform defaults of ``root`` that name the committed project and that the rendered inputs of ``checkout`` do not move to ``project``."""
    problems: list[str] = []
    for name, text in product_files(root):
        if not name.endswith(".tf") or not (defaults := named_defaults(text)):
            continue
        inputs: dict[str, Any] = {}
        # Terraform reads these files by itself, in this order. The last one wins.
        for path in sorted((checkout / name).parent.glob("*.auto.tfvars.json")):
            inputs |= json.loads(path.read_text(encoding="utf-8"))
        for number, default in defaults.items():
            value = inputs.get(default.variable)
            if default.key is not None:
                value = value.get(default.key) if isinstance(value, dict) else None
            if value != for_project(default.value, project):
                problems.append(f"the file {name} line {number} gives {default.variable} a committed name that the rendered inputs do not replace")
    return problems


def differences(what: str, found: Mapping[str, Mapping[str, str]], allowed: Mapping[str, frozenset[str]]) -> list[str]:
    """What ``found`` holds and ``allowed`` does not, and the reverse."""
    problems = [
        f"{what} {name} {place} holds the committed project name: {text[:200]}"
        for name, held in sorted(found.items())
        for text, place in held.items()
        if text not in allowed.get(name, frozenset())
    ]
    return problems + [
        f"{what} {name} no longer holds this allowed text, remove it from the list: {text}"
        for name, listed in sorted(allowed.items())
        for text in sorted(listed - found.get(name, {}).keys())
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--output-directory", type=Path, help="a new folder for the rendered outputs and the report")
    parser.add_argument("--secret-names", action="store_true", help=argparse.SUPPRESS)
    arguments = parser.parse_args()
    if arguments.secret_names:
        return print_secret_names()
    if arguments.output_directory is None:
        parser.error("--output-directory is required")
    arguments.output_directory.mkdir(parents=True)
    problems = differences("the file", committed_words(REPO_ROOT), ALLOWED_SOURCE)
    rendered: dict[str, Any] = {}
    try:
        with temporary_workspace("project_name_") as workspace:
            rendered = render_project(REPO_ROOT, workspace, MADE_UP, (MADE_UP, SHORT))
            problems += unrendered_defaults(REPO_ROOT, workspace / "checkout", MADE_UP.project)
        problems += differences("the output", committed_texts(rendered), {})
    except (ProjectNameError, terraform_eval.TerraformError) as error:
        problems.append(f"the project cannot be rendered for another name: {error}")
    report = {"problems": problems, "outputs": rendered}
    (arguments.output_directory / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    for problem in problems:
        sys.stdout.write(f"FAIL {problem}\n")
    sys.stdout.write(f"project name E2E: {len(rendered)} outputs rendered, {len(problems)} problems\n")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
