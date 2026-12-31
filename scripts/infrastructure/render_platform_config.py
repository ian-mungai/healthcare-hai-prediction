"""Render platform, services or alerts Terraform inputs and check saved plans before apply."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from scripts.command_flags import Once
from scripts.infrastructure.capture_reader import CaptureError, read_capture_with_digest
from scripts.infrastructure.render_project_config import (
    DATA_KEY_REFUSAL,
    REPO_ROOT,
    ConfigurationError,
    glue_name_input,
    load_alert_email,
    load_configuration,
    require_service_key,
    storage_before_data_key,
    storage_data_key_arn,
    verify_project_identity,
    write_or_check,
)
from scripts.infrastructure.stack_settings import INFRA, project_parameter_values, require_local_override
from scripts.process import TimeoutExpired, run_command

PLATFORM_DIRECTORY = REPO_ROOT / "infra" / "platform"
PREPARATION_SCHEMAS = {
    "services": REPO_ROOT / "data_contracts/infrastructure/services_preparation.schema.json",
}
TERRAFORM_SECONDS = 120
PLATFORM_KEYS = ("aws_profile", "aws_region", "environment", "expected_account_id", "project_name")
# Each service of data_key_services: the resource type that carries the data key and the path of the attribute that names it.
PLATFORM_KEYED_BY: dict[str, tuple[str, tuple[str | int, ...]]] = {
    "volumes": ("aws_ebs_volume", ("kms_key_id",)),
    "registry": ("aws_ecr_repository", ("encryption_configuration", 0, "kms_key")),
    "logs": ("aws_cloudwatch_log_group", ("kms_key_id",)),
    "alerts": ("aws_sns_topic", ("kms_master_key_id",)),
}
PLATFORM_DATA_KEY_SERVICES = tuple(PLATFORM_KEYED_BY)
DATA_VOLUME_MISSING = (
    "The platform state holds the host but no data volume, so this plan would create an empty data volume. During the move to the project key, give "
    "--data-volume-snapshot-id with the snapshot of the old volume. After a rollback step, import the old volume first. No Terraform action was run."
)
ECR_REPOSITORY_ADDRESS = re.compile(r'aws_ecr_repository\.image\["([^"]+)"\]')
SNAPSHOT_ID = re.compile(r"snap-[0-9a-f]{8,17}")
SERVICES_PLATFORM_KEYS = (
    "project_tag",
    "cluster_name",
    "ec2_capacity_provider_name",
    "execution_role_arn",
    "polaris_task_role_arn",
    "control_plane_task_role_arn",
    "log_group_names",
    "ecr_repository_urls",
    "data_mount_path",
    "host_private_ip",
)
# The services inputs that hold an account, the project, the environment or the data bucket, so they are built here and never committed. The other services
# settings (the switches, the cap and the loopback addresses) are the committed Terraform defaults.
SERVICES_ROLE_NAMES = {
    "airflow_launch_task_role_arn": "airflow_launch_task",
    "code_fetch_task_role_arn": "host_code_fetch_task",
    "mlflow_task_role_arn": "mlflow_task",
    "model_api_task_role_arn": "model_api_task",
    "openmetadata_task_role_arn": "openmetadata_host_task",
    "serving_execution_role_arn": "serving_execution",
    "streamlit_task_role_arn": "streamlit_task",
}
SERVICES_BUCKET_INPUTS = ("airflow_launch_bucket_name", "code_bucket_name", "mlflow_artifact_bucket")
SERVING_MANIFEST_KEY = "serving/deployments"
FEATURE_REGISTRY_KEY = "lakehouse/feast/registry.pb"


def platform_values(storage: dict[str, str]) -> dict[str, str]:
    """Return the .env-derived inputs the platform stack declares; the data bucket belongs to other stacks."""
    return {key: storage[key] for key in PLATFORM_KEYS}


def platform_data_key_values(
    storage: Mapping[str, str],
    services: list[str],
    snapshot_id: str | None = None,
    *,
    root: Path = REPO_ROOT,
    data_key: Callable[[Mapping[str, str]], str] | None = None,
) -> dict[str, Any]:
    """Return the optional platform KMS service inputs after verifying the key and the recorded stage (services-named or a later one)."""
    if snapshot_id is not None and not SNAPSHOT_ID.fullmatch(snapshot_id):
        raise ConfigurationError("Set --data-volume-snapshot-id to an EBS snapshot ID such as snap-0123456789abcdef0.")
    if snapshot_id is not None and "volumes" not in services:
        raise ConfigurationError("Supply --data-volume-snapshot-id only with --data-key-service volumes.")
    if not services:
        return {}
    read_key = data_key or (lambda settings: storage_data_key_arn(settings, root / "infra"))
    try:
        key: str | None = read_key(storage)
    except ConfigurationError:
        key = None
    require_service_key(root, services, key, PLATFORM_DATA_KEY_SERVICES)
    if key is None:
        raise ConfigurationError(DATA_KEY_REFUSAL)
    values: dict[str, Any] = {"data_key_arn": key, "data_key_services": sorted(services)}
    if snapshot_id is not None:
        values["data_volume_snapshot_id"] = snapshot_id
    return values


def attribute_at(attributes: Any, path: tuple[str | int, ...]) -> Any:
    """The value at ``path`` in the attributes of a state instance, or None when a step of the path is absent."""
    for step in path:
        try:
            attributes = attributes[step]
        except (KeyError, IndexError, TypeError):
            return None
    return attributes


def root_instances(state: Mapping[str, Any], kind: str, name: str | None = None) -> list[dict[str, Any]]:
    """The instances of the managed root resources of one type, and of one name when it is given."""
    resources = [item for item in state.get("resources") or [] if item.get("mode") == "managed" and "module" not in item and item.get("type") == kind]
    return [instance for item in resources if name in (None, item.get("name")) for instance in item.get("instances") or []]


def applied_data_key_services(state: Mapping[str, Any] | None, key: str | None) -> list[str]:
    """The services that the applied platform state holds on the data key: at least one of the service's resources names it."""
    if state is None or key is None:
        return []
    return [
        service
        for service, (kind, path) in PLATFORM_KEYED_BY.items()
        if any(attribute_at(instance.get("attributes"), path) == key for instance in root_instances(state, kind))
    ]


def platform_selection(given: list[str], dropped: list[str], applied: list[str]) -> list[str]:
    """The services of this render: the applied ones and the given ones without the dropped ones. A dropped name must be applied and not given."""
    both = sorted(set(given) & set(dropped))
    if both:
        raise ConfigurationError(f"Services both given and dropped: {', '.join(both)}. Name each one in only one of the two options.")
    unknown = sorted(set(dropped) - set(applied))
    if unknown:
        raise ConfigurationError(f"--drop-data-key-service names services that the platform state does not hold on the data key: {', '.join(unknown)}.")
    return sorted((set(given) | set(applied)) - set(dropped))


def platform_state(storage: dict[str, str]) -> dict[str, Any] | None:
    """The applied platform state, or None for a fresh deployment. A state that cannot be read is a refusal, never an absent state."""
    if not state_exists(PLATFORM_DIRECTORY, storage, TERRAFORM_SECONDS):
        return None
    return terraform_document(PLATFORM_DIRECTORY, ["state", "pull"], storage, "The platform state could not be read. No Terraform action was run.")


def data_volume_missing(state: Mapping[str, Any] | None) -> bool:
    """Whether the state lost its data volume: its output still names one and no data volume is in it. A first deployment that failed before it created the
    volume has no such output and may continue."""
    if state is None:
        return False
    return bool(attribute_at(state, ("outputs", "data_volume_id", "value"))) and not root_instances(state, "aws_ebs_volume", "data")


def applied_data_key(storage: dict[str, str]) -> str | None:
    """The data key for the comparison with the applied state, or None while the storage stack has no key yet. Any other unreadable key is a refusal, because
    an applied service would be dropped without notice."""
    try:
        return storage_data_key_arn(storage, INFRA)
    except ConfigurationError as error:
        try:
            storage_before_data_key(storage, INFRA)
        except ConfigurationError:
            raise error from None
        return None


def kept_platform_services(storage: dict[str, str], given: list[str], dropped: list[str], snapshot_id: str | None) -> tuple[list[str], str]:
    """The services of a plan or an apply, kept from the applied state, and the line that names them."""
    state = platform_state(storage)
    if snapshot_id is None and data_volume_missing(state):
        raise ConfigurationError(DATA_VOLUME_MISSING)
    applied = [] if state is None else applied_data_key_services(state, applied_data_key(storage))
    selected = platform_selection(given, dropped, applied)
    parts = {"data_key_services": selected, "kept_from_state": sorted(set(applied) - set(dropped)), "given": sorted(given), "dropped": sorted(dropped)}
    return selected, " ".join(f"{name}={','.join(services) or 'none'}" for name, services in parts.items())


def project_environment(storage: dict[str, str]) -> dict[str, str]:
    """The environment of a Terraform command: this process's, with the AWS sign-in replaced by the project profile and region."""
    environment = os.environ.copy()
    for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN"):
        environment.pop(name, None)
    environment.update(AWS_PROFILE=storage["aws_profile"], AWS_REGION=storage["aws_region"], AWS_DEFAULT_REGION=storage["aws_region"])
    return environment


def terraform_document(directory: Path, arguments: list[str], storage: dict[str, str], failure: str, timeout: float = TERRAFORM_SECONDS) -> dict[str, Any]:
    """Read Terraform JSON with the project profile and report failures without printing subprocess output.

    ``timeout`` is the seconds the lookup may take, at most the 120-second limit. A caller under a command deadline passes the time that remains; when none
    remains, no process starts.
    """
    if timeout <= 0:
        raise ConfigurationError(f"{failure} The command deadline passed before Terraform started.")
    timeout = min(timeout, TERRAFORM_SECONDS)
    try:
        result = run_command("terraform", [f"-chdir={directory}", *arguments], env=project_environment(storage), timeout=timeout)
    except TimeoutExpired:
        raise ConfigurationError(f"{failure} Terraform exceeded {timeout:g} seconds.") from None
    except OSError:
        raise ConfigurationError(failure) from None
    if result.returncode:
        raise ConfigurationError(failure)
    try:
        document = json.loads(result.stdout)
    except ValueError:
        raise ConfigurationError(f"{failure} Terraform returned invalid JSON.") from None
    if not isinstance(document, dict):
        raise ConfigurationError(f"{failure} Terraform must return a JSON object.")
    return document


NO_STATE_TEXT = "No state file was found"


def made_up_empty_state(document: dict[str, Any]) -> bool:
    """True for a ``state pull`` document that may be the empty state Terraform makes up when a remote backend holds no state object: serial 0, no lineage and
    no resources.

    ``terraform state push`` can persist the same document, so the shape alone does not say that there is no state. ``state_exists`` decides."""
    return not document.get("lineage") and not document.get("resources") and document.get("serial") in (0, None)


def state_exists(directory: Path, storage: dict[str, str], timeout: float) -> bool:
    """Whether the stack holds a state, by ``terraform state list``: it exits 0 for a persisted state, even one with no resources, and fails with "No state
    file was found" when there is none. Any other failure, a timeout or no time left raises ConfigurationError, so an unreadable state is never read as an
    absent one."""
    if timeout <= 0:
        raise ConfigurationError("The command deadline passed before Terraform started.")
    try:
        result = run_command("terraform", [f"-chdir={directory}", "state", "list"], env=project_environment(storage), timeout=min(timeout, TERRAFORM_SECONDS))
    except (TimeoutExpired, OSError):
        raise ConfigurationError("The state could not be listed.") from None
    if result.returncode == 0:
        return True
    if NO_STATE_TEXT in result.stderr:
        return False
    raise ConfigurationError("The state could not be listed.")


def platform_outputs(storage: dict[str, str]) -> dict[str, Any]:
    """The outputs of the applied platform stack, as ``terraform output -json`` prints them."""
    return terraform_document(PLATFORM_DIRECTORY, ["output", "-json"], storage, "The platform outputs could not be read. Apply the platform stack first.")


def alerts_values(storage: dict[str, str], env_file: Path) -> dict[str, Any]:
    """The inputs of the alerts root: the project keys, the alerts topic from the platform output and the optional address from .env."""
    topic = platform_outputs(storage).get("alerts_topic_arn")
    if not isinstance(topic, dict) or not isinstance(topic.get("value"), str) or not topic["value"]:
        raise ConfigurationError("Missing platform output: alerts_topic_arn. Apply the platform stack before rendering the alerts inputs.")
    return {**platform_values(storage), "alerts_topic_arn": topic["value"], **load_alert_email(env_file)}


def services_environment_values(storage: dict[str, str]) -> dict[str, Any]:
    """The services inputs built from .env: the task role ARNs of the project, the data bucket, the model API addresses inside it and every parameter name."""
    account, project, environment, bucket = (storage[name] for name in ("expected_account_id", "project_name", "environment", "data_bucket_name"))
    roles = {name: f"arn:aws:iam::{account}:role/{project}_{role}_{environment}" for name, role in SERVICES_ROLE_NAMES.items()}
    buckets = dict.fromkeys(SERVICES_BUCKET_INPUTS, bucket)
    return {
        **roles,
        **buckets,
        **project_parameter_values(INFRA / "services", project),
        "model_api_manifest_uri": f"s3://{bucket}/{SERVING_MANIFEST_KEY}",
        "model_api_registry_uri": f"s3://{bucket}/{FEATURE_REGISTRY_KEY}",
    }


def services_values(storage: dict[str, str]) -> dict[str, Any]:
    """Combine project inputs with the ten required platform outputs and the alerts topic when the platform has one, preserving map values.

    The host address and the topic are never typed by hand. The task roles, the data bucket and the model API addresses are built from .env,
    so no reviewed file carries them.
    """
    outputs = platform_outputs(storage)
    values: dict[str, Any] = {**platform_values(storage), **services_environment_values(storage)}
    for name in SERVICES_PLATFORM_KEYS:
        item = outputs.get(name)
        if not isinstance(item, dict) or item.get("value") is None:
            raise ConfigurationError(f"Missing platform output: {name}. Apply the platform stack before rendering services inputs.")
        expected_type = dict if name in ("log_group_names", "ecr_repository_urls") else str
        if not isinstance(item["value"], expected_type):
            raise ConfigurationError(f"Invalid platform output type: {name}. Supply the type declared by the services stack.")
        if expected_type is str and not item["value"]:
            raise ConfigurationError(f"Invalid platform output type: {name}. Supply a nonempty string.")
        if isinstance(item["value"], dict) and not all(isinstance(value, str) for value in item["value"].values()):
            raise ConfigurationError(f"Invalid platform output type: {name}. Supply an object with string values.")
        values[name] = item["value"]
    topic = outputs.get("alerts_topic_arn")
    if topic is not None:
        if not isinstance(topic, dict) or not isinstance(topic.get("value"), str) or not topic["value"]:
            raise ConfigurationError("Invalid platform output type: alerts_topic_arn. Supply a nonempty string.")
        # Grafana's SNS contact point publishes to this one topic; the platform without the output renders none, and the services plan refuses monitoring then.
        values["alerts_topic_arn"] = topic["value"]
    # The data key of the storage stack, for the tasks that write the data bucket; no file carries it. An output that cannot be read is keyless only when the
    # state shows a storage stack that has no key yet, because tasks rendered without the key could write nothing.
    try:
        values["data_key_arn"] = storage_data_key_arn(storage, INFRA)
    except ConfigurationError as error:
        try:
            storage_before_data_key(storage, INFRA)
        except ConfigurationError:
            raise error from None
    return values


def stack_preparation(path: Path | None, sha256: str | None, stack: str) -> dict[str, Any]:
    """Read the nonsecret reviewed inputs of the services stack only when their exact bytes match the reviewed digest.

    The platform stack takes none: its settings are its committed defaults.
    """
    if path is None and sha256 is None:
        return {}
    if stack not in PREPARATION_SCHEMAS:
        raise ConfigurationError(f"The {stack} root takes no preparation inputs. No Terraform action was run.")
    if path is None or sha256 is None:
        raise ConfigurationError("Supply both the preparation input path and preparation SHA-256.")
    require_local_override(path, REPO_ROOT)
    try:
        document, actual = read_capture_with_digest(path)
    except CaptureError as error:
        raise ConfigurationError(str(error)) from None
    if sha256 != actual:
        raise ConfigurationError("The preparation SHA-256 differs from the reviewed bytes. No Terraform action was run.")
    schema = json.loads(PREPARATION_SCHEMAS[stack].read_text(encoding="utf-8"))
    if next(Draft202012Validator(schema).iter_errors(document), None) is not None:
        raise ConfigurationError(f"The preparation contract is invalid for the {stack} root. No Terraform action was run.")
    return dict(document["variables"])


def services_preparation(path: Path | None, sha256: str | None) -> dict[str, Any]:
    """The optional one-off overrides of the services inputs, read from the file the command names (the committed defaults and .env hold every other value)."""
    return stack_preparation(path, sha256, "services")


def services_image_values(directory: Path) -> dict[str, object]:
    """Read the separately recorded image digests for saved-plan comparison without rewriting the record."""
    try:
        images = json.loads((directory / "images.auto.tfvars.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ConfigurationError("Record pushed image digests with push_images record before checking a services plan.") from None
    if not isinstance(images, dict) or set(images) != {"image_digests"} or not isinstance(images["image_digests"], dict):
        raise ConfigurationError("The services image record must contain the image_digests map written by push_images record.")
    return {"image_digests": images["image_digests"]}


def creates_one_repository(plan: dict) -> bool:
    """Whether a targeted plan holds exactly the ECR repository and the lifecycle policy of one image and creates at least one of them, with the repository on
    the project key: the first repository of the move, which is proven before the others. An apply that stopped between the two leaves one as a no-op."""
    changes = {str(item.get("address")): item.get("change") or {} for item in plan.get("resource_changes") or []}
    names = [match[1] for address in changes if (match := ECR_REPOSITORY_ADDRESS.fullmatch(address))]
    if len(names) != 1 or len(plan["resource_changes"]) != 2 or f'aws_ecr_lifecycle_policy.image["{names[0]}"]' not in changes:
        return False
    actions = [change.get("actions") for change in changes.values()]
    variables = {name: item.get("value") for name, item in plan.get("variables", {}).items()}
    repository, policy = (changes[f'{kind}.image["{names[0]}"]'].get("after") or {} for kind in ("aws_ecr_repository", "aws_ecr_lifecycle_policy"))
    key = attribute_at(repository, PLATFORM_KEYED_BY["registry"][1])
    return (
        all(item in (["create"], ["no-op"]) for item in actions)
        and ["create"] in actions
        and "registry" in (variables.get("data_key_services") or [])
        and bool(key)
        and key == variables.get("data_key_arn")
        and bool(repository.get("name"))
        and policy.get("repository") == repository["name"]
    )


def verify_platform_plan(plan: dict, expected: Mapping[str, object], stack: str = "platform") -> None:
    """Accept a complete plan, or one that creates one ECR repository, whose rendered inputs match and whose other variables keep their committed defaults."""
    if plan.get("errored") or not (plan.get("complete") or (stack == "platform" and creates_one_repository(plan))):
        raise ConfigurationError("Only a complete, successful saved plan may be applied.")
    declared = plan.get("configuration", {}).get("root_module", {}).get("variables", {})
    actual = {name: item.get("value") for name, item in plan.get("variables", {}).items()}
    if set(actual) != set(declared) or not set(expected) <= set(actual):
        raise ConfigurationError(f"Saved plan variables differ from the {stack} stack's declared variables; create and review a fresh plan.")
    if stack == "platform" and "data_key_services" in actual and actual["data_key_services"] != expected.get("data_key_services", []):
        raise ConfigurationError("Saved plan data_key_services differ from the rendered platform services. Create and review a fresh plan.")
    for name, value in actual.items():
        if name not in expected and "default" not in declared[name]:
            source = ".env" if stack == "platform" else "its input sources"
            raise ConfigurationError(f"A {stack} variable without a default is not rendered from {source}; create and review a fresh plan.")
        if value != (expected[name] if name in expected else declared[name]["default"]):
            sources = {
                "platform": ".env or the committed defaults",
                "alerts": ".env, platform outputs or the committed defaults",
            }.get(stack, ".env, platform outputs, image digests or the committed defaults")
            raise ConfigurationError(f"Saved plan inputs differ from {sources}; create and review a fresh plan.")


def verify_first_start(plan: Mapping[str, Any], marked: Callable[[], bool]) -> None:
    """Accept only the plan of a first services apply. It creates the output that names all services, because a set whose services apply ever finished has that
    output. It creates every ECS service too, or keeps one only while the launch hold carries the mark of a first apply that stopped (``marked``)."""
    services = [item.get("change", {}).get("actions") for item in plan.get("resource_changes") or [] if item.get("type") == "aws_ecs_service"]
    named = (plan.get("output_changes") or {}).get("service_names")
    unfinished = isinstance(named, dict) and named.get("actions") == ["create"]
    created = all(actions == ["create"] for actions in services)
    if not services or not unfinished or any(actions not in (["create"], ["no-op"]) for actions in services) or not (created or marked()):
        raise ConfigurationError(
            "This is not a first services apply: the saved plan creates no service, or the set has services that no stopped first apply left. Nothing was "
            "changed. Apply the plan without --first-start, or go on with the host start when the first services apply ended."
        )


def main() -> None:
    """Render or check platform or services inputs without printing private values."""
    parser = argparse.ArgumentParser(description="Render ignored platform, services or alerts Terraform inputs without printing values.")
    parser.add_argument("--stack", action=Once, choices=("platform", "services", "alerts"), default="platform")
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    parser.add_argument("--check", action="store_true")
    parser.add_argument(
        "--preparation-inputs",
        type=Path,
        help="a named, ignored file of one-off nonsecret overrides of the services stack, never committed to main",
    )
    parser.add_argument("--preparation-sha256", help="the SHA-256 of the overrides file")
    parser.add_argument("--data-key-service", action="append", default=[], help="platform only: select a service for the recorded project KMS key")
    parser.add_argument(
        "--keep-applied-data-key-services", action="store_true", help="platform only: keep every service that the applied state holds on the key"
    )
    parser.add_argument(
        "--drop-data-key-service",
        action="append",
        default=[],
        help="platform only: take an applied service off the key (needs --keep-applied-data-key-services)",
    )
    parser.add_argument("--data-volume-snapshot-id", help="platform only: EBS snapshot ID for creating the KMS-encrypted host data volume")
    parser.add_argument("--check-plan", type=Path)
    parser.add_argument("--first-start", action="store_true", help="services only, with --check-plan: accept only the plan of a first services apply")
    parser.add_argument("--verify-identity", action="store_true", help="Verify that the project profile authenticates as the derived policy user.")
    arguments = parser.parse_args()
    stack = arguments.stack
    directory = REPO_ROOT / "infra" / stack
    keep, dropped = arguments.keep_applied_data_key_services, arguments.drop_data_key_service
    selection = ""
    try:
        if stack != "platform" and (arguments.data_key_service or arguments.data_volume_snapshot_id is not None or keep or dropped):
            raise ConfigurationError("The data key service options and --data-volume-snapshot-id belong to the platform stack: select --stack platform.")
        if arguments.first_start and (stack != "services" or arguments.check_plan is None):
            raise ConfigurationError("--first-start belongs to the check of a saved services plan: select --stack services and --check-plan.")
        if dropped and not keep:
            raise ConfigurationError("--drop-data-key-service needs --keep-applied-data-key-services.")
        storage, iam = load_configuration(arguments.env_file)
        # The alert address is an input of the alerts root only: no CI plan may hold it, so the platform and services stacks never receive it.
        if stack == "services":
            values: dict[str, Any] = services_values(storage) | glue_name_input(iam)
        elif stack == "alerts":
            values = alerts_values(storage, arguments.env_file)
        else:
            services, snapshot_id = arguments.data_key_service, arguments.data_volume_snapshot_id
            if keep:
                services, selection = kept_platform_services(storage, services, dropped, snapshot_id)
            values = {**platform_values(storage), **platform_data_key_values(storage, services, snapshot_id, root=REPO_ROOT)}
        values.update(stack_preparation(arguments.preparation_inputs, arguments.preparation_sha256, stack))
        if arguments.check_plan:
            if stack == "platform":
                # Platform plan inspection keeps its original environment and error messages.
                try:
                    result = run_command("terraform", [f"-chdir={PLATFORM_DIRECTORY}", "show", "-json", str(arguments.check_plan.resolve())], timeout=120)
                except TimeoutExpired:
                    raise ConfigurationError("The saved plan could not be inspected in time; no apply was run.") from None
                if result.returncode:
                    raise ConfigurationError("The saved plan could not be inspected; no apply was run.")
                plan = json.loads(result.stdout)
            else:
                plan = terraform_document(
                    directory,
                    ["show", "-json", str(arguments.check_plan.resolve())],
                    storage,
                    "The saved plan could not be inspected. No apply was run.",
                )
            expected = {**values, **(services_image_values(directory) if stack == "services" else {})}
            verify_platform_plan(plan, expected, stack)
            if arguments.first_start:
                from scripts.infrastructure.services_apply import first_start_marked  # reads the launch hold, which only this check needs

                verify_first_start(plan, first_start_marked)
        if arguments.verify_identity:
            verify_project_identity(storage)
        write_or_check(directory / "deployment.auto.tfvars.json", values, arguments.check)
    except (ConfigurationError, OSError, ValueError) as error:
        parser.error(str(error))
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter(f"event={stack}_configuration %(message)s"))
    logger.addHandler(handler)
    try:
        if arguments.verify_identity:
            logger.info("Verified that the project profile authenticates as the derived policy user in the configured account.")
        if selection:
            logger.info(selection)
        if arguments.check:
            logger.info("Verified .env-derived %s inputs.", stack)
        else:
            logger.info("Rendered private %s inputs from .env%s.", stack, " and platform outputs" if stack in ("services", "alerts") else "")
    finally:
        logger.removeHandler(handler)


if __name__ == "__main__":
    main()
