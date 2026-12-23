"""ECR KMS encryption: real offline Terraform plans, the canary plan rule and the phases of ``push_images repush`` against stand-in tools."""

from __future__ import annotations

import copy
import io
import json
import re
import tarfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import ecr_recreate_cases as ecr
from scripts.infrastructure import ecr_recreate_stand_ins as world
from scripts.infrastructure import push_images, services_apply
from scripts.infrastructure import render_platform_config as platform_renderer
from scripts.infrastructure import render_project_config as project_renderer
from tests import test_kms_ebs as ebs
from tests.support import check

REPO_ROOT = Path(__file__).resolve().parents[1]
ACCOUNT = ebs.ACCOUNT
REGION = ebs.REGION
PROJECT = ebs.PROJECT
ENVIRONMENT = ebs.ENVIRONMENT
PROFILE = ebs.PROFILE
KEY = ebs.KEY
KEYED = ("--kms-key-arn", world.KEY)
OTHER_ACCOUNT = "222222222222"
OTHER_KEY = f"arn:aws:kms:{world.REGION}:{ACCOUNT}:key/11111111-2222-3333-4444-555555555555"
OPENMETADATA_PINS = {
    "openmetadata_server": "sha256:010d63887c5b428d877a84e7edd65a152894145e0bb0a90aabf334cd70815a0c",
    "openmetadata_ingestion": "sha256:cd28c0b1f64b9c3581badf996f7fef6ffea3918754d588095b2f04a8c9f3dca4",
    "openmetadata_search": "sha256:6836708871685e272ad9042285e1c680790fe4315b047279ad16f761da2f4b70",
}


def lifecycle_policy_json(keep_images: int = 5) -> str:
    return json.dumps(
        {
            "rules": [
                {
                    "action": {"type": "expire"},
                    "description": "Expire untagged images after one day",
                    "rulePriority": 1,
                    "selection": {"countNumber": 1, "countType": "sinceImagePushed", "countUnit": "days", "tagStatus": "untagged"},
                },
                {
                    "action": {"type": "expire"},
                    "description": "Keep the most recent images",
                    "rulePriority": 2,
                    "selection": {"countNumber": keep_images, "countType": "imageCountMoreThan", "tagStatus": "any"},
                },
            ]
        }
    )


def stand_in_ecr_state(images: list[str], *, encryption_type: str = "AES256", kms_key: str = "") -> dict[str, Any]:
    provider = 'provider["registry.terraform.io/hashicorp/aws"]'
    policy = lifecycle_policy_json()
    repo_instances = []
    lifecycle_instances = []
    for name in images:
        repo_name = f"{PROJECT}_{name}_{ENVIRONMENT}"
        repo_instances.append(
            {
                "index_key": name,
                "schema_version": 0,
                "attributes": {
                    "arn": f"arn:aws:ecr:{REGION}:{ACCOUNT}:repository/{repo_name}",
                    "encryption_configuration": [{"encryption_type": encryption_type, "kms_key": kms_key}],
                    "force_delete": False,
                    "id": repo_name,
                    "image_scanning_configuration": [{"scan_on_push": True}],
                    "image_tag_mutability": "IMMUTABLE",
                    "image_tag_mutability_exclusion_filter": [],
                    "name": repo_name,
                    "region": REGION,
                    "registry_id": ACCOUNT,
                    "repository_url": f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/{repo_name}",
                    "tags": None,
                    "tags_all": {"Environment": ENVIRONMENT, "Project": PROJECT},
                    "timeouts": None,
                },
            }
        )
        lifecycle_instances.append(
            {
                "index_key": name,
                "schema_version": 0,
                "attributes": {
                    "id": repo_name,
                    "policy": policy,
                    "region": REGION,
                    "registry_id": ACCOUNT,
                    "repository": repo_name,
                },
            }
        )
    return {
        "version": 4,
        "terraform_version": "1.16.4",
        "serial": 1,
        "lineage": "00000000-0000-0000-0000-000000000009",
        "outputs": {},
        "resources": [
            {"mode": "managed", "type": "aws_ecr_repository", "name": "image", "provider": provider, "instances": repo_instances},
            {"mode": "managed", "type": "aws_ecr_lifecycle_policy", "name": "image", "provider": provider, "instances": lifecycle_instances},
        ],
    }


def all_pushable_images() -> list[str]:
    config = push_images.load_config(REPO_ROOT / push_images.CONFIG_FILE)
    return [name for name, image in config["images"].items() if image["kind"] != "blocked"]


def sample_urls(names: list[str], *, region: str = REGION) -> dict[str, str]:
    return {name: f"{ACCOUNT}.dkr.ecr.{region}.amazonaws.com/{PROJECT}_{name}_{ENVIRONMENT}" for name in names}


def sample_expected_digests(names: list[str]) -> dict[str, str]:
    digests: dict[str, str] = {}
    for index, name in enumerate(names):
        if name in OPENMETADATA_PINS:
            digests[name] = OPENMETADATA_PINS[name]
        else:
            digests[name] = f"sha256:{index + 1:064x}"
    return digests


# --- Real offline Terraform plans against stand-in ECR state ---


def test_real_plan_registry_off_replaces_on_kms_stays_and_rolls_back(tmp_path: Path) -> None:
    names = all_pushable_images()
    with ebs.aws_data_stand_in() as endpoint:
        stack = ebs.prepare_offline_platform(tmp_path, endpoint)
        state_path = tmp_path / "platform.tfstate"

        # 1. registry off against existing AES256 state -> every repository and lifecycle policy is no-op.
        state_path.write_text(json.dumps(stand_in_ecr_state(names, encryption_type="AES256", kms_key=""), indent=2), encoding="utf-8")
        code, raw_plan, text = ebs.plan_offline(stack, state_path, {"data_key_services": [], "data_key_arn": None})
        plan = ebs.require_plan(code, raw_plan, text, "registry-off plan")
        for name in names:
            check(ebs.change_of(plan, f'aws_ecr_repository.image["{name}"]')["actions"] == ["no-op"], f"registry off leaves {name} repo untouched")
            check(ebs.change_of(plan, f'aws_ecr_lifecycle_policy.image["{name}"]')["actions"] == ["no-op"], f"registry off leaves {name} lifecycle untouched")

        # 2. registry on against existing AES256 state -> every repository is replaced with KMS + KEY and lifecycle is replaced onto it.
        code, raw_plan, text = ebs.plan_offline(stack, state_path, {"data_key_services": ["registry"], "data_key_arn": KEY})
        plan = ebs.require_plan(code, raw_plan, text, "registry-on plan")
        for name in names:
            repo_change = ebs.change_of(plan, f'aws_ecr_repository.image["{name}"]')
            check(repo_change["actions"] == ["delete", "create"], f"registry on must replace {name} repository, got {repo_change['actions']}")
            enc = repo_change["after"]["encryption_configuration"]
            check(enc == [{"encryption_type": "KMS", "kms_key": KEY}], f"{name} must set KMS with recorded key, got {enc}")
            check(repo_change["after"]["image_scanning_configuration"] == [{"scan_on_push": True}], f"{name} must keep scan_on_push")
            check(repo_change["after"]["image_tag_mutability"] == "IMMUTABLE", f"{name} must keep IMMUTABLE tags")
            check(repo_change["after"]["force_delete"] is False, f"{name} must keep force_delete=false")
            lc_change = ebs.change_of(plan, f'aws_ecr_lifecycle_policy.image["{name}"]')
            check(lc_change["actions"] == ["delete", "create"], f"registry on must re-attach {name} lifecycle policy, got {lc_change['actions']}")
            check(json.loads(lc_change["after"]["policy"]) == json.loads(lifecycle_policy_json()), f"{name} lifecycle rules must stay unchanged")

        # 3. registry stays on against KMS state -> no-op on every repository and lifecycle policy.
        state_path.write_text(json.dumps(stand_in_ecr_state(names, encryption_type="KMS", kms_key=KEY), indent=2), encoding="utf-8")
        code, raw_plan, text = ebs.plan_offline(stack, state_path, {"data_key_services": ["registry"], "data_key_arn": KEY})
        plan = ebs.require_plan(code, raw_plan, text, "registry-stay-on plan")
        for name in names:
            check(ebs.change_of(plan, f'aws_ecr_repository.image["{name}"]')["actions"] == ["no-op"], f"steady KMS leaves {name} untouched")
            check(ebs.change_of(plan, f'aws_ecr_lifecycle_policy.image["{name}"]')["actions"] == ["no-op"], f"steady KMS leaves {name} lifecycle untouched")

        # 4. rollback (registry off against KMS state) -> replaces every repository back off KMS and re-attaches lifecycle policy.
        code, raw_plan, text = ebs.plan_offline(stack, state_path, {"data_key_services": [], "data_key_arn": None})
        plan = ebs.require_plan(code, raw_plan, text, "registry-rollback plan")
        for name in names:
            repo_change = ebs.change_of(plan, f'aws_ecr_repository.image["{name}"]')
            check(repo_change["actions"] == ["delete", "create"], f"rollback must replace {name} off KMS")
            check(repo_change["after"]["encryption_configuration"] == [], f"rollback clears KMS block on {name}")
            lc_change = ebs.change_of(plan, f'aws_ecr_lifecycle_policy.image["{name}"]')
            check(lc_change["actions"] == ["delete", "create"], f"rollback re-attaches {name} lifecycle policy")


def test_an_applied_registry_is_kept_without_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    names = all_pushable_images()
    state = stand_in_ecr_state(names, encryption_type="AES256", kms_key="")
    for instance in state["resources"][0]["instances"]:
        if instance["index_key"] == "postgres":
            instance["attributes"]["encryption_configuration"] = [{"encryption_type": "KMS", "kms_key": KEY}]
    with ebs.aws_data_stand_in() as endpoint:
        render = ebs.Render(tmp_path, endpoint, monkeypatch)
        render.hold(state)
        values = render.keep()
        check(values.get("data_key_services") == ["registry"] and values.get("data_key_arn") == KEY, f"the applied registry is kept: {sorted(values)}")
        code, raw_plan, text = ebs.plan_offline(render.stack)
        plan = ebs.require_plan(code, raw_plan, text, "plan without options after the first repository")
        check(ebs.change_of(plan, 'aws_ecr_repository.image["postgres"]')["actions"] == ["no-op"], "a later plan leaves the repository on the key alone")


def canary_plan(tmp_path: Path) -> dict[str, Any]:
    """The JSON of a real ``terraform plan`` with the two canary targets over an empty state."""
    targets = [f'-target=aws_ecr_{kind}.image["postgres"]' for kind in ("repository", "lifecycle_policy")]
    with ebs.aws_data_stand_in() as endpoint:
        stack = ebs.prepare_offline_platform(tmp_path, endpoint, {"data_key_services": ["registry"], "data_key_arn": KEY})
        code, text = ebs.run_terraform(["plan", "-refresh=false", "-input=false", "-no-color", "-out=canary.bin", *targets], stack)
        check(code == 0, f"the canary plan failed:\n{text[-1200:]}")
        code, shown = ebs.run_terraform(["show", "-json", "canary.bin"], stack)
        check(code == 0, f"terraform show failed:\n{shown[-1200:]}")
    document: dict[str, Any] = json.loads(shown)
    return document


def test_only_a_plan_that_creates_one_repository_may_be_incomplete(tmp_path: Path) -> None:
    plan = canary_plan(tmp_path)
    expected = {**ebs.base_platform_inputs(), "data_key_services": ["registry"], "data_key_arn": KEY}
    addresses = sorted(item["address"] for item in plan["resource_changes"])
    check(
        addresses == ['aws_ecr_lifecycle_policy.image["postgres"]', 'aws_ecr_repository.image["postgres"]'], f"a targeted plan lists its targets: {addresses}"
    )
    check(plan["complete"] is False, "a targeted plan is incomplete")
    platform_renderer.verify_platform_plan(plan, expected)

    def changed(edit: Callable[[dict[str, Any], dict[str, Any]], None]) -> tuple[dict[str, Any], dict[str, Any]]:
        document, inputs = copy.deepcopy(plan), dict(expected)
        edit(document, inputs)
        return document, inputs

    def repository(document: dict[str, Any]) -> dict[str, Any]:
        found: dict[str, Any] = next(item for item in document["resource_changes"] if item["type"] == "aws_ecr_repository")
        return found

    def second(document: dict[str, Any], _: dict[str, Any]) -> None:
        document["resource_changes"].append({**repository(document), "address": 'aws_ecr_repository.image["redis"]', "index": "redis"})

    def actions(names: list[str], both: bool = False) -> Callable[[dict[str, Any], dict[str, Any]], None]:
        def edit(document: dict[str, Any], _: dict[str, Any]) -> None:
            for item in document["resource_changes"] if both else [repository(document)]:
                item["change"] = {**item["change"], "actions": names}

        return edit

    def unselected(document: dict[str, Any], inputs: dict[str, Any]) -> None:
        document["variables"]["data_key_services"]["value"] = inputs["data_key_services"] = ["volumes"]

    def without(kind: str) -> Callable[[dict[str, Any], dict[str, Any]], None]:
        def edit(document: dict[str, Any], _: dict[str, Any]) -> None:
            document["resource_changes"] = [item for item in document["resource_changes"] if item["type"] != kind]

        return edit

    def encrypted(blocks: list[dict[str, str]], names: list[str]) -> Callable[[dict[str, Any], dict[str, Any]], None]:
        def edit(document: dict[str, Any], _: dict[str, Any]) -> None:
            change = repository(document)["change"]
            change.update(actions=names, after={**change["after"], "encryption_configuration": blocks})

        return edit

    def policy_of_another_image(document: dict[str, Any], _: dict[str, Any]) -> None:
        policy = next(item for item in document["resource_changes"] if item["type"] == "aws_ecr_lifecycle_policy")
        policy.update(address='aws_ecr_lifecycle_policy.image["redis"]', index="redis")

    def policy_of_another_repository(document: dict[str, Any], _: dict[str, Any]) -> None:
        policy = next(item for item in document["resource_changes"] if item["type"] == "aws_ecr_lifecycle_policy")
        policy["change"]["after"]["repository"] = repository(document)["change"]["after"]["name"].replace("postgres", "redis")

    def no_names(document: dict[str, Any], _: dict[str, Any]) -> None:
        for item in document["resource_changes"]:
            item["change"]["after"].pop("name" if item["type"] == "aws_ecr_repository" else "repository")

    def another(document: dict[str, Any], _: dict[str, Any]) -> None:
        document["resource_changes"].append({"address": "aws_ebs_volume.data", "type": "aws_ebs_volume", "change": {"actions": ["create"]}})

    def nothing(document: dict[str, Any], _: dict[str, Any]) -> None:
        document["resource_changes"] = []

    platform_renderer.verify_platform_plan(*changed(actions(["no-op"])))
    for label, edit in (
        ("a second image", second),
        ("an update", actions(["update"])),
        ("a replacement", actions(["delete", "create"])),
        ("no create at all", actions(["no-op"], both=True)),
        ("registry not selected", unselected),
        ("another resource", another),
        ("no change listed", nothing),
        ("a repository without its policy", without("aws_ecr_lifecycle_policy")),
        ("a policy without its repository", without("aws_ecr_repository")),
        ("the policy of another image", policy_of_another_image),
        ("a policy on another repository", policy_of_another_repository),
        ("no repository name", no_names),
        ("a new repository on another key", encrypted([{"encryption_type": "KMS", "kms_key": OTHER_KEY}], ["create"])),
        ("a new repository without a key", encrypted([], ["create"])),
        ("a repository that stays without a key", encrypted([{"encryption_type": "AES256", "kms_key": ""}], ["no-op"])),
        ("a failed plan", lambda document, _: document.update(errored=True)),
    ):
        with pytest.raises(project_renderer.ConfigurationError, match="complete, successful"):
            platform_renderer.verify_platform_plan(*changed(edit))
            check(False, f"an incomplete plan with {label} was accepted")
    with pytest.raises(project_renderer.ConfigurationError, match="data_key_services differ"):
        platform_renderer.verify_platform_plan(plan, {**expected, "data_key_services": ["registry", "volumes"]})
    with pytest.raises(project_renderer.ConfigurationError, match="complete, successful"):
        platform_renderer.verify_platform_plan(plan, expected, "services")


def test_the_description_of_the_services_on_the_key_names_every_allowed_value() -> None:
    block = (REPO_ROOT / "infra/platform/variables.tf").read_text(encoding="utf-8").split('variable "data_key_services"', 1)[1].split("\nvariable ", 1)[0]
    description = next(line for line in block.splitlines() if "description" in line)
    allowed = re.findall(r'"([a-z_]+)"', block.split("contains([", 1)[1].split("]", 1)[0])
    check(bool(allowed) and all(name in description for name in allowed), f"the description names {allowed}: {description}")


# --- push_images repush: the identity of every repository ---


@pytest.fixture
def scratch(tmp_path: Path) -> ecr.Scratch:
    return ecr.Scratch(tmp_path)


def generated(scratch: ecr.Scratch, *arguments: str) -> str:
    """The printed script of a ``repush`` that must be accepted."""
    code, text, error = scratch.repush(*arguments)
    check(code == 0, f"repush {arguments} was refused: {error[-400:]}")
    return text


def by_plan(scratch: ecr.Scratch, *names: str) -> tuple[str, ...]:
    """The identity from a saved plan, limited to ``names`` when given."""
    return ("--terraform-plan", str(scratch.plan_file(names or ecr.NAMES)), *KEYED, *(("--only", *names) if names else ()))


def by_inputs(scratch: ecr.Scratch) -> tuple[str, ...]:
    path = scratch.root / "inputs.json"
    values = {"project_name": world.PROJECT, "environment": world.ENVIRONMENT, "expected_account_id": world.ACCOUNT, "aws_region": world.REGION}
    path.write_text(json.dumps(values), encoding="utf-8")
    return ("--platform-inputs", str(path))


def edit_json(path: Path, edit: Callable[[Any], None]) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    edit(document)
    path.write_text(json.dumps(document), encoding="utf-8")


def empty_on_key(scratch: ecr.Scratch, *names: str) -> None:
    for name in names:
        scratch.set_repository(name, {"encryption": world.KEY, "policy": True, "images": []})


def held(scratch: ecr.Scratch, name: str) -> list[str]:
    return [item["digest"] for item in scratch.read()["repositories"][world.repository_of(name)]["images"]]


def made(calls: list[str], *starts: str) -> list[str]:
    return [call for call in calls if call.startswith(starts)]


def test_repush_dry_run_lists_every_image_of_the_real_list_once(tmp_path: Path) -> None:
    names = all_pushable_images()
    digests = sample_expected_digests(names)
    changes = [
        {
            "address": f'aws_ecr_repository.image["{name}"]',
            "mode": "managed",
            "type": "aws_ecr_repository",
            "name": "image",
            "index": name,
            "change": {
                "actions": ["delete", "create"],
                "after": {"name": f"{PROJECT}_{name}_{ENVIRONMENT}", "encryption_configuration": [{"encryption_type": "KMS", "kms_key": KEY}]},
            },
        }
        for name in names
    ]
    variables = {name: {"value": value} for name, value in ebs.base_platform_inputs().items()}
    files = {"urls": {"value": sample_urls(names)}, "digests": {"image_digests": digests}, "plan": {"variables": variables, "resource_changes": changes}}
    for name, document in files.items():
        (tmp_path / f"{name}.json").write_text(json.dumps(document), encoding="utf-8")
    paths = ("--repository-urls", str(tmp_path / "urls.json"), "--expected-digests", str(tmp_path / "digests.json"))
    identity = ("--terraform-plan", str(tmp_path / "plan.json"), "--kms-key-arn", KEY, "--profile", PROFILE, "--region", REGION)
    code, out, err = ecr.command(REPO_ROOT, "repush", *paths, *identity, "--dry-run")
    check(code == 0 and not err, f"repush --dry-run failed: code={code}, err={err}")
    summary = json.loads(out)
    check(summary["dry_run"] is True and summary["count"] == len(names) == 25, f"expected 25 planned entries, got {summary.get('count')}")
    listed = {item["image"]: (item["repository"], item["url"], item["expected_digest"]) for item in summary["entries"]}
    expected = {name: (f"{PROJECT}_{name}_{ENVIRONMENT}", url, digests[name]) for name, url in sample_urls(names).items()}
    check(len(summary["entries"]) == len(names) and listed == expected, "each image appears once with its repository, URL and expected digest")
    code, out, err = ecr.command(REPO_ROOT, "repush", *paths, *identity, "--only", "postgres", "--dry-run")
    check(code == 0 and [item["image"] for item in json.loads(out)["entries"]] == ["postgres"], f"the canary lists only postgres: {err}")


def test_repush_refuses_lists_keys_and_digests_that_do_not_fit(scratch: ecr.Scratch) -> None:
    urls, digests = json.loads(scratch.urls.read_text()), scratch.digests
    without = {name: digest for name, digest in digests.items() if name != "postgres"}
    alias = f"arn:aws:kms:{world.REGION}:{ACCOUNT}:alias/{PROJECT}_data_{ENVIRONMENT}"
    abroad = world.KEY.replace(world.REGION, "us-east-1")
    for label, changed_urls, record, arguments, message in (
        ("a URL of an unknown image", {**urls, "rogue": f"{world.REGISTRY}/rogue"}, digests, by_plan(scratch), "rogue"),
        ("two images on one URL", {**urls, "redis": urls["postgres"]}, digests, by_plan(scratch), "redis"),
        ("URLs of another region", {name: url.replace(world.REGION, "us-east-1") for name, url in urls.items()}, digests, by_plan(scratch), world.REGION),
        ("a missing digest", urls, without, by_plan(scratch), "postgres"),
        ("a digest that is not the pin", urls, {**digests, "openmetadata_server": digests["redis"]}, by_plan(scratch), "openmetadata_server"),
        ("an image named twice", urls, digests, (*by_plan(scratch), "--only", "postgres", "postgres"), "duplicate image in --only"),
        ("an unknown image", urls, digests, (*by_plan(scratch), "--only", "nothing"), "nothing"),
        ("a key alias", urls, digests, (*by_plan(scratch), "--kms-key-arn", alias), "alias"),
        ("a key of another region", urls, digests, (*by_plan(scratch), "--kms-key-arn", abroad), "us-east-1"),
    ):
        scratch.urls.write_text(json.dumps(changed_urls), encoding="utf-8")
        scratch.record(record)
        code, out, err = scratch.repush(*arguments, "--dry-run")
        check(code == 1 and message in err and not out, f"{label} must be refused by name, got code={code}, err={err}")


def test_the_saved_urls_complete_the_current_output(scratch: ecr.Scratch, capsys: pytest.CaptureFixture[str]) -> None:
    urls: dict[str, str] = json.loads(scratch.urls.read_text(encoding="utf-8"))
    rest = {name: url for name, url in urls.items() if name != "postgres"}
    saved, current = scratch.root / "saved.json", scratch.root / "current.json"
    arguments = ["--root", str(scratch.root), "urls", "--saved", str(saved), "--current", str(current), *by_inputs(scratch)]

    def joined(kept: dict[str, str] | None, found: dict[str, str]) -> tuple[int, str, str]:
        saved.unlink(missing_ok=True)
        if kept is not None:
            saved.write_text(json.dumps(kept), encoding="utf-8")
        current.write_text(json.dumps({"value": found}), encoding="utf-8")
        code = push_images.main(arguments)
        printed = capsys.readouterr()
        return code, printed.out, printed.err

    for label, kept, found in (
        ("no saved file", None, urls),
        ("a URL that an apply dropped", {"postgres": urls["postgres"]}, rest),
        ("an older URL of the same image", {"redis": urls["redis"].replace(ACCOUNT, OTHER_ACCOUNT)}, urls),
        ("an image that left the list", {"retired": f"{world.REGISTRY}/retired"}, urls),
    ):
        code, out, err = joined(kept, found)
        check(code == 0 and json.loads(out) == urls, f"{label}: {code} {out} {err}")
    abroad = urls["postgres"].replace(ACCOUNT, OTHER_ACCOUNT)
    for label, kept, found, address in (
        ("a saved URL of another image", {"postgres": urls["redis"]}, rest, urls["redis"]),
        ("a current URL of another image", urls, {**urls, "postgres": urls["redis"]}, urls["redis"]),
        ("a saved URL of another account", {"postgres": abroad}, rest, abroad),
    ):
        code, out, err = joined(kept, found)
        named = f"postgres: the repository URL is {address}, expected {urls['postgres']}" in err
        check(code == 1 and not out and named, f"{label} is refused with the expected one: {code} {out} {err}")
    for address in (f"{world.REGISTRY}/retired", abroad):
        code, out, err = joined(urls, {**urls, "retired": address})
        named = f"retired: the repository URL {address} belongs to no image of the list" in err
        check(code == 1 and not out and named, f"a current URL of an image that is not in the list is refused: {code} {out} {err}")
    for label, kept, found, gone in (("one image without a URL", {}, rest, ["postgres"]), ("no URL at all", None, {}, list(urls))):
        code, out, err = joined(kept, found)
        check(code == 1 and not out and f"no repository URL for {', '.join(gone)}:" in err, f"{label} is refused by name: {code} {out} {err}")
        check(err.count("bash scripts/infrastructure/terraform.sh") == 2 * len(gone), f"{label}: two commands per image: {err}")


def test_every_change_of_the_stand_in_world_is_a_stop(tmp_path: Path) -> None:
    """Also a call that fails after its change, as a services apply that never gets stable does, and the removal of the lock that it leaves."""
    scratch = ecr.Scratch(tmp_path.resolve(), ecr.delivered(), ecr.GROUP_NAMES)
    scratch.on_the_key(new=True)
    scratch.set(unstable=True)
    folder = scratch.stand / "stops"
    folder.mkdir()

    def last() -> tuple[str, object]:
        stop = max(folder.iterdir())
        return stop.name.partition(" ")[2], json.loads((stop / "world.json").read_text(encoding="utf-8"))

    code, _ = scratch.back()
    held = scratch.read()
    check(code != 0 and held["lock"] is not None and last() == ("wrapper --services", held), f"the failed services apply is the last stop: {code} {last()[0]}")
    found = ecr.unlock(scratch, "of the way back")
    freed = scratch.read()
    check(all(found.values()) and freed["lock"] is None and last() == ("unlock", freed), f"the removal of the lock is the last stop: {found} {last()[0]}")


def test_the_end_check_compares_every_observed_part(scratch: ecr.Scratch) -> None:
    digests = scratch.on_the_key(new=False)
    postgres, extra = world.repository_of("postgres"), world.repository_of("extra")
    aes = {"encryption": world.AES256, "policy": True}
    kept = scratch.read()
    urls = json.loads((scratch.root / ecr.SAVED).read_text(encoding="utf-8"))
    files = {name: (scratch.root / name).read_text(encoding="utf-8") for name in (push_images.DIGESTS_FILE, ecr.SAVED)}
    without = {part: {name: row for name, row in kept[part].items() if name != postgres} for part in ("repositories", "state")}

    def held() -> list[str]:
        return [label for label, passed in ecr.ends(scratch, world.KEY, digests).items() if not passed]

    # Without a deletion, a run may end with no saved list. After one, it may not.
    check(not held(), f"every end check holds in the state that a finished move leaves: {held()}")
    kept["deleted"] = sorted(kept["repositories"])
    parts: dict[str, list[Any]] = {
        "repositories": [
            {},
            without["repositories"],
            {**kept["repositories"], extra: scratch.repository("postgres", world.KEY)},
            {**kept["repositories"], postgres: scratch.repository("postgres")},
            {**kept["repositories"], postgres: {**scratch.repository("postgres", world.KEY), "policy": False}},
            {**kept["repositories"], postgres: scratch.repository("postgres", world.KEY, digests["redis"])},
        ],
        "state": [{}, without["state"], {**kept["state"], extra: kept["state"][postgres]}, {**kept["state"], postgres: aes}],
        "host": [False],
        "prepared": [0],
        "hold": ["None", json.dumps({"reason": ecr.BACK_REASON})],
        "lock": ["services apply"],
        "jobs": [{}, {**digests, "postgres": digests["redis"]}],
        "services": [{}, {**digests, "postgres": digests["redis"]}],
        "violations": ["postgres"],
    }
    written: dict[str, list[str | None]] = {
        push_images.DIGESTS_FILE: [json.dumps({"image_digests": {**digests, "postgres": digests["redis"]}})],
        ecr.PENDING: [""],
        ecr.SAVED: [
            None,
            "{}",
            json.dumps({name: url for name, url in urls.items() if name != "postgres"}),
            json.dumps({**urls, "postgres": urls["redis"]}),
            json.dumps({**urls, "extra": f"{world.REGISTRY}/{extra}"}),
        ],
    }
    for part, values in parts.items():
        for value in values:
            scratch.save({**kept, part: value})
            check(bool(held()), f"a finished run with another value of {part} is refused: {str(value)[:200]}")
    scratch.save(kept)
    for name, texts in written.items():
        for text in texts:
            (scratch.root / name).unlink(missing_ok=True) if text is None else scratch.write(name, text)
            check(bool(held()), f"a finished run with another {name} is refused: {str(text)[:200]}")
        (scratch.root / name).unlink(missing_ok=True)
        if name in files:
            scratch.write(name, files[name])
    check(not held(), f"every end check holds again: {held()}")
    compared, observed = {*parts, *written}, {*ecr.WRITTEN, *ecr.PERSISTENT, world.COPIES}
    check(not compared & set(ecr.FREE_AT_END), "no compared part is listed as free")
    check(compared | set(ecr.FREE_AT_END) == observed, f"each observed part is compared or free: {sorted(observed ^ (compared | set(ecr.FREE_AT_END)))}")


def test_repush_refuses_swapped_repositories(scratch: ecr.Scratch) -> None:
    urls = json.loads(scratch.urls.read_text())
    scratch.urls.write_text(json.dumps({**urls, "postgres": urls["model_api"], "model_api": urls["postgres"]}), encoding="utf-8")
    code, out, err = scratch.repush(*by_plan(scratch), "--dry-run")
    check(code == 1 and "postgres" in err and "model_api" in err and not out, f"swapped URLs must be refused and both named, got code={code}, err={err}")


def test_repush_refuses_a_repository_of_another_account(scratch: ecr.Scratch) -> None:
    edit_json(scratch.urls, lambda urls: urls.update(redis=urls["redis"].replace(ACCOUNT, OTHER_ACCOUNT)))
    code, _, err = scratch.repush(*by_plan(scratch), "--dry-run")
    check(code == 1 and "redis" in err and OTHER_ACCOUNT in err, f"a URL of another account must be refused, got code={code}, err={err}")


def test_repush_needs_an_identity_source(scratch: ecr.Scratch) -> None:
    edit_json(scratch.urls, lambda urls: urls.update(postgres=f"{world.REGISTRY}/unrelated_repository"))
    code, out, err = scratch.repush("--dry-run")
    check(code != 0 and "--platform-inputs" in err and not out, f"a repush without an identity source must be refused, got code={code}, err={err}")


def test_repush_compares_every_url_with_the_platform_inputs(scratch: ecr.Scratch) -> None:
    identity = by_inputs(scratch)
    generated(scratch, *identity, "--dry-run")
    for unrelated in (f"{world.REGISTRY}/unrelated_repository", scratch.url("postgres").replace(ACCOUNT, OTHER_ACCOUNT)):
        scratch.urls.write_text(json.dumps(json.loads(scratch.urls.read_text(encoding="utf-8")) | {"postgres": unrelated}), encoding="utf-8")
        code, _, err = scratch.repush(*identity, "--dry-run")
        check(code == 1 and scratch.url("postgres") in err, f"{unrelated} must be refused and the expected repository named, got code={code}, err={err}")


@pytest.mark.parametrize(
    ("label", "edit"),
    [
        ("a lone delete", lambda item: item["change"].update(actions=["delete"])),
        ("another key", lambda item: item["change"]["after"].update(encryption_configuration=[{"encryption_type": "KMS", "kms_key": OTHER_KEY}])),
        ("no key", lambda item: item["change"]["after"].update(encryption_configuration=[])),
        ("a module resource", lambda item: item.update(module_address="module.other")),
        ("a deposed object", lambda item: item.update(deposed="00000000")),
        ("a data source", lambda item: item.update(mode="data")),
        ("another image", lambda item: item.update(index="redis")),
    ],
)
def test_repush_refuses_a_plan_that_does_not_create_the_repository_on_the_key(scratch: ecr.Scratch, label: str, edit: Callable[[Any], None]) -> None:
    arguments = by_plan(scratch, "postgres")
    edit_json(scratch.root / "plan.json", lambda plan: edit(plan["resource_changes"][0]))
    code, _, err = scratch.repush(*arguments, "--dry-run")
    check(code == 1 and "postgres" in err, f"a plan with {label} for postgres must be refused, got code={code}, err={err}")


# --- push_images repush: what the printed scripts do ---


def test_a_push_finds_the_expected_digest_under_an_older_tag(scratch: ecr.Scratch) -> None:
    scratch.set_repository("model_api", scratch.repository("model_api", world.KEY))
    code, calls = scratch.sh(generated(scratch, *by_plan(scratch, "model_api")))
    check(code == 0, f"a registry that holds the digest is done: {scratch.output[-400:]}")
    check(not made(calls, "docker build", "docker pull", "docker push"), f"nothing is built, pulled or pushed: {calls}")


def test_a_second_push_run_pushes_nothing(scratch: ecr.Scratch) -> None:
    names = ("model_api", "openmetadata_server")
    empty_on_key(scratch, *names)
    scratch.set(push_changes={"model_api": scratch.digests["model_api"]})
    script = generated(scratch, *by_plan(scratch, *names))
    code, calls = scratch.sh(script)
    check(code == 0 and len(made(calls, "docker push")) == 2, f"the first run pushes both images: {scratch.output[-400:]}")
    code, calls = scratch.sh(script)
    check(code == 0 and not made(calls, "docker push", "docker build"), f"the second run pushes nothing: {code} {calls}")


def test_a_push_checks_the_repository_key_first(scratch: ecr.Scratch) -> None:
    script = generated(scratch, *by_plan(scratch, "postgres"))
    for encryption in (world.AES256, OTHER_KEY):
        scratch.set_repository("postgres", {"encryption": encryption, "policy": True, "images": []})
        code, calls = scratch.sh(script)
        check(code == 1 and "postgres" in scratch.output and not made(calls, "docker push"), f"a repository on {encryption} must refuse the push: {calls}")


def test_a_push_uses_the_proven_copy(scratch: ecr.Scratch) -> None:
    names = ("postgres", "model_api")
    empty_on_key(scratch, *names)
    save_copies(scratch, *names)
    code, calls = scratch.sh(generated(scratch, *by_plan(scratch, *names), "--copy-dir", world.COPIES))
    check(code == 0, f"the push from the copies failed: {scratch.output[-400:]}")
    check(len(made(calls, "docker load")) == len(made(calls, "docker push")) == 2, f"each copy is loaded and pushed once: {calls}")
    check(not made(calls, "docker pull", "docker build"), f"no image is pulled or built: {calls}")
    check(all(held(scratch, name) == [scratch.digests[name]] for name in names), "the registry holds the expected digests")


def test_a_mirror_without_a_copy_is_pulled_by_the_recorded_digest(scratch: ecr.Scratch) -> None:
    empty_on_key(scratch, "postgres")
    code, calls = scratch.sh(generated(scratch, *by_plan(scratch, "postgres")))
    pulls = made(calls, "docker pull")
    check(code == 0 and held(scratch, "postgres") == [scratch.digests["postgres"]], f"the mirror ends on its recorded digest: {scratch.output[-400:]}")
    check(len(pulls) == 1 and scratch.digests["postgres"] in pulls[0] and scratch.pins["postgres"] not in pulls[0], f"never the upstream index: {pulls}")


def test_a_changed_digest_stops_and_the_accepted_one_is_not_pushed_again(scratch: ecr.Scratch) -> None:
    empty_on_key(scratch, "model_api")
    code, _ = scratch.sh(generated(scratch, *by_plan(scratch, "model_api")))
    pushed = held(scratch, "model_api")
    command = f".venv/bin/python -m scripts.infrastructure.push_images record model_api={pushed[0] if pushed else ''}"
    check(code == 1 and len(pushed) == 1 and command in scratch.output, f"the new digest is refused with its record command: {scratch.output[-400:]}")
    check(scratch.start(f"{command}\n") == 0 and scratch.recorded()["model_api"] == pushed[0], f"the printed command records it: {scratch.output}")
    code, calls = scratch.sh(generated(scratch, *by_plan(scratch, "model_api")))
    check(code == 0 and not made(calls, "docker push", "docker build"), f"the retry over the same registry pushes nothing: {code} {calls}")


def test_a_changed_upstream_digest_has_no_record_command(scratch: ecr.Scratch) -> None:
    empty_on_key(scratch, "openmetadata_server")
    scratch.set(push_changes={"openmetadata_server": scratch.digests["redis"]})
    code, _ = scratch.sh(generated(scratch, *by_plan(scratch, "openmetadata_server")))
    check(code == 1 and "openmetadata_server" in scratch.output and " record openmetadata_server=" not in scratch.output, scratch.output[-400:])


# --- The copies: made once, proven before a deletion ---


def save_copies(scratch: ecr.Scratch, *names: str) -> None:
    for name in names:
        scratch.archive(name, scratch.digests[name])


def archive_of(scratch: ecr.Scratch, name: str) -> Path:
    return scratch.copies / f"{name}.{scratch.digests[name][7:19]}.tar"


def rewrite(path: Path, edit: Callable[[dict[str, bytes]], object]) -> None:
    """Write an archive again after ``edit`` changed its files."""
    with tarfile.open(path) as archive:
        files = {member.name: stream.read() for member in archive if (stream := archive.extractfile(member)) is not None}
    edit(files)
    with tarfile.open(path, "w") as archive:
        for name, data in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


def copy_check(scratch: ecr.Scratch, *names: str) -> tuple[int, str]:
    paths = ("--copy-dir", str(scratch.copies), "--expected-digests", str(scratch.root / push_images.DIGESTS_FILE))
    code, _, err = ecr.command(scratch.root, "copy-check", *paths, *(("--only", *names) if names else ()))
    return code, err


def reached(scratch: ecr.Scratch, name: str) -> tuple[str, str, str]:
    """The digests of the attestation, the first child and its first layer of a built image."""
    blobs = scratch.stand / "blobs"
    children = [item["digest"] for item in json.loads((blobs / scratch.digests[name][7:]).read_bytes())["manifests"]]
    return children[1], children[0], json.loads((blobs / children[0][7:]).read_bytes())["layers"][0]["digest"]


def test_a_copy_check_accepts_whole_archives_only(scratch: ecr.Scratch) -> None:
    save_copies(scratch, *ecr.NAMES)
    code, err = copy_check(scratch)
    check(code == 0, f"whole archives pass: {err}")
    attestation, child, layer = reached(scratch, "model_api")
    top = scratch.digests["model_api"]
    path = archive_of(scratch, "model_api")

    def blob(digest: str) -> str:
        return f"blobs/{digest.replace(':', '/')}"

    def other_index(files: dict[str, bytes]) -> None:
        files["index.json"] = files["index.json"].replace(top.encode(), scratch.digests["redis"].encode())

    for label, edit, named in (
        ("a missing layer", lambda files: files.pop(blob(layer)), layer),
        ("a layer with other bytes", lambda files: files.update({blob(layer): b"x" * len(files[blob(layer)])}), layer),
        ("a layer that is cut", lambda files: files.update({blob(layer): files[blob(layer)][:-1]}), layer),
        ("a missing child", lambda files: files.pop(blob(child)), child),
        ("a missing attestation", lambda files: files.pop(blob(attestation)), attestation),
        ("an index of another image", other_index, top),
        ("no index", lambda files: files.pop("index.json"), "index.json"),
        ("another archive form", lambda files: files.pop("oci-layout"), "oci-layout"),
    ):
        save_copies(scratch, "model_api")
        rewrite(path, edit)
        code, err = copy_check(scratch, "model_api")
        check(code == 1 and "model_api" in err and named in err, f"an archive with {label} is refused and named, got code={code}, err={err}")
    path.write_bytes(b"half an archive")
    check(copy_check(scratch, "model_api")[0] == 1, "a file that is no archive is refused")
    path.unlink()
    code, err = copy_check(scratch)
    check(code == 1 and "model_api" in err and "redis" not in err, f"an absent archive is refused and named: {err}")


def test_a_delete_runs_once_after_a_proven_copy(scratch: ecr.Scratch) -> None:
    only = ("--only", "model_api")
    script = generated(scratch, *by_inputs(scratch), *KEYED, "--phase", "delete", "--copy-dir", world.COPIES, *only)
    deleted = "aws ecr delete-repository"
    for label, copies, repository, status, count in (
        ("no copy", False, scratch.repository("model_api"), 1, 0),
        ("a proven copy", True, scratch.repository("model_api"), 0, 1),
        ("a repository on another key", True, scratch.repository("model_api", OTHER_KEY), 0, 1),
        ("a repository on the key", True, scratch.repository("model_api", world.KEY), 0, 0),
        ("no repository", True, None, 0, 0),
        ("an unknown encryption", True, scratch.repository("model_api", "surprise"), 1, 0),
    ):
        if copies:
            save_copies(scratch, "model_api")
        scratch.set_repository("model_api", repository)
        code, calls = scratch.sh(script)
        check(code == status and len(made(calls, deleted)) == count, f"{label}: exit {code} and {len(made(calls, deleted))} deletions, {scratch.output[-300:]}")
    scratch.set_repository("model_api", scratch.repository("model_api"))
    rewrite(archive_of(scratch, "model_api"), lambda files: files.pop(f"blobs/{reached(scratch, 'model_api')[2].replace(':', '/')}"))
    code, calls = scratch.sh(script)
    check(code == 1 and not made(calls, deleted), f"a broken copy deletes nothing: {calls}")
    save_copies(scratch, "model_api")
    scratch.set(fails="describe-repositories")
    code, calls = scratch.sh(script)
    check(code == 1 and not made(calls, deleted), f"a repository that cannot be read is not deleted: {calls}")


def test_a_rollback_delete_takes_only_repositories_that_are_on_a_key(scratch: ecr.Scratch) -> None:
    save_copies(scratch, "postgres", "redis")
    scratch.set_repository("postgres", scratch.repository("postgres", world.KEY))
    arguments = (*by_inputs(scratch), "--phase", "delete", "--copy-dir", world.COPIES, "--only", "postgres", "redis")
    code, calls = scratch.sh(generated(scratch, *arguments))
    found = made(calls, "aws ecr delete-repository")
    check(code == 0 and len(found) == 1 and "postgres" in found[0], f"only the repository on the key is deleted: {scratch.output[-300:]} {found}")


def preserving(scratch: ecr.Scratch, *names: str) -> str:
    only = ("--only", *names) if names else ()
    return generated(scratch, *by_inputs(scratch), "--phase", "preserve", "--copy-dir", world.COPIES, *only)


def test_a_second_preserve_run_pulls_and_saves_nothing(scratch: ecr.Scratch) -> None:
    script = preserving(scratch)
    code, calls = scratch.sh(script)
    pulls = made(calls, "docker pull")
    check(code == 0 and len(made(calls, "docker save")) == len(pulls) == len(ecr.NAMES), f"each image is copied once: {scratch.output[-400:]}")
    check(
        all(any(f"{scratch.url(name)}@{digest}" in call for call in pulls) for name, digest in scratch.digests.items()), "every copy comes from ECR by digest"
    )
    check(copy_check(scratch)[0] == 0 and not list(scratch.copies.glob("*.part")), "every copy is whole")
    code, calls = scratch.sh(script)
    check(code == 0 and not made(calls, "docker pull", "docker save"), f"the second run copies nothing: {calls}")


def test_a_copy_of_an_accepted_digest_is_kept_beside_the_first_one(scratch: ecr.Scratch) -> None:
    check(scratch.sh(preserving(scratch, "model_api"))[0] == 0, f"the first copy is made: {scratch.output[-300:]}")
    first, other = scratch.digests["model_api"], world.make_image(scratch.stand / "blobs", "model_api", "another", True)
    for digest in (other, first):
        scratch.set_repository("model_api", scratch.repository("model_api", digest=other))
        scratch.record({**scratch.digests, "model_api": digest})
        code, calls = scratch.sh(preserving(scratch, "model_api"))
        check(code == 0 and copy_check(scratch, "model_api")[0] == 0, f"the copy of {digest} is whole: {scratch.output[-300:]}")
        check(len(made(calls, "docker save")) == (digest == other), f"only the new digest is saved: {calls}")
    check(sorted(world.copied(scratch.copies, "model_api")) == sorted((first, other)), "both digests have their own archive")


def test_a_preserve_run_needs_the_containerd_image_store(scratch: ecr.Scratch) -> None:
    scratch.set(store=ecr.OVERLAY)
    code, calls = scratch.sh(preserving(scratch))
    check(code == 1 and "containerd" in scratch.output and not made(calls, "docker pull", "docker login"), f"another image store stops the run: {calls}")


def test_a_preserve_run_falls_back_to_the_source_for_a_mirror_only(scratch: ecr.Scratch) -> None:
    script = preserving(scratch, "postgres")
    scratch.set_repository("postgres", scratch.repository("postgres", digest=scratch.digests["redis"]))
    scratch.set(fails="describe-images")
    code, calls = scratch.sh(script)
    check(code == 1 and not made(calls, "docker pull"), f"a registry that cannot be read is no absent image: {calls}")
    scratch.set(fails=None)
    code, calls = scratch.sh(script)
    pulls = made(calls, "docker pull")
    check(code == 0 and len(pulls) == 1 and pulls[0].endswith(f" postgres@{scratch.digests['postgres']}"), f"the source gives the recorded digest: {pulls}")
    scratch.set_repository("model_api", scratch.repository("model_api", digest=scratch.digests["redis"]))
    code, calls = scratch.sh(preserving(scratch, "model_api"))
    check(code == 1 and "model_api" in scratch.output and not made(calls, "docker pull"), f"a built image without its digest stops the run: {calls}")


def pulling(scratch: ecr.Scratch, name: str = "postgres") -> str:
    return generated(scratch, *by_inputs(scratch), "--phase", "pull", "--only", name)


def test_the_pull_proof_removes_every_local_name_first(scratch: ecr.Scratch) -> None:
    script = pulling(scratch)
    digest = scratch.digests["postgres"]
    reference = f"{scratch.url('postgres')}@{digest}"
    names = (reference, f"hai_copy/postgres:{digest[7:19]}", f"{scratch.url('postgres')}:1-arm64-{digest[7:19]}", f"postgres@{digest}")
    for local in (names, ()):
        scratch.set(local=dict.fromkeys(local, digest))
        code, calls = scratch.sh(script)
        removed, pulled = made(calls, "docker image rm"), made(calls, "docker pull")
        check(code == 0 and pulled == [f"docker pull {reference}"], f"the image is pulled once by its digest: {code} {scratch.output[-300:]} {calls}")
        check(sorted(call.split()[-1] for call in removed) == sorted(local), f"each present name is removed: {removed}")
        check(all(calls.index(call) < calls.index(pulled[0]) for call in removed), f"the names go before the pull: {calls}")
    scratch.set_repository("postgres", {"encryption": world.KEY, "policy": True, "images": []})
    check(scratch.sh(script)[0] == 1, "a registry without the digest fails the proof")


def test_the_pull_proof_stops_while_the_local_image_is_left(scratch: ecr.Scratch) -> None:
    script = pulling(scratch)
    digest = scratch.digests["postgres"]
    reference = f"{scratch.url('postgres')}@{digest}"
    for label, state, message in (
        ("a removal that fails", {"local": {reference: digest}, "rm_fails": True}, "unable to delete"),
        ("a name that the script does not know", {"local": {"my_postgres:1": digest}}, digest),
        ("a Docker that does not answer", {"local": {}, "docker_down": True}, "Cannot connect"),
    ):
        scratch.set(**{"rm_fails": False, "docker_down": False, **state})
        code, calls = scratch.sh(script)
        check(code == 1 and message in scratch.output and not made(calls, "docker pull"), f"{label} stops before the pull: {code} {scratch.output[-300:]}")


# --- The account: every printed script and every registry call names it ---


@pytest.mark.parametrize("phase", ["preserve", "delete", "push", "pull"])
def test_a_printed_script_stops_first_in_another_account(scratch: ecr.Scratch, phase: str) -> None:
    save_copies(scratch, "postgres")
    script = generated(scratch, *by_inputs(scratch), "--phase", phase, "--copy-dir", world.COPIES, "--only", "postgres")
    scratch.set(caller=OTHER_ACCOUNT)
    code, calls = scratch.sh(script)
    check(code == 1 and OTHER_ACCOUNT in scratch.output and ACCOUNT in scratch.output, f"both accounts are named: {code} {scratch.output[-300:]}")
    check(len(calls) == 1 and calls[0].startswith("aws sts get-caller-identity"), f"nothing runs after the account check: {calls}")


@pytest.mark.parametrize("phase", ["preserve", "delete", "push", "pull"])
def test_every_registry_call_of_a_printed_script_names_the_account(scratch: ecr.Scratch, phase: str) -> None:
    save_copies(scratch, "postgres")
    scratch.set_repository("postgres", scratch.repository("postgres", world.KEY))
    code, calls = scratch.sh(generated(scratch, *by_inputs(scratch), "--phase", phase, "--copy-dir", world.COPIES, "--only", "postgres"))
    named = [call for call in made(calls, "aws ecr") if "get-login-password" not in call]
    check(code == 0, f"the {phase} script runs: {scratch.output[-300:]}")
    check(all(f"--registry-id {world.ACCOUNT} " in f"{call} " for call in named), f"every registry call names the account: {named}")
    check(all(call.endswith(f" {world.REGISTRY}") for call in made(calls, "docker login")), f"the login names the registry of the account: {calls}")


def test_the_digest_check_names_the_account_of_the_repository(scratch: ecr.Scratch) -> None:
    arguments = f"--repository-urls urls.json --profile {world.PROFILE} --region {world.REGION} --only postgres redis"
    code = scratch.start(f".venv/bin/python -m scripts.infrastructure.image_digest_check {arguments}\n")
    reads = made(scratch.calls(), "aws ecr describe-images")
    check(code == 0 and len(reads) == 2 and all(f"--registry-id {world.ACCOUNT} " in call for call in reads), f"{code} {scratch.output[-300:]} {reads}")


def test_the_way_back_reads_the_real_selection_line_and_lock_name(monkeypatch: pytest.MonkeyPatch) -> None:
    script = ecr.delivered()[ecr.ROLLBACK]
    pattern = re.search(r"grep -Eq '(kept_from_state=[^']+)'", script)
    keyed = {"resources": [{"mode": "managed", "type": "aws_ecr_repository", "name": "image", "instances": [{"attributes": {}}]}]}
    monkeypatch.setattr(platform_renderer, "platform_state", lambda storage: keyed)
    monkeypatch.setattr(platform_renderer, "applied_data_key", lambda storage: KEY)
    for blocks, given, applied in (([{"kms_key": KEY}], [], True), ([{"kms_key": ""}], [], False), ([], ["registry"], False)):
        keyed["resources"][0]["instances"] = [{"attributes": {"encryption_configuration": blocks}}]
        line = platform_renderer.kept_platform_services({}, given, [], None)[1]
        check(pattern is not None and bool(re.search(pattern[1], line)) == applied, f"the script reads {line} as applied={applied}")
    name = services_apply.lock_parameter_name(world.PROJECT)
    check(name == world.LOCK_NAME and "/${PROJECT}/services_apply_lock" in script, f"the printed deletion names the lock {name}")


@pytest.mark.parametrize("place", ["document", ecr.SCRIPT, ecr.ROLLBACK])
def test_the_move_holds_first_and_restores_the_host_before_the_services_apply(place: str) -> None:
    if place == "document":
        text = (REPO_ROOT / "docs/terraform_state_migration.md").read_text(encoding="utf-8").split("\n### Amazon ECR\n", 1)[1].split("\n### ", 1)[0]
    else:
        text = "\n".join(line for line in ecr.delivered()[place].splitlines() if not line.startswith("#"))
    wrapper = "bash scripts/infrastructure/terraform.sh"
    services = f"{wrapper} --services apply"
    orders = (("services_apply hold", "host_session stop"), (f"{wrapper} --jobs apply", services), ("set-desired-capacity", services))
    for first, second in orders:
        check(first in text and second in text, f"the {place} names {first} and {second}")
        check(text.index(first) < text.index(second), f"the {place} runs {first} before {second}")
