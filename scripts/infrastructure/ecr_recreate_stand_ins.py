"""Stand-in aws, docker, terraform, wrapper and project commands for the move of the ECR repositories to the project key. Never contacts AWS or Docker.

``ecr_recreate_cases`` puts small scripts with these names into a scratch repository root and runs the printed ``push_images repush`` scripts and the owner
script there. The world is one JSON file (``ECR_STAND_IN_WORLD``): the repositories with their encryption, lifecycle policy and images, the local image
store, the source registries, the host, the hold and the lock. The blobs are real files named by their SHA-256, so an archive that ``docker save`` writes is
a real OCI layout. The rules of the real services that the move relies on are kept: tags are immutable, a deletion takes the images with it, Terraform cannot
replace a repository that holds images, a service is stable only when the host runs and ECR holds its digest, and a pull needs the exact digest. A
rebuild never gives the digest of an earlier build. The Terraform state is kept apart from the cloud: a repository that is deleted outside Terraform stays in
it until the next apply, and the services on the key come from it through the real ``platform_selection``. ECR answers only a call that names the account and
the repository.

``break`` names one step: its command does its work and then exits 1, so the script stops right after it. While the folder ``stops`` exists, every single change
is kept there as the state that a script killed right after it leaves behind: the world and the files under ``KEPT``.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import shlex
import shutil
import sys
import tarfile
from pathlib import Path
from typing import Any

PROJECT, ENVIRONMENT, REGION, ACCOUNT = "example_project", "dev", "us-west-2", "111111111111"
PROFILE = f"{PROJECT}_{ENVIRONMENT}"
LOCK_NAME = f"/{PROJECT}/services_apply_lock"
REGISTRY = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com"
KEY = f"arn:aws:kms:{REGION}:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
AES256 = "AES256"
RECORD, IMAGES, COPIES = "infra/services/images.auto.tfvars.json", "infra/services/images.json", "plans/ecr_kms/copies"
KEPT = (RECORD, "plans")
MANIFEST, INDEX = "application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json"
ENCRYPTION_QUERY = "repositories[0].encryptionConfiguration | [encryptionType || '', kmsKey || ''] | join(' ', @)"
World = dict[str, Any]


class Stop(Exception):
    """The command fails: its message goes to standard error."""


def repository_of(name: str) -> str:
    return f"{PROJECT}_{name}_{ENVIRONMENT}"


def image_of(repository: str) -> str:
    return repository.removeprefix(f"{PROJECT}_").removesuffix(f"_{ENVIRONMENT}")


PASSED: list[str] = []


def after(world: World, step: str) -> None:
    """The point right after ``step`` did its work: its state is kept, and the planned break stops the script here, once."""
    PASSED.append(json.dumps(world))
    keep_stop(world, step)
    if world["break"] == step:
        world["break"] = None
        raise Stop(f"the stand-in stops after {step}")


def keep_stop(world: World, step: str) -> None:
    stops = Path(os.environ["ECR_STAND_IN_WORLD"]).parent / "stops"
    if not stops.is_dir():
        return
    folder = stops / f"{len(list(stops.iterdir())):03d} {step}"
    folder.mkdir()
    (folder / "world.json").write_text(json.dumps(world))
    for name in KEPT:
        if Path(name).is_dir():
            shutil.copytree(name, folder / name)
        elif Path(name).exists():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(name, folder / name)


def file_change(arguments: list[str], world: World) -> str:
    """``cp``, ``mv``, ``rm`` or ``touch`` changed one file: its state is kept when the script reads that file again."""
    path = arguments[-1].removeprefix(f"{Path.cwd()}/")
    if path.startswith(("plans/ecr_kms/", "infra/services/")) and not path.endswith(".part"):
        after(world, f"{arguments[0]} {Path(path).name if not path.endswith('.tar') else Path(path).name.partition('.')[0]}")
    return ""


def one(arguments: list[str], option: str) -> str:
    if option not in arguments or arguments.index(option) + 1 == len(arguments):
        raise Stop(f"{option} needs one value")
    return arguments[arguments.index(option) + 1]


def put_blob(folder: Path, data: bytes, kind: str) -> dict[str, Any]:
    """Store the bytes under their digest and return the descriptor that names them."""
    digest = hashlib.sha256(data).hexdigest()
    folder.mkdir(parents=True, exist_ok=True)
    (folder / digest).write_bytes(data)
    return {"mediaType": kind, "digest": f"sha256:{digest}", "size": len(data)}


def make_image(folder: Path, name: str, variant: str, indexed: bool) -> str:
    """The digest of a synthetic arm64 image: one manifest, or for a built image an index of its manifest and an attestation."""

    def manifest(text: str) -> dict[str, Any]:
        config = put_blob(folder, json.dumps({"architecture": "arm64", "os": "linux", "name": text}).encode(), "application/vnd.oci.image.config.v1+json")
        layer = put_blob(folder, f"layer of {text}".encode(), "application/vnd.oci.image.layer.v1.tar+gzip")
        document = {"schemaVersion": 2, "mediaType": MANIFEST, "config": config, "layers": [layer]}
        return put_blob(folder, json.dumps(document).encode(), MANIFEST)

    top = manifest(f"{name} {variant}")
    if indexed:
        children = [top, manifest(f"{name} {variant} attestation")]
        top = put_blob(folder, json.dumps({"schemaVersion": 2, "mediaType": INDEX, "manifests": children}).encode(), INDEX)
    return str(top["digest"])


def children_of(document: dict[str, Any]) -> list[dict[str, Any]]:
    return document["manifests"] if "manifests" in document else [document["config"], *document["layers"]]


def write_archive(path: Path, folder: Path, digest: str, reference: str) -> None:
    """The OCI layout that ``docker save`` writes for one reference: ``oci-layout``, ``index.json`` and every blob that the digest reaches."""
    blobs: dict[str, bytes] = {}

    def walk(found: str, document: bool) -> None:
        blobs[found] = (folder / found.removeprefix("sha256:")).read_bytes()
        if document:
            for child in children_of(json.loads(blobs[found])):
                walk(child["digest"], child["mediaType"] in (MANIFEST, INDEX))

    walk(digest, True)
    kind = json.loads(blobs[digest])["mediaType"]
    top = {"mediaType": kind, "digest": digest, "size": len(blobs[digest]), "annotations": {"io.containerd.image.name": f"docker.io/{reference}"}}
    files = {
        "oci-layout": b'{"imageLayoutVersion": "1.0.0"}',
        "index.json": json.dumps({"schemaVersion": 2, "mediaType": INDEX, "manifests": [top]}).encode(),
        **{f"blobs/{found.replace(':', '/')}": data for found, data in blobs.items()},
    }
    with tarfile.open(path, "w") as archive:
        for name, data in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


def proven_copy(name: str) -> bool:
    """Whether an archive of an image names its recorded digest, read apart from the code under test."""
    return json.loads(Path(RECORD).read_text())["image_digests"][name] in copied(Path(COPIES), name)


def copied(folder: Path, name: str) -> list[str]:
    """The digests that the archives of an image name."""
    found = []
    for path in sorted(folder.glob(f"{name}.*tar")):
        with tarfile.open(path) as archive:
            member = archive.extractfile("index.json")
            found += [str(item["digest"]) for item in json.load(member)["manifests"]] if member is not None else []
    return found


def ecr(command: str, arguments: list[str], world: World) -> str:
    repositories = world["repositories"]
    if command == "get-login-password":
        return "stand-in-token\n"
    if one(arguments, "--registry-id") != ACCOUNT or world["caller"] != ACCOUNT:
        raise Stop("An error occurred (AccessDeniedException): the call is not for the registry of this account")
    if command == "describe-repositories" and "--repository-names" not in arguments:
        raise Stop("An error occurred (AccessDeniedException): not authorized to perform ecr:DescribeRepositories on repository/*")
    name = one(arguments, "--repository-names" if command == "describe-repositories" else "--repository-name")
    if name not in repositories:
        raise Stop(f"An error occurred (RepositoryNotFoundException): The repository with name '{name}' does not exist")
    row = repositories[name]
    if command == "describe-repositories":
        if one(arguments, "--query") != ENCRYPTION_QUERY:
            raise Stop("the stand-in aws does not know this query")
        return f"{AES256} \n" if row["encryption"] == AES256 else f"KMS {row['encryption']}\n"
    if command == "describe-images":
        if "--image-ids" not in arguments:
            return f"{1000 * len(row['images'])}\n"
        kind, _, value = one(arguments, "--image-ids").partition("=")
        found = [item for item in row["images"] if item["digest" if kind == "imageDigest" else "tag"] == value]
        if not found:
            raise Stop("An error occurred (ImageNotFoundException): The image does not exist within the repository")
        digest = str(found[0]["digest"])
        return (digest if "--query" in arguments else json.dumps({"imageDetails": [{"imageDigest": digest}]})) + "\n"
    if command == "delete-repository":
        if "--force" not in arguments:
            raise Stop("RepositoryNotEmptyException")
        if not proven_copy(image_of(name)):
            world["violations"].append(f"{name} was deleted without a copy")
        world["deleted"].append(name)
        del repositories[name]
        after(world, f"delete_{image_of(name)}")
        return "{}\n"
    raise Stop(f"the stand-in aws does not know ecr {command}")


def aws(arguments: list[str], world: World) -> str:
    if one(arguments, "--region") != REGION or one(arguments, "--profile") != PROFILE:
        raise Stop("wrong profile or region")
    if arguments[0] == "ecr":
        return ecr(arguments[1], arguments, world)
    if arguments[:2] == ["sts", "get-caller-identity"] and one(arguments, "--query") == "Account":
        return f"{world['caller']}\n"
    if arguments[:2] == ["ssm", "delete-parameter"] and one(arguments, "--name") == LOCK_NAME:
        world["lock"] = None
        after(world, "unlock")
        return ""
    group = f"{PROJECT}_host_{ENVIRONMENT}"
    if arguments[:2] == ["autoscaling", "describe-auto-scaling-groups"] and one(arguments, "--auto-scaling-group-names") == group:
        return "1\ti-0123456789abcdef0\n" if world["host"] else "0\tNone\n"
    if arguments[:2] == ["autoscaling", "set-desired-capacity"] and one(arguments, "--auto-scaling-group-name") == group:
        world["host"] = one(arguments, "--desired-capacity") == "1"
        after(world, "capacity")
        return ""
    raise Stop(f"the stand-in aws does not know {arguments[:2]}")


def pulled(reference: str, world: World) -> str:
    """The digest that a pull by digest gets, or a failure when the registry does not hold it."""
    source, _, digest = reference.rpartition("@")
    host, _, repository = source.partition("/")
    if host == REGISTRY:
        held = [item["digest"] for item in world["repositories"].get(repository, {"images": []})["images"]]
    else:
        held = world["sources"].get(source, [])
    if digest not in held:
        raise Stop(f"{reference}: not found")
    return digest


def pushed(target: str, world: World) -> None:
    location, _, tag = target.rpartition(":")
    host, _, name = location.partition("/")
    if host != REGISTRY or name not in world["repositories"]:
        raise Stop(f"name unknown: the repository {name} does not exist in the registry")
    images = world["repositories"][name]["images"]
    if any(item["tag"] == tag for item in images):
        raise Stop(f"tag invalid: the image tag {tag} already exists and cannot be overwritten because the repository is immutable")
    images.append({"digest": world["push_changes"].get(image_of(name), world["local"][target]), "tag": tag})
    if world["loses"] and "search" in name:
        world["repositories"][repository_of(world["loses"])]["images"] = []
    after(world, f"push_{image_of(name)}")


def docker(arguments: list[str], world: World) -> str:
    local, blobs = world["local"], Path(os.environ["ECR_STAND_IN_WORLD"]).parent / "blobs"
    command = arguments[0]
    if command == "info":
        return f"[[driver-type {world['store']}]]\n"
    if command == "login":
        sys.stdin.read()
        return "Login Succeeded\n"
    if command == "pull":
        local[arguments[-1]] = pulled(arguments[-1], world)
        after(world, "pull")
        return ""
    if command == "tag":
        local[arguments[2]] = local[arguments[1]]
        after(world, "tag")
        return ""
    if command == "push":
        pushed(arguments[1], world)
        return ""
    if command == "save":
        path = Path(one(arguments, "-o"))
        if world["break"] == "save_halfway":
            path.write_bytes(b"half an archive")
        else:
            write_archive(path, blobs, local[arguments[-1]], arguments[-1])
        after(world, "save_halfway")
        after(world, "save")
        return ""
    if command == "load":
        with tarfile.open(one(arguments, "-i")) as archive:
            member = archive.extractfile("index.json")
            for item in json.load(member)["manifests"] if member else []:
                local[item["annotations"]["io.containerd.image.name"].removeprefix("docker.io/")] = item["digest"]
        after(world, "load")
        return ""
    if command == "build":
        tag = one(arguments, "--tag")
        world["builds"] += 1
        local[tag] = make_image(blobs, tag, f"rebuild {world['builds']}", True)
        after(world, "build")
        return ""
    if arguments[:2] == ["image", "rm"]:
        if any(reference not in local for reference in arguments[2:]):
            raise Stop("Error response from daemon: No such image")
        if world["rm_fails"]:
            raise Stop("Error response from daemon: conflict: unable to delete the image, it is used by a container")
        for reference in arguments[2:]:
            del local[reference]
            after(world, "untag")
        return ""
    if arguments[:2] == ["image", "inspect"]:
        if world["docker_down"]:
            raise Stop("Cannot connect to the Docker daemon")
        if arguments[-1] in local.values():
            return arguments[-1] + "\n"
        if arguments[-1] not in local:
            raise Stop("Error response from daemon: No such image")
        return local[arguments[-1]] + "\n" if one(arguments, "--format") == "{{.Id}}" else "linux/arm64\n"
    if command == "run":
        Path(one(arguments, "--cidfile")).write_text(hashlib.sha256(one(arguments, "--name").encode()).hexdigest())
        checks = [image.get("entry_check", {}) for image in json.loads(Path(IMAGES).read_text())["images"].values()]
        program = one(arguments, "--entrypoint")
        return next((check["expect"] for check in checks if check.get("program") == program), "ok") + "\n"
    if arguments[:2] == ["container", "inspect"]:
        raise Stop("Error response from daemon: No such container")
    raise Stop(f"the stand-in docker does not know {arguments[:2]}")


def terraform(arguments: list[str], world: World) -> str:
    directory, *rest = arguments
    if directory == "-chdir=infra" and rest == ["output", "-raw", "data_key_arn"]:
        return KEY
    if directory == "-chdir=infra/platform" and rest == ["output", "-json", "ecr_repository_urls"]:
        return json.dumps({image_of(name): f"{REGISTRY}/{name}" for name in world["state"]}) + "\n"
    if directory == "-chdir=infra/platform" and rest[:2] == ["show", "-json"]:
        return json.dumps(plan_document(json.loads(Path(rest[2]).read_text()))) + "\n"
    raise Stop(f"the stand-in terraform does not know {rest}")


def plan_document(plan: World) -> World:
    """The parts of ``terraform show -json`` that the plan identity reader uses."""
    identity = {"project_name": PROJECT, "environment": ENVIRONMENT, "expected_account_id": ACCOUNT, "aws_region": REGION}
    block = [{"encryption_type": "KMS", "kms_key": KEY}] if plan["keyed"] else []
    changes = []
    for name in plan["images"]:
        created = ["aws_ecr_repository", name] in plan["changes"]
        change = {"actions": ["create" if created else "no-op"], "after": {"name": repository_of(name), "encryption_configuration": block}}
        item = {"address": f'aws_ecr_repository.image["{name}"]', "mode": "managed", "type": "aws_ecr_repository", "name": "image", "index": name}
        changes.append({**item, "change": change})
    return {"variables": {name: {"value": value} for name, value in identity.items()}, "resource_changes": changes}


def targeted(world: World, targets: list[str]) -> list[str]:
    return [name for name in world["images"] if not targets or f'-target=aws_ecr_repository.image["{name}"]' in targets]


def platform_changes(world: World, keyed: bool, targets: list[str]) -> list[list[str]]:
    """What the platform plan creates after its refresh: a repository and a lifecycle policy that the cloud or the state lacks. A repository on the other
    encryption would be replaced, and its deletion fails while it holds images."""
    changes = []
    for name in targeted(world, targets):
        repository = world["repositories"].get(repository_of(name)) and world["state"].get(repository_of(name))
        if repository and repository["encryption"] != (KEY if keyed else AES256):
            raise Stop(f"Error: ECR Repository ({repository_of(name)}) not empty, consider using force_delete")
        if not repository:
            changes.append(["aws_ecr_repository", name])
        if not repository or not repository["policy"]:
            changes.append(["aws_ecr_lifecycle_policy", name])
    return changes


def apply_platform(world: World, plan: World) -> None:
    """An apply writes the refreshed state first and then each thing that it created, so a stopped apply keeps what it did."""
    repositories, state = world["repositories"], world["state"]
    for name in [repository_of(name) for name in plan["images"]]:
        if name not in repositories:
            state.pop(name, None)
    for kind, name in plan["changes"]:
        repository = repository_of(name)
        if kind == "aws_ecr_repository":
            if repository in repositories:
                raise Stop(f"RepositoryAlreadyExistsException: {repository}")
            encryption = KEY if plan["keyed"] else AES256
            repositories[repository] = {"encryption": encryption, "policy": False, "images": []}
            state[repository] = {"encryption": encryption, "policy": False}
            after(world, f"apply_repository_{name}")
        else:
            repositories[repository]["policy"] = state[repository]["policy"] = True
            after(world, f"apply_policy_{name}")


def selection(world: World, given: list[str], dropped: list[str]) -> tuple[list[str], str]:
    """The services on the key by the wrapper's own rule over the state, and the line that names them."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from scripts.infrastructure.render_platform_config import ConfigurationError, platform_selection

    applied = ["registry"] if any(row["encryption"] == KEY for row in world["state"].values()) else []
    try:
        selected = platform_selection(given, dropped, applied)
    except ConfigurationError as refused:
        raise Stop(str(refused)) from None
    parts = {"data_key_services": selected, "kept_from_state": sorted(set(applied) - set(dropped)), "given": given, "dropped": dropped}
    return selected, " ".join(f"{name}={','.join(services) or 'none'}" for name, services in parts.items())


def stack_changes(world: World, stack: str) -> list[list[str]]:
    """The task definitions of the jobs or services stack whose digest is not the recorded one."""
    recorded = json.loads(Path(RECORD).read_text())["image_digests"]
    return [["aws_ecs_task_definition", name] for name in world["images"] if world[stack][name] != recorded[name]]


def wrapper(arguments: list[str], world: World) -> str:
    action = next(index for index, word in enumerate(arguments) if word in ("plan", "apply"))
    options, rest = arguments[:action], arguments[action + 1 :]
    stack = options[0].removeprefix("--")
    given, dropped = options[1:] == ["--data-key-service", "registry"], options[1:] == ["--drop-data-key-service", "registry"]
    if stack not in ("platform", "jobs", "services") or (options[1:] and not (stack == "platform" and (given or dropped))):
        raise Stop(f"the renderer refuses the options {options}")
    keyed = stack == "platform" and "registry" in selection(world, ["registry"] * given, ["registry"] * dropped)[0]
    if arguments[action] == "plan":
        path, targets = Path(rest[rest.index("-out") + 1]), [word for word in rest if word.startswith("-target=")]
        if not path.is_absolute():
            raise Stop("the saved plan needs an absolute path")
        changes = platform_changes(world, keyed, targets) if stack == "platform" else stack_changes(world, stack)
        saved = {"options": options, "keyed": keyed, "targets": targets, "images": targeted(world, targets), "changes": changes}
        path.write_text(json.dumps(saved))
        after(world, f"plan_{'canary' if targets else stack}")
        return "".join(f'  # {kind}.image["{name}"] will be created\n' for kind, name in changes) + ("Plan: changes.\n" if changes else "No changes.\n")
    plan = json.loads(Path(rest[0]).read_text())
    now = platform_changes(world, keyed, plan["targets"]) if stack == "platform" else stack_changes(world, stack)
    if len(rest) != 1 or plan["options"] != options or plan["changes"] != now:
        raise Stop("the saved plan is stale or was made with other options")
    if stack == "platform":
        apply_platform(world, plan)
    elif stack == "jobs":
        world["jobs"].update(json.loads(Path(RECORD).read_text())["image_digests"])
    else:
        apply_services(world, Path(rest[0]).name)
    after(world, f"apply_{'canary' if plan['targets'] else stack}")
    return "Apply complete! Resources: changed.\n"


def missing_images(world: World) -> list[str]:
    """The services whose registered digest ECR does not hold."""
    held = {image_of(name): [item["digest"] for item in row["images"]] for name, row in world["repositories"].items()}
    return [name for name in world["images"] if world["services"][name] not in held.get(name, [])]


def apply_services(world: World, plan: str) -> None:
    """The lock, the hold, the apply and the settlement of the real wrapper. A host that is off never settles, and the hold and the lock stay."""
    if world["lock"]:
        raise Stop("The apply lock was not taken, so the services apply did not start.")
    world["lock"], world["hold"] = "example-host:4242:20261112T000000Z:0123abcd", hold_of(f"terraform.sh --services apply {plan}")
    world["services"].update(json.loads(Path(RECORD).read_text())["image_digests"])
    if not world["host"] or missing_images(world) or world["unstable"]:
        raise Stop("the services did not reach steady state within 1200 s. The launch hold stays set")
    world["lock"], world["hold"] = None, "clear"


def hold_of(reason: str) -> str:
    return json.dumps({"state": "held", "by": "services_apply", "at": "2026-12-22T00:00:00Z", "reason": reason})


def services_apply(arguments: list[str], world: World) -> str:
    if arguments == ["status"]:
        return f"launch hold: {world['hold']}\napply lock: {world['lock']}\n"
    if arguments[:2] == ["hold", "--reason"] and len(arguments) == 3:
        world["hold"] = hold_of(arguments[2])
        after(world, "hold")
        return "launch hold: set\n"
    if arguments[:2] == ["resolve", "--statement"] and len(arguments) == 3 and arguments[2].strip():
        if world["lock"] or not world["host"] or missing_images(world):
            raise Stop("the services are not stable yet. The launch hold stays set")
        world["hold"] = "clear"
        after(world, "resolve")
        return "launch hold: cleared by the owner\n"
    raise Stop(f"the stand-in services_apply does not know {arguments}")


def host_session(arguments: list[str], world: World) -> str:
    """``stop`` turns the host off before it can fail, as the real command does when its final database dump fails."""
    if arguments == ["status"]:
        return json.dumps({"active_container_instances": int(world["host"]), "desired_capacity": int(world["host"])}, indent=2, sort_keys=True) + "\n"
    if arguments == ["stop"]:
        world["host"], world["prepared"] = False, 0
        after(world, "stop")
        return "host_off_verified\n"
    if arguments not in (["start"], ["refresh"]) or (arguments == ["refresh"] and not world["host"]):
        raise Stop("host_session refuses")
    if missing_images(world) or world["unstable"]:
        raise Stop(f"CannotPullContainerError: {missing_images(world)}")
    world["host"] = True
    world["prepared"] += 1
    after(world, arguments[0])
    return "services_stable\n"


def python_module(arguments: list[str], world: World) -> str:
    module, rest = arguments[1].rpartition(".")[2], arguments[2:]
    settings = {"aws_profile": PROFILE, "aws_region": REGION, "project_name": PROJECT, "environment": ENVIRONMENT}
    if module == "project_setting":
        return settings[rest[0]] + "\n"
    if module == "lock_env" and rest == ["images"]:
        return ""
    if module == "render_platform_config" and rest == ["--stack", "platform"]:
        inputs = {**settings, "expected_account_id": ACCOUNT}
        Path("infra/platform/deployment.auto.tfvars.json").write_text(json.dumps(inputs))
        return ""
    if module == "render_platform_config" and rest == ["--stack", "platform", "--keep-applied-data-key-services"]:
        return f"event=platform_configuration {selection(world, [], [])[1]}\n"
    if module in ("services_apply", "host_session"):
        return {"services_apply": services_apply, "host_session": host_session}[module](rest, world)
    raise Stop(f"the stand-in Python does not know {arguments}")


def answer() -> int:
    """Read what the owner script prints, keep it in ``output.txt`` and type the answer that each question asks for: the quoted words of a confirmation (or
    ``no`` when the world refuses them) and a statement."""
    folder = Path(os.environ["ECR_STAND_IN_WORLD"]).parent
    refused = json.loads((folder / "world.json").read_text())["answers"] == "no"
    text = ""
    with (folder / "output.txt").open("w", encoding="utf-8") as log:
        while part := os.read(0, 65536).decode(errors="replace"):
            log.write(part)
            text = (text + part)[-4000:]
            if text.endswith(" to continue: "):
                reply = "no" if refused else text.rpartition('Type "')[2].partition('"')[0]
            elif text.endswith("What you checked: "):
                reply = "every service is stable and pulled its image"
            else:
                continue
            text = ""
            os.write(1, f"{reply}\n".encode())
    return 0


TOOLS = {"file": file_change, "aws": aws, "docker": docker, "terraform": terraform, "wrapper": wrapper, "python": python_module}


def main() -> int:
    tool, arguments = sys.argv[1], sys.argv[2:]
    if tool == "answer":
        return answer()
    path = Path(os.environ["ECR_STAND_IN_WORLD"])
    call = shlex.join(arguments if tool == "log" else [tool, *arguments])
    if tool != "file":
        with (path.parent / "calls.log").open("a", encoding="utf-8") as log:
            log.write(f"{call}\n")
    if tool == "log":
        return 0
    before = path.read_text()
    world = json.loads(before)
    try:
        if world["fails"] and re.search(world["fails"], call):
            raise Stop("An error occurred (ThrottlingException): Rate exceeded")
        output, code = TOOLS[tool](arguments, world), 0
    except Stop as stopped:
        output, code = "", 1
        sys.stderr.write(f"{stopped}\n")
    if json.dumps(world) != before:
        # A call that changed the world and failed, or that has no step of its own, is a stop too.
        if [json.dumps(world)] != PASSED[-1:]:
            keep_stop(world, f"{tool} {arguments[0]}")
        path.write_text(json.dumps(world))
    sys.stdout.write(output)
    return code


if __name__ == "__main__":
    sys.exit(main())
