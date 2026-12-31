"""Offline cases for the OpenMetadata image mirror and the drift image of ``push_images``; no real registry, AWS service or Docker is contacted.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.push_images_cases``. ``scripts/infrastructure/run_push_images_e2e.py`` runs
them and keeps the report. The cases call the command line of ``push_images`` (``check``, ``plan`` and ``record``) on a scratch copy of the two image
files, and the list and plan functions on the real image list. The upstream digests below are the linux/arm64 entries of the selected releases that the
owner read from the Docker Hub registry on Nov 3 2026; they are the oracle for the pins in ``infra/services/images.json``.

The command line of ``push_images`` starts no program (the ``no_program`` case watches for one). Two cases do start local programs: ``plan_execution`` and
``registry_file`` run the printed plan and small scripts with ``sh`` or ``bash`` in a scratch folder, against stand-in ``aws`` and ``docker`` commands
(``push_images_fake_cloud.py``, run with the Python interpreter in isolated mode). Their PATH holds only the stand-ins, ``/usr/bin`` and ``/bin``, so no real
``aws`` or ``docker`` can run.
"""

from __future__ import annotations

import ast
import contextlib
import copy
import io
import json
import re
import shutil
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any, NamedTuple
from unittest import mock

from scripts.infrastructure import push_images
from scripts.infrastructure import push_images_fake_cloud as fake_cloud
from scripts.process import run_command
from scripts.quality import dockerfile_layouts, lock_env

REPO_ROOT = Path(__file__).resolve().parents[2]
UPSTREAM = {
    "openmetadata_server": "sha256:010d63887c5b428d877a84e7edd65a152894145e0bb0a90aabf334cd70815a0c",
    "openmetadata_ingestion": "sha256:cd28c0b1f64b9c3581badf996f7fef6ffea3918754d588095b2f04a8c9f3dca4",
    "openmetadata_search": "sha256:6836708871685e272ad9042285e1c680790fe4315b047279ad16f761da2f4b70",
}
METADATA_KEY = {"openmetadata_server": "server", "openmetadata_ingestion": "ingestion", "openmetadata_search": "search"}
UPSTREAM_NAME = {
    "openmetadata_server": "docker.io/openmetadata/server",
    "openmetadata_ingestion": "docker.io/openmetadata/ingestion",
    "openmetadata_search": "docker.io/opensearchproject/opensearch",
}
RELEASE = {"openmetadata_server": "2.0.7", "openmetadata_ingestion": "2.0.7", "openmetadata_search": "3.3.2"}
ACCOUNT = str(2 * 10**11 + 7)
OTHER = "sha256:" + "ab" * 32
UNRESOLVED = "TO_RESOLVE: owner reads the linux/arm64 digest and pushes; image pushes need the owner"
SERVICES_FILE = "infra/services/images.json"
METADATA_FILE = "config/metadata/images.json"
DIGEST_FILE = "infra/services/images.auto.tfvars.json"

Case = Callable[[], dict[str, bool]]


def unresolve(path: Path) -> None:
    """Start the copied metadata image file with its three OpenMetadata digests unread, as the cases expect, whatever digests the repository has recorded."""
    document = json.loads(path.read_text(encoding="utf-8"))
    for key in METADATA_KEY.values():
        document["images"][key]["digest"] = UNRESOLVED
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")


def scratch_root(directory: Path) -> Path:
    """A scratch repository root: links to everything in the repository except the folders of the two image files, which hold copies, and its own ``.env``.

    The ``.env`` holds only the Docker ID of ``LOGIN``, so a plan that builds an image finds its login.

    The metadata copy starts with the three OpenMetadata digests unresolved, as before the owner records them, whatever the repository file holds.

    The check reads build contexts and local pins through the root, so the links keep it valid. Only the two copies and the variable file are written.
    """
    for entry in REPO_ROOT.iterdir():
        # Never link .env: a case that writes one in the scratch root would write through the link into the real file.
        if entry.name not in ("infra", "config", ".git", ".env"):
            (directory / entry.name).symlink_to(entry)
    for top, copied in (("infra", "services"), ("config", "metadata")):
        (directory / top).mkdir()
        for entry in (REPO_ROOT / top).iterdir():
            if entry.name != copied:
                (directory / top / entry.name).symlink_to(entry)
        (directory / top / copied).mkdir()
        for entry in (REPO_ROOT / top / copied).iterdir():
            if entry.name == "images.json":
                shutil.copy(entry, directory / top / copied / entry.name)
                if top == "config":
                    unresolve(directory / top / copied / entry.name)
            elif entry.name != "images.auto.tfvars.json":
                (directory / top / copied / entry.name).symlink_to(entry)
    metadata = directory / METADATA_FILE
    document = json.loads(metadata.read_text(encoding="utf-8"))
    for key in METADATA_KEY.values():
        document["images"][key]["digest"] = "TO_RESOLVE: owner reads the linux/arm64 digest and pushes; image pushes need the owner"
    metadata.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    (directory / ".env").write_text(f"DHI_USERNAME={LOGIN.docker_id}\n", encoding="utf-8")
    return directory


def said(result: tuple[int, str, str]) -> str:
    """Everything a command line printed, standard output and standard error."""
    return result[1] + result[2]


def run(root: Path, *arguments: str) -> tuple[int, str, str]:
    """One command line of ``push_images`` on a scratch root: the exit code, the standard output and the standard error."""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = push_images.main(["--root", str(root), *arguments])
        except SystemExit as stop:
            code = int(stop.code) if isinstance(stop.code, int) else 1
    return code, out.getvalue(), err.getvalue()


def read(root: Path, relative: str) -> Any:
    """A JSON file of the scratch root, or ``None`` when it does not exist."""
    path = root / relative
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def digests_of(root: Path) -> dict[str, str]:
    """The digests of the services variable file, or an empty map."""
    return dict((read(root, DIGEST_FILE) or {}).get("image_digests", {}))


def metadata_digests(root: Path) -> dict[str, str]:
    """The ``digest`` field of the server, ingestion and search images of the scratch metadata image file."""
    images = read(root, METADATA_FILE)["images"]
    return {name: images[key]["digest"] for name, key in METADATA_KEY.items()}


def assignments(digests: dict[str, str]) -> list[str]:
    return [f"{name}={digest}" for name, digest in digests.items()]


def repository_urls(directory: Path) -> Path:
    """A repository URL file for every image of the list, in the plain object form."""
    config = push_images.load_config(REPO_ROOT / SERVICES_FILE)
    path = directory / "urls.json"
    path.write_text(json.dumps({name: f"{ACCOUNT}.dkr.ecr.us-west-2.amazonaws.com/example_project_{name}_dev" for name in config["images"]}), encoding="utf-8")
    return path


def real_config() -> dict[str, Any]:
    return push_images.load_config(REPO_ROOT / SERVICES_FILE)


def list_pins() -> dict[str, bool]:
    """The list holds the three images as mirrors of the selected upstream arm64 digests, and the database image stays out."""
    config = real_config()
    images = config["images"]
    metadata = json.loads((REPO_ROOT / METADATA_FILE).read_text(encoding="utf-8"))["images"]
    pins = {
        name: str(images.get(name, {}).get("source")) == f"{UPSTREAM_NAME[name]}@{UPSTREAM[name]}" and images.get(name, {}).get("kind") == "mirror"
        for name in UPSTREAM
    }
    return {
        "the list is valid with the three images": push_images.check(config) == [],
        "each image is a mirror of its selected upstream release pinned by the linux/arm64 digest": all(pins.values()),
        "each tag follows the release": all(images.get(name, {}).get("tag") == f"{RELEASE[name]}-arm64" for name in UPSTREAM),
        "each image names its entry of the metadata image file, whose upstream and release match": all(
            images.get(name, {}).get("metadata_image") == key and metadata[key]["upstream"] == UPSTREAM_NAME[name] and metadata[key]["release"] == RELEASE[name]
            for name, key in METADATA_KEY.items()
        ),
        "the database image is not in the list": not any("database" in name for name in images),
    }


def list_refusals() -> dict[str, bool]:
    """A pin that is not the selected digest, a missing entry, a build, an unpinned source or another upstream name is refused with the cause."""
    base = real_config()

    def problems(mutate: Callable[[dict[str, Any]], None]) -> str:
        config = copy.deepcopy(base)
        mutate(config["images"])
        return "\n".join(push_images.check(config))

    def unpinned(images: dict[str, Any]) -> None:
        images["openmetadata_server"]["source"] = "docker.io/openmetadata/server:2.0.7"

    def other_name(images: dict[str, Any]) -> None:
        images["openmetadata_ingestion"]["source"] = "docker.io/someone/ingestion@" + UPSTREAM["openmetadata_ingestion"]

    def wrong_tag(images: dict[str, Any]) -> None:
        images["openmetadata_search"]["tag"] = "latest"

    def as_build(images: dict[str, Any]) -> None:
        images["openmetadata_server"] = {"kind": "build", "context": ".", "local_tag": "x", "tag": "x", "arm64": "x", "runs_as": "x"}

    def no_link(images: dict[str, Any]) -> None:
        del images["openmetadata_search"]["metadata_image"]

    def no_check(images: dict[str, Any]) -> None:
        del images["openmetadata_server"]["read_back"]

    def removed(images: dict[str, Any]) -> None:
        del images["openmetadata_ingestion"]

    return {
        "an unpinned source is refused": "openmetadata_server" in problems(unpinned) and "not pinned by digest" in problems(unpinned),
        "a source from another upstream name is refused": "openmetadata_ingestion" in problems(other_name) and "upstream" in problems(other_name),
        "a tag that is not the release is refused": "openmetadata_search" in problems(wrong_tag) and "tag" in problems(wrong_tag),
        "a build instead of a mirror is refused": "openmetadata_server" in problems(as_build) and "mirror" in problems(as_build),
        "a missing metadata link is refused": "openmetadata_search" in problems(no_link) and "metadata_image" in problems(no_link),
        "a missing digest read-back is refused": "openmetadata_server" in problems(no_check) and "read_back" in problems(no_check),
        "a removed image is refused": "openmetadata_ingestion" in problems(removed),
    }


def repository_groups() -> dict[str, bool]:
    """Every image names its repository group; a missing or unknown group is refused, and the real groups are the ones the platform stack gates."""
    base = real_config()
    images = base["images"]

    def problems(mutate: Callable[[dict[str, Any]], None]) -> str:
        config = copy.deepcopy(base)
        mutate(config["images"])
        return "\n".join(push_images.check(config))

    def missing(images: dict[str, Any]) -> None:
        del images["postgres"]["repository_group"]

    def unknown(images: dict[str, Any]) -> None:
        images["postgres"]["repository_group"] = "base"

    def wrong_type(images: dict[str, Any]) -> None:
        images["postgres"]["repository_group"] = ["always"]

    def regrouped(images: dict[str, Any]) -> None:
        images["postgres"]["repository_group"] = "monitoring"

    def groups(group: str) -> set[str]:
        return {name for name, image in images.items() if image.get("repository_group") == group}

    return {
        "the list is valid with a group on every image": push_images.check(base) == [],
        "the monitoring group is the seven monitoring images": groups("monitoring")
        == {"prometheus", "grafana", "statsd_exporter", "pushgateway", "redis_exporter", "postgres_exporter", "node_exporter"},
        "the serving group is the model API and the page": groups("serving") == {"model_api", "streamlit"},
        "every other image is in the always group": {name for name in images if name not in groups("monitoring") | groups("serving")} == groups("always"),
        "a missing group is refused with the image name": "postgres" in problems(missing) and "repository_group is required" in problems(missing),
        "an unknown group is refused with the allowed values": "postgres" in problems(unknown) and "always, monitoring, serving" in problems(unknown),
        "a group that is not a string is refused": "postgres" in problems(wrong_type) and "repository_group" in problems(wrong_type),
        "a regrouped image still passes the list check, so the platform tests own the group contents": "postgres" not in problems(regrouped),
    }


def plan_lines() -> dict[str, bool]:
    """The plan mirrors each image by its digest, skips one that ECR holds with that digest and reads the digest back."""
    config = real_config()
    with tempfile.TemporaryDirectory(prefix="push_images_plan_") as directory:
        urls = push_images.repository_urls(repository_urls(Path(directory)))
    lines = push_images.plan(config, urls, "example_profile", "us-west-2", list(UPSTREAM))
    text = "\n".join(lines)
    return {
        "each image is pulled for linux/arm64 by its upstream digest": all(
            f"docker pull --platform linux/arm64 {UPSTREAM_NAME[n]}@{UPSTREAM[n]}" in text for n in UPSTREAM
        ),
        "the pull and push run only when ECR does not hold the digest": all(
            any(f"imageDigest={UPSTREAM[n]}" in line and "||" in line and "docker pull" in line for line in lines) for n in UPSTREAM
        ),
        "the ECR digest is read back and compared with the upstream digest": all(
            any(f"= {UPSTREAM[n]}" in line and "exit 1" in line for line in lines) for n in UPSTREAM
        ),
        "no image is pulled by a tag alone": not any(line.startswith("docker pull") and "@sha256:" not in line for line in lines),
        "the plan names the record command with the three names": "push_images record" in text and all(f"{n}=sha256:<DIGEST>" in text for n in UPSTREAM),
        "the database image is not planned": "database" not in text,
    }


def drift_image() -> dict[str, bool]:
    """The drift task's own image is a build of ``services/drift`` that the plan accepts by name, beside the training and feature store images it also runs."""
    config = real_config()
    images = config["images"]
    drift = images.get("drift", {})
    with tempfile.TemporaryDirectory(prefix="push_images_drift_") as directory:
        urls = push_images.repository_urls(repository_urls(Path(directory)))
    try:
        lines = push_images.plan(config, urls, "example_profile", "us-west-2", ["drift"], LOGIN)
    except push_images.ImagesError:
        lines = []
    text = "\n".join(lines)
    return {
        "the list is valid with the drift image": push_images.check(config) == [],
        "the drift image builds the drift context and its Dockerfile": drift.get("kind") == "build"
        and drift.get("context") == "services/drift"
        and "dockerfile" not in drift,
        "the drift image builds with the hai context, which holds the step program its Dockerfile copies": drift.get("build_contexts")
        == {"hai": "services/hai"},
        "the drift tags follow the Evidently release of the lock": drift.get("local_tag") == "hai-drift:evidently0.7.23"
        and drift.get("tag") == "evidently0.7.23-arm64",
        "the requirement file the lock writes for the drift group is in that context": lock_env.IMAGE_FILES["drift"]
        == {"requirements.txt": "services/drift/requirements.txt"},
        "every image the drift task runs is in the list": all(images.get(name, {}).get("kind") == "build" for name in ("training", "feature_store", "drift")),
        "the plan for the drift image alone writes the requirement files and builds it for linux/arm64": (
            "scripts.quality.lock_env images" in text
            and "docker build --platform linux/arm64 --tag hai-drift:evidently0.7.23 --build-context hai=services/hai services/drift" in text
        ),
        "the plan names the drift record command": "push_images record drift=sha256:<DIGEST>" in text,
    }


LOGIN = push_images.DhiLogin(docker_id="exampleowner", credential_id="dhi_token")
OTHER_LOGIN = push_images.DhiLogin(docker_id="otherowner", credential_id="team/docker_read_token")
# A name may start with a dash: the bootstrap accepts it, so the plan names it in the --secret-id=<name> form, which the AWS CLI never reads as an option.
DASH_LOGIN = push_images.DhiLogin(docker_id="exampleowner", credential_id="-dhi_token")


def dhi_sign_in() -> dict[str, bool]:
    """Every build pulls hardened bases from dhi.io, which refuses an anonymous pull: each plan that builds an image signs in to it before the first build.

    The token is read from its Secrets Manager secret by the configured name and goes in on standard input; the Docker ID is the .env setting.
    """
    config = real_config()
    images = config["images"]
    builds = [name for name, image in images.items() if image["kind"] == "build"]
    with tempfile.TemporaryDirectory(prefix="push_images_dhi_") as directory:
        urls = push_images.repository_urls(repository_urls(Path(directory)))

    def plan_lines(only: list[str], login: push_images.DhiLogin | None = LOGIN) -> list[str]:
        return push_images.plan(config, urls, "example_profile", "us-west-2", only, login)

    def sign_ins(only: list[str], login: push_images.DhiLogin | None = LOGIN) -> list[int]:
        return [number for number, line in enumerate(plan_lines(only, login)) if "docker login dhi.io" in line and not line.startswith("#")]

    def first_build(only: list[str]) -> int:
        return next(number for number, line in enumerate(plan_lines(only)) if line.startswith("docker build "))

    def sign_in_lines(only: list[str], login: push_images.DhiLogin = LOGIN) -> list[str]:
        lines = plan_lines(only, login)
        return [lines[number] for number in sign_ins(only, login)]

    def read(name: str) -> str:
        return f"aws secretsmanager get-secret-value --profile example_profile --region us-west-2 --secret-id={name} --query SecretString --output text"

    def reads_the_login(only: list[str], login: push_images.DhiLogin) -> bool:
        """The token is read from its secret by the configured name and goes in on standard input; the Docker ID is the setting; the plan holds no value."""
        expected = f"{read(login.credential_id)} | docker login dhi.io --username {login.docker_id} --password-stdin"
        return all(line.split("   #")[0] == expected for line in sign_in_lines(only, login))

    def credential_free(only: list[str]) -> bool:
        return all(not re.search(r"--password(?!-stdin)|\s-p\s|dckr_pat", line) for line in sign_in_lines(only))

    def refuses_without_a_login() -> bool:
        try:
            push_images.plan(config, urls, "example_profile", "us-west-2", [builds[0]], None)
        except push_images.ImagesError as error:
            return "external_secrets" in str(error)
        return False

    def cli(env_text: str | None, *only: str, command: str = "plan") -> tuple[int, str]:
        with tempfile.TemporaryDirectory(prefix="push_images_dhi_cli_") as directory:
            root = scratch_root(Path(directory))
            (root / ".env").unlink()
            if env_text is not None:
                (root / ".env").write_text(env_text, encoding="utf-8")
            result = run(
                root,
                command,
                "--repository-urls",
                str(repository_urls(Path(directory))),
                "--profile",
                "example_profile",
                "--region",
                "us-west-2",
                "--only",
                *only,
            )
        return result[0], said(result)

    set_login = cli(f"DHI_USERNAME={OTHER_LOGIN.docker_id}\nDHI_TOKEN_SECRET_NAME={OTHER_LOGIN.credential_id}\n", builds[0])
    default_name = cli(f"DHI_USERNAME={LOGIN.docker_id}\n", builds[0])
    no_username = cli("PROJECT_NAME=example_project\n", builds[0])
    long_name = cli(f"DHI_USERNAME={LOGIN.docker_id}\nDHI_TOKEN_SECRET_NAME={'t' * 61}\n", builds[0])
    limit_name = cli(f"DHI_USERNAME={LOGIN.docker_id}\nDHI_TOKEN_SECRET_NAME={'t' * 60}\n", builds[0])
    no_file = cli(None, builds[0])
    mirrors_only = cli(None, *UPSTREAM)
    # The five names are checked together, after the defaults: the token's setting alone does not show that it names the secret of another setting.
    colliding = {
        "DHI_TOKEN_SECRET_NAME": "DHI_TOKEN_SECRET_NAME=bls_api_key\n",
        "BLS_SECRET_NAME": "BLS_SECRET_NAME=dhi_token\n",
        "JEV_SECRET_NAME": "DHI_TOKEN_SECRET_NAME=team/one\nJEV_SECRET_NAME=team/one\n",
    }
    collided = {
        (command, key): cli(f"DHI_USERNAME={LOGIN.docker_id}\n{settings}", "analytics", command=command)
        for command in ("plan", "require")
        for key, settings in colliding.items()
    }
    compose = (REPO_ROOT / "docker-compose.yaml").read_text(encoding="utf-8")
    header = compose.split("\nservices:\n", maxsplit=1)[0]
    return {
        "the list has image builds and mirrors, so both kinds of plan are covered": bool(builds)
        and any(image["kind"] == "mirror" for image in images.values()),
        "each build image alone has one dhi.io sign-in, before its first build": all(
            len(sign_ins([name])) == 1 and sign_ins([name])[0] < first_build([name]) for name in builds
        ),
        "the plan of every image has one dhi.io sign-in, before the first build": len(sign_ins([])) == 1 and sign_ins([])[0] < first_build([]),
        "the sign-in carries no credential": all(credential_free([name]) for name in builds),
        "the sign-in reads the token from its Secrets Manager secret by the configured name, on standard input, with the Docker ID from the setting": all(
            reads_the_login([name], login) for name in builds for login in (LOGIN, OTHER_LOGIN)
        )
        and reads_the_login([], OTHER_LOGIN),
        "a secret name with a leading dash is the value of --secret-id= and never an argument of its own": all(
            reads_the_login([name], DASH_LOGIN) and all(" -dhi_token " not in line for line in sign_in_lines([name], DASH_LOGIN)) for name in builds
        ),
        "no sign-in reads a parameter": all("ssm" not in line for name in builds for line in sign_in_lines([name])),
        "a plan that builds an image without a login is refused and names the bootstrap step": refuses_without_a_login(),
        "the command line takes the Docker ID and the token's secret name from .env": set_login[0] == 0
        and f"--secret-id={OTHER_LOGIN.credential_id} " in set_login[1]
        and f"--username {OTHER_LOGIN.docker_id} " in set_login[1],
        "an unset secret name in .env is the committed default name of the IAM variable": default_name[0] == 0
        and f"--secret-id={LOGIN.credential_id} " in default_name[1],
        "a missing Docker ID setting or a missing .env stops the plan and names the bootstrap step": all(
            code != 0 and "external_secrets" in text and "docker login" not in text for code, text in (no_username, no_file)
        ),
        "a token secret name of 61 characters stops the plan and names the setting; one of 60 is used": long_name[0] != 0
        and "DHI_TOKEN_SECRET_NAME" in long_name[1]
        and "docker login" not in long_name[1]
        and limit_name[0] == 0
        and f"--secret-id={'t' * 60} " in limit_name[1],
        "plan refuses names that collide after the defaults, names the setting and prints no sign-in": all(
            code != 0 and key in text and "same secret" in text and "docker login" not in text and "get-secret-value" not in text
            for (command, key), (code, text) in collided.items()
            if command == "plan"
        ),
        "require refuses names that collide after the defaults, names the setting and prints no sign-in": all(
            code != 0 and key in text and "same secret" in text and "docker login" not in text and "get-secret-value" not in text
            for (command, key), (code, text) in collided.items()
            if command == "require"
        ),
        "a plan of mirrors only has no dhi.io sign-in and needs no .env": sign_ins(list(UPSTREAM), None) == [] and mirrors_only[0] == 0,
        "the local Compose file tells the reader to run the plan's dhi.io sign-in before a build": "push_images" in header
        and "dhi_token" in header
        and "external_secrets" in header
        and "Parameter Store" not in header,
    }


STEP_PROGRAM_IMAGES = ("analytics", "quality", "feature_store", "training", "drift")
STEP_PROGRAM_COPY = re.compile(r"^COPY --from=hai (?:--chmod=\d+ )?task_step\.py /opt/hai/task_step\.py$", re.MULTILINE)
STAGE_FETCH_IMAGES = ("analytics", "spark")
STAGE_FETCH_COPY = re.compile(r"^COPY --from=hai (?:--chmod=\d+ )?stage_fetch\.py /opt/hai/stage_fetch\.py$", re.MULTILINE)


def step_program_images() -> dict[str, bool]:
    """Every image that runs a job task through the step program holds it, so no task reads it from the code archive that a retry reuses."""
    config = real_config()
    images = config["images"]
    host = (REPO_ROOT / "infra/jobs/host.tf").read_text(encoding="utf-8")
    dockerfiles = {name: (REPO_ROOT / images[name]["context"] / "Dockerfile").read_text(encoding="utf-8") for name in STEP_PROGRAM_IMAGES}
    fetchers = {name: (REPO_ROOT / images[name]["context"] / "Dockerfile").read_text(encoding="utf-8") for name in STAGE_FETCH_IMAGES}
    return {
        "the stack runs the step program from the path every image holds": re.search(r'task_step_path\s*=\s*"/opt/hai/task_step\.py"', host) is not None,
        "the program is the file of the hai context": (REPO_ROOT / "services/hai/task_step.py").is_file(),
        "each image builds with the hai context": all(images[name].get("build_contexts", {}).get("hai") == "services/hai" for name in STEP_PROGRAM_IMAGES),
        "each Dockerfile copies the program from that context to the path": all(STEP_PROGRAM_COPY.search(text) for text in dockerfiles.values()),
        "each entry check reads the file in the built image": all(
            "/opt/hai/task_step.py" in images[name]["entry_check"]["files"] for name in STEP_PROGRAM_IMAGES
        ),
        "the stack runs the fetch program from the path the publisher and Spark images hold": re.search(
            r'stage_fetch_path\s*=\s*"/opt/hai/stage_fetch\.py"', host
        )
        is not None,
        "the fetch program is the file of the hai context": (REPO_ROOT / "services/hai/stage_fetch.py").is_file(),
        "each fetch image builds with the hai context and copies the program from it to the path": all(
            images[name].get("build_contexts", {}).get("hai") == "services/hai" and STAGE_FETCH_COPY.search(fetchers[name]) for name in STAGE_FETCH_IMAGES
        ),
        "each fetch image's entry check reads the program in the built image": all(
            "/opt/hai/stage_fetch.py" in images[name]["entry_check"]["files"] for name in STAGE_FETCH_IMAGES
        ),
    }


# Every image that holds the step program or the deadline entrypoint holds the helper that starts the step as a child subreaper
# (services/hai/subreaper_exec.go), built in the image's pinned golang stage with the flags of deadline_run.
HELPER_IMAGES = (*STEP_PROGRAM_IMAGES, "spark", "airflow", "polaris_admin")
HELPER_SOURCE_COPY = re.compile(r"^COPY --from=hai subreaper_exec\.go /src/subreaper_exec\.go$", re.MULTILINE)
HELPER_BUILD = re.compile(r'CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /subreaper_exec subreaper_exec\.go$', re.MULTILINE)
HELPER_COPY = re.compile(r"^COPY --from=\w+ --chmod=0755 /subreaper_exec /opt/hai/subreaper_exec$", re.MULTILINE)
HELPER_ENTRY = re.compile(r'task_step_entry\s*=\s*\["/opt/hai/subreaper_exec", "python", "-I", local\.task_step_path\]')


def subreaper_helper_images() -> dict[str, bool]:
    """The step program starts as a child subreaper wherever it runs: each task definition starts it through the helper, and each image that holds the step
    or the deadline entrypoint builds the helper from the hai context, copies it to /opt/hai/subreaper_exec and checks for it in the built image."""
    config = real_config()
    images = config["images"]
    host = (REPO_ROOT / "infra/jobs/host.tf").read_text(encoding="utf-8")
    dockerfiles = {name: (REPO_ROOT / images[name]["context"] / "Dockerfile").read_text(encoding="utf-8") for name in HELPER_IMAGES}
    return {
        "the stack starts the step program through the helper": HELPER_ENTRY.search(host) is not None,
        "the helper is the file of the hai context": (REPO_ROOT / "services/hai/subreaper_exec.go").is_file(),
        "each image builds with the hai context": all(images[name].get("build_contexts", {}).get("hai") == "services/hai" for name in HELPER_IMAGES),
        "each Dockerfile builds the helper from that context and copies it to the path": all(
            HELPER_SOURCE_COPY.search(text) and HELPER_BUILD.search(text) and HELPER_COPY.search(text) for text in dockerfiles.values()
        ),
        "each entry check that reads files reads the helper in the built image": all(
            "/opt/hai/subreaper_exec" in images[name]["entry_check"].get("files", ["/opt/hai/subreaper_exec"]) for name in HELPER_IMAGES
        ),
    }


PUBLISHER_ENTRY = (
    "scripts.acquisition.publisher_run",
    "scripts.acquisition.redownload",
    "scripts.acquisition.stored_mirror",
    "scripts.acquisition.collect_mmd_api",
)
PACKAGE_OF = {"dotenv": "python-dotenv"}  # Import names that differ from their package names.
PUBLISHER_LOCK = "services/analytics/requirements.publisher.txt"


def module_file(name: str) -> Path | None:
    base = REPO_ROOT.joinpath(*name.split("."))
    return next((candidate for candidate in (base.with_suffix(".py"), base / "__init__.py") if candidate.is_file()), None)


def publisher_imports() -> set[str]:
    """The top-level third-party packages the publisher task imports: the closure of ``publisher_run``, the redownload harness and every plan contract
    module the harness loads by name, read from the source with lazy imports included."""
    harness = (REPO_ROOT / "scripts/acquisition/redownload.py").read_text(encoding="utf-8")
    pending = [*PUBLISHER_ENTRY, *[f"scripts.acquisition.{name}" for name in re.findall(r'"(\w+_contract)"', harness)]]
    seen: set[str] = set()
    found: set[str] = set()
    while pending:
        name = pending.pop()
        source = module_file(name)
        if name in seen or source is None:
            continue
        seen.add(name)
        for node in ast.walk(ast.parse(source.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module, *[f"{node.module}.{alias.name}" for alias in node.names]]
            else:
                continue
            for imported in names:
                top = imported.split(".")[0]
                if top in ("orchestration", "scripts"):
                    pending.append(imported)
                elif top not in sys.stdlib_module_names:
                    found.add(top)
    return found


def lock_pins(text: str) -> dict[str, str]:
    """The ``name`` to ``version`` of each pinned requirement of an exported or hand-kept requirements text, with canonical names."""
    return {lock_env.normalize(name): version for name, version in re.findall(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)", text, re.M)}


def publisher_analytics_image() -> dict[str, bool]:
    """The analytics image the publisher task runs is built with its publisher packages: the plan passes the build argument, the hashed file exists and
    agrees with uv.lock, and every package the publisher imports comes from the analytics group or that file."""
    config = real_config()
    analytics = config["images"].get("analytics", {})
    with tempfile.TemporaryDirectory(prefix="push_images_publisher_") as directory:
        urls = push_images.repository_urls(repository_urls(Path(directory)))
    try:
        lines = push_images.plan(config, urls, "example_profile", "us-west-2", ["analytics"], LOGIN)
    except push_images.ImagesError:
        lines = []
    builds = [line for line in lines if line.startswith("docker build ")]
    lock_file = REPO_ROOT / PUBLISHER_LOCK
    text = lock_file.read_text(encoding="utf-8") if lock_file.is_file() else ""
    requirement_lines = [line for line in text.splitlines() if re.match(r"^[A-Za-z0-9]", line)]
    group_pins = lock_pins(lock_env.export("analytics"))
    pinned = lock_pins(text)
    lock_blocks = {block for group in lock_env.groups() for _, block in lock_env.blocks(lock_env.export(group))}
    in_lock = all(block in lock_blocks for _, block in lock_env.blocks(text))
    overlap = pinned.keys() & group_pins.keys()
    covered = {lock_env.normalize(PACKAGE_OF.get(name, name)) for name in publisher_imports()} <= set(group_pins) | set(pinned)
    return {
        "the analytics image of the list carries the publisher build argument": dict(analytics.get("build_args", {})) == {"PUBLISHER_DEPENDENCIES": "1"},
        "the analytics build line of the plan passes it": len(builds) == 1
        and "--build-arg PUBLISHER_DEPENDENCIES=1" in builds[0]
        and builds[0].endswith(" services/analytics"),
        "the hashed publisher file exists next to the Dockerfile": bool(requirement_lines),
        "every pin of it carries a hash and installs without a source build": bool(requirement_lines)
        and all("--hash=sha256:" in block for _, block in lock_env.blocks(text))
        and not re.search(r"^(-e|git\+|https?:)", text, re.M),
        "every pin of it, with its hashes, is exactly what some group of uv.lock records": bool(pinned) and in_lock,
        "a package it shares with the analytics group has the same version": all(pinned[name] == group_pins[name] for name in overlap),
        "it names the packages of requirements.publisher.in": {"boto3", "botocore", "defusedxml", "python-dotenv"} <= set(pinned),
        "every third-party package the publisher imports is in the analytics group or that file": covered,
    }


def synthesize(folder: Path, entry: dict[str, Any] | None, absent: Sequence[str], unreadable: Sequence[str]) -> None:
    """The files of a stand-in image: ``entry_root`` holds each module and file of the entry check, except the absent ones, and closes the unreadable ones.

    A form of the entry check that runs a program instead (``program``, ``arguments``, ``expect``) has no files; the stand-in prints its ``expect`` text.
    """
    root = folder / "entry_root"
    root.mkdir()
    entry = entry or {}
    (folder / "entry_output").write_text(str(entry.get("expect", "ok")) + "\n", encoding="utf-8")
    targets: dict[str, Path] = {}
    for module in entry.get("modules", []):
        parts = module.split(".")
        for depth in range(1, len(parts)):
            (root.joinpath(*parts[:depth])).mkdir(exist_ok=True)
            (root.joinpath(*parts[:depth]) / "__init__.py").touch()
        targets[f"module:{module}"] = root.joinpath(*parts).with_suffix(".py")
    for name in entry.get("files", []):
        targets[f"file:{name}"] = root / name.lstrip("/")
    for label, target in targets.items():
        if label in absent:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("synthetic\n", encoding="utf-8")
        if label in unreadable:
            target.chmod(0)


@contextlib.contextmanager
def sandbox(
    images: list[dict[str, str]],
    pushed_digest: str,
    platform: str = "linux/arm64",
    run: str = "ok",
    entry: dict[str, Any] | None = None,
    absent: Sequence[str] = (),
    unreadable: Sequence[str] = (),
) -> Iterator[tuple[Path, dict[str, str]]]:
    """A scratch folder with the stand-in ``aws`` and ``docker`` first on a PATH that holds only ``/usr/bin`` and ``/bin`` besides, a registry, image files."""
    with tempfile.TemporaryDirectory(prefix="push_images_shell_") as directory:
        folder = Path(directory)
        bin_directory = folder / "bin"
        bin_directory.mkdir()
        for command in ("aws", "docker"):
            shim = bin_directory / command
            shim.write_text(f'#!/bin/sh\nexec "{sys.executable}" -I "{Path(fake_cloud.__file__).resolve()}" {command} "$@"\n', encoding="utf-8")
            shim.chmod(0o755)
        (folder / "ecr.json").write_text(json.dumps(images), encoding="utf-8")
        synthesize(folder, entry, absent, unreadable)
        environment = {
            "PATH": f"{bin_directory}:/usr/bin:/bin",
            "PUSH_IMAGES_FAKE_STATE": str(folder),
            "PUSH_IMAGES_FAKE_DIGEST": pushed_digest,
            "PUSH_IMAGES_FAKE_PLATFORM": platform,
            "PUSH_IMAGES_FAKE_RUN": run,
        }
        yield folder, environment


class PlanRun(NamedTuple):
    """The result of a printed plan run as shell: the first three fields are the exit code, the commands the stand-in saw and the registry afterwards."""

    code: int
    commands: list[str]
    registry: list[dict[str, str]]
    containers: list[str]
    seconds: float
    errors: str
    ids: list[str]
    created: list[str]
    foreign: list[str]


@contextlib.contextmanager
def patched(name: str, value: object) -> Iterator[None]:
    """Replace a setting of ``push_images`` while a plan is printed."""
    previous = getattr(push_images, name)
    setattr(push_images, name, value)
    try:
        yield
    finally:
        setattr(push_images, name, previous)


def run_plan(
    images: list[dict[str, str]],
    pushed_digest: str,
    name: str = "openmetadata_server",
    platform: str = "linux/arm64",
    run: str = "ok",
    *,
    config: dict[str, Any] | None = None,
    errexit: bool = True,
    absent: Sequence[str] = (),
    unreadable: Sequence[str] = (),
    deadline: int | None = None,
) -> PlanRun:
    """Run the printed plan of one image as shell against the fake registry: the exit code, the commands the stand-in saw and the registry afterwards.

    ``errexit`` is the ``-e`` option of the caller's shell: on by default, and off in the cases that prove that the plan does not rely on it.
    The line that writes the requirement files from the lock is left out: it needs the repository, and the plan runs in a scratch folder."""
    config = config or real_config()
    with sandbox(images, pushed_digest, platform, run, config["images"][name].get("entry_check"), absent, unreadable) as (folder, environment):
        urls = push_images.repository_urls(repository_urls(folder))
        with patched("ENTRY_DEADLINE_SECONDS", deadline or push_images.ENTRY_DEADLINE_SECONDS):
            lines = [line for line in push_images.plan(config, urls, "example_profile", "us-west-2", [name], LOGIN) if "scripts.quality.lock_env" not in line]
        (folder / "plan.sh").write_text("\n".join(lines) + "\n", encoding="utf-8")
        started = time.monotonic()
        if errexit:
            result = run_command("sh", ["-e", "plan.sh"], cwd=folder, env=environment, timeout=60)
        else:
            result = run_command("sh", ["plan.sh"], cwd=folder, env=environment, timeout=60)
        seconds = time.monotonic() - started
        commands = (folder / "commands.log").read_text(encoding="utf-8").splitlines()
        registry = json.loads((folder / "ecr.json").read_text(encoding="utf-8"))
        live = sorted((folder / "containers").iterdir()) if (folder / "containers").exists() else []
        left = sorted(item.read_text(encoding="utf-8").strip() for item in live)
        created, foreign = (sorted((folder / name).read_text(encoding="utf-8").split()) if (folder / name).exists() else [] for name in ("created", "foreign"))
    return PlanRun(result.returncode, commands, registry, left, seconds, result.stderr, [item.name for item in live], created, foreign)


def held(name: str, tag: str, digest: str | None = None) -> dict[str, str]:
    """An image of the fake registry in the repository of ``name``."""
    return {"repository": f"example_project_{name}_dev", "tag": tag, "digest": digest or UPSTREAM[name]}


def plan_execution() -> dict[str, bool]:
    """The printed plan runs as shell against a fake registry: a held image is skipped, a push is verified and a differing digest stops."""
    name = "openmetadata_server"
    pinned = UPSTREAM[name]
    same_tag = f"2.0.7-arm64-{pinned.removeprefix('sha256:')[:12]}"
    held_same = run_plan([held(name, same_tag)], pinned)
    held_other = run_plan([held(name, "2.0.7-hand-pushed")], pinned)
    empty = run_plan([], pinned)
    differs = run_plan([], OTHER)
    wrong_held = run_plan([held(name, same_tag, OTHER)], pinned)
    wrong_platform = run_plan([], pinned, platform="linux/amd64")

    def docker_ran(commands: list[str], word: str) -> bool:
        return any(line.startswith(f"docker {word}") for line in commands)

    def tag_lookups(commands: list[str]) -> list[str]:
        return [line for line in commands if "imageTag=" in line]

    return {
        "an image held under the synthesized tag is skipped and verified": held_same[0] == 0
        and not docker_ran(held_same[1], "pull")
        and not docker_ran(held_same[1], "push"),
        "an image held under another tag is skipped and verified": held_other[0] == 0
        and not docker_ran(held_other[1], "pull")
        and not docker_ran(held_other[1], "push"),
        "an image that ECR does not hold is pulled and pushed once, then verified": empty[0] == 0
        and sum(line.startswith("docker pull") for line in empty[1]) == 1
        and sum(line.startswith("docker push") for line in empty[1]) == 1
        and len(empty[2]) == 1,
        "a push that lands under a different digest stops with the digest message": differs[0] == 1 and docker_ran(differs[1], "push"),
        "a registry that holds only other digests is not taken for a match": wrong_held[0] == 1 and docker_ran(wrong_held[1], "push"),
        "an image that is not linux/arm64 is not pushed": wrong_platform[0] != 0 and not docker_ran(wrong_platform[1], "push") and wrong_platform[2] == [],
        "no verification reads an image by tag": not any(tag_lookups(result[1]) for result in (held_same, held_other, empty, differs, wrong_held)),
    }


def fingerprint(path: Path) -> tuple[int, int, bytes]:
    """The inode, the modification time in nanoseconds and the bytes of a file: any rewrite, even with the same content, changes the first two."""
    status = path.stat()
    return status.st_ino, status.st_mtime_ns, path.read_bytes()


READ_ONLY = """aws ecr get-login-password --profile p --region r | docker login --username AWS --password-stdin registry.example
aws ecr describe-images --profile p --region r --repository-name {repository} --image-ids imageDigest={digest} >/dev/null
aws ecr describe-images --profile p --region r --repository-name {repository} --image-ids imageTag=absent >/dev/null 2>&1 || true
docker pull --platform linux/arm64 {source}
docker tag {source} registry.example/{repository}:t
docker image inspect --format x {source} >/dev/null
"""
STRESS = """pids=""
for attempt in $(seq 1 {count}); do
  (aws ecr get-login-password --profile p --region r | docker login --username AWS --password-stdin registry.example) &
  pids="$pids $!"
  (aws ecr describe-images --profile p --region r --repository-name {repository} --image-ids imageDigest={digest} >/dev/null) &
  pids="$pids $!"
done
status=0
for pid in $pids; do
  wait "$pid" || status=1
done
exit $status
"""
STRESS_COUNT = 20


def registry_file() -> dict[str, bool]:
    """The stand-in rewrites the registry file only for a successful push, and then by rename; concurrent logins and lookups never see a partial file."""
    name = "openmetadata_server"
    values = {"repository": f"example_project_{name}_dev", "digest": UPSTREAM[name], "source": f"{UPSTREAM_NAME[name]}@{UPSTREAM[name]}"}
    with sandbox([held(name, "kept")], UPSTREAM[name]) as (folder, environment):
        registry = folder / "ecr.json"
        before = fingerprint(registry)
        (folder / "reads.sh").write_text(READ_ONLY.format(**values), encoding="utf-8")
        reads = run_command("bash", ["-e", "-o", "pipefail", "reads.sh"], cwd=folder, env=environment, timeout=60)
        after_reads = fingerprint(registry)
        (folder / "stress.sh").write_text(STRESS.format(count=STRESS_COUNT, **values), encoding="utf-8")
        stress = run_command("bash", ["-e", "-o", "pipefail", "stress.sh"], cwd=folder, env=environment, timeout=120)
        after_stress = fingerprint(registry)
        logged = (folder / "commands.log").read_text(encoding="utf-8").splitlines()
    with sandbox([], UPSTREAM[name], entry=real_config()["images"][name].get("entry_check")) as (folder, environment):
        registry = folder / "ecr.json"
        before_push = fingerprint(registry)
        urls = push_images.repository_urls(repository_urls(folder))
        (folder / "plan.sh").write_text(
            "\n".join(push_images.plan(real_config(), urls, "example_profile", "us-west-2", [name], LOGIN)) + "\n", encoding="utf-8"
        )
        pushed = run_command("sh", ["-e", "plan.sh"], cwd=folder, env=environment, timeout=60)
        after_push = fingerprint(registry)
        leftovers = sorted(item.name for item in folder.iterdir() if item.name.startswith("ecr.json") and item.name != "ecr.json")
    with sandbox([held(name, "kept")], UPSTREAM[name]) as (folder, environment):
        registry = folder / "ecr.json"
        before_refusal = fingerprint(registry)
        target = f"registry.example/{values['repository']}:kept"
        (folder / "refused.sh").write_text(f"docker tag {values['source']} {target}\ndocker push {target}\n", encoding="utf-8")
        refused = run_command("sh", ["-e", "refused.sh"], cwd=folder, env=environment, timeout=60)
        after_refusal = fingerprint(registry)
    return {
        "a push that ECR refuses for an existing tag fails and leaves the registry file untouched": refused.returncode != 0 and after_refusal == before_refusal,
        "login, lookup, pull, tag and inspect commands leave the registry file untouched": reads.returncode == 0 and after_reads == before,
        f"{STRESS_COUNT} concurrent login pipelines and lookups all succeed and leave the registry file untouched": stress.returncode == 0
        and after_stress == before
        and sum(line.startswith("aws ecr get-login-password") for line in logged) >= STRESS_COUNT,
        "a successful push replaces the registry file by rename with the new image in it": pushed.returncode == 0
        and after_push[0] != before_push[0]
        and json.loads(after_push[2]) != json.loads(before_push[2])
        and len(json.loads(after_push[2])) == 1,
        "a push leaves no temporary file beside the registry file": leftovers == [],
    }


def record_flow() -> dict[str, bool]:
    """Matching digests are written to both files, a rerun changes nothing and a partial record leaves the other images unresolved."""
    with tempfile.TemporaryDirectory(prefix="push_images_record_") as directory:
        root = scratch_root(Path(directory))
        before_services = (root / SERVICES_FILE).read_bytes()
        unresolved_before = metadata_digests(root)
        partial_code, _, _ = run(root, "record", f"openmetadata_server={UPSTREAM['openmetadata_server']}")
        partial_metadata = metadata_digests(root)
        partial_tfvars = digests_of(root)
        code, out, err = run(root, "record", *assignments(UPSTREAM))
        files = {relative: (root / relative).read_bytes() for relative in (METADATA_FILE, DIGEST_FILE)}
        again_code, _, _ = run(root, "record", *assignments(UPSTREAM))
        again = {relative: (root / relative).read_bytes() for relative in (METADATA_FILE, DIGEST_FILE)}
        recorded_metadata = metadata_digests(root)
        recorded_tfvars = digests_of(root)
        database = read(root, METADATA_FILE)["images"]["database"]
        services_after = (root / SERVICES_FILE).read_bytes()
    return {
        "the metadata file starts with all three digests unresolved": all(value.startswith("TO_RESOLVE") for value in unresolved_before.values()),
        "a partial record writes only that digest to both files": partial_code == 0
        and partial_metadata["openmetadata_server"] == UPSTREAM["openmetadata_server"]
        and partial_metadata["openmetadata_ingestion"].startswith("TO_RESOLVE")
        and partial_tfvars == {"openmetadata_server": UPSTREAM["openmetadata_server"]},
        "a full record writes the three digests to the metadata file and the services variable file": code == 0
        and recorded_metadata == UPSTREAM
        and recorded_tfvars == UPSTREAM,
        "a rerun with the same digests exits zero and changes neither file": again_code == 0 and again == files,
        "the database image gets no digest and the image list itself is untouched": "digest" not in database and services_after == before_services,
        "the output names the recorded count and the variable file": f"Recorded 3 digests in {DIGEST_FILE}" in out and not err,
    }


def require_recorded() -> dict[str, bool]:
    """``require`` passes only when every named image has a recorded digest; otherwise it prints the plan of the missing ones and exits one."""
    with tempfile.TemporaryDirectory(prefix="push_images_require_") as directory:
        root = scratch_root(Path(directory))
        urls = str(repository_urls(Path(directory)))
        arguments = ("require", "--repository-urls", urls, "--profile", "example_project_dev", "--region", "us-west-2")
        missing = run(root, *arguments, "--only", "training")
        before = {relative: (root / relative).read_bytes() for relative in (METADATA_FILE, SERVICES_FILE) if (root / relative).exists()}
        recorded_code, _, _ = run(root, "record", "training=" + OTHER)
        present = run(root, *arguments, "--only", "training")
        other_missing = run(root, *arguments, "--only", "training", "analytics")
        repeated = run(root, *arguments, "--only", "analytics", "--only", "training")
        planned = run(root, "plan", *arguments[1:], "--only", "analytics", "--only", "training")
        unknown = run(root, *arguments, "--only", "no_such_image")
        after = {relative: (root / relative).read_bytes() for relative in before}
    return {
        "a missing digest stops the command with exit one": missing[0] == 1,
        "the stop prints the build and push commands of the missing image": "docker push" in missing[1] and "training" in missing[1],
        "the stop tells the owner to record the digest and run the script again": "run the script again" in said(missing),
        "a recorded digest passes with exit zero and prints no plan": recorded_code == 0 and present[0] == 0 and "docker push" not in said(present),
        "one image of two missing still stops, and the plan names only the missing one": other_missing[0] == 1
        and "analytics" in other_missing[1]
        and "docker push" in other_missing[1],
        "a repeated --only plans the images of both lists": planned[0] == 0
        and all(f"entry_check_{name}() {{" in planned[1] for name in ("analytics", "training")),
        "a repeated --only requires the images of both lists": repeated[0] == 1 and "analytics" in repeated[1] and "docker push" in repeated[1],
        "an unknown image is refused": unknown[0] == 1 and "unknown image" in said(unknown),
        "require writes no file": before == after,
    }


ECR_SHIM = """#!/bin/sh
echo "aws $*" >> "$SHIM_LOG"
case "$SHIM_MODE" in
  present) echo "{\\"imageDetails\\": [{\\"imageDigest\\": \\"$SHIM_DIGEST\\"}]}" ;;
  other) echo '{"imageDetails": [{"imageDigest": "sha256:0000000000000000000000000000000000000000000000000000000000000000"}]}' ;;
  missing) echo "An error occurred (ImageNotFoundException) when calling the DescribeImages operation: The image does not exist" >&2; exit 254 ;;
  no_repository) echo "An error occurred (RepositoryNotFoundException) when calling the DescribeImages operation: no repository" >&2; exit 254 ;;
  denied) echo "An error occurred (AccessDeniedException) when calling the DescribeImages operation: not authorized" >&2; exit 254 ;;
  failed) echo "Could not connect to the endpoint URL" >&2; exit 255 ;;
  hang) sleep 30 ;;
esac
"""


def digest_check() -> dict[str, bool]:
    """``image_digest_check`` asks ECR once, within a time limit and read-only, whether it holds the recorded digest of each named image. It stops with the plan
    of the missing ones, or refuses to guess when ECR cannot be asked. A stand-in ``aws`` answers: the module starts ``aws`` through the process runner, so the
    PATH of the case holds only the stand-in and the system tools."""
    from scripts.infrastructure import image_digest_check

    def attempt(mode: str, record: bool = True, seconds: str = "20", beside: tuple[str, ...] = ()) -> tuple[tuple[int, str, str], list[str]]:
        with tempfile.TemporaryDirectory(prefix="digest_check_") as directory:
            work = Path(directory)
            (work / "root").mkdir()
            root = scratch_root(work / "root")
            if record:
                run(root, "record", "training=" + OTHER)
            (work / "bin").mkdir()
            shim = work / "bin" / "aws"
            shim.write_text(ECR_SHIM, encoding="utf-8")
            shim.chmod(0o755)
            log = work / "calls.log"
            log.write_text("", encoding="utf-8")
            environment = {"PATH": f"{work / 'bin'}:/usr/bin:/bin", "SHIM_MODE": mode, "SHIM_LOG": str(log), "SHIM_DIGEST": OTHER}
            urls = repository_urls(work)
            arguments = ["--root", str(root), "--repository-urls", str(urls), "--profile", "example_project_dev", "--region", "us-west-2", "--only", "training"]
            out, err = io.StringIO(), io.StringIO()
            started = time.monotonic()
            with mock.patch.dict("os.environ", environment), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = image_digest_check.main([*arguments, *beside, "--seconds", seconds])
            took = time.monotonic() - started
            return (code, out.getvalue(), err.getvalue() + f"[{took:.1f} s]"), log.read_text(encoding="utf-8").splitlines()

    present, present_calls = attempt("present")
    other, _ = attempt("other")
    missing, _ = attempt("missing")
    no_repository, _ = attempt("no_repository")
    unrecorded, unrecorded_calls = attempt("present", record=False)
    denied, _ = attempt("denied")
    failed, _ = attempt("failed")
    hung, _ = attempt("hang", seconds="1")
    repeated, _ = attempt("present", beside=("--only", "analytics"))
    beside = {"a failed read": attempt("failed", beside=("analytics",))[0], "a slow read": attempt("hang", seconds="1", beside=("analytics",))[0]}
    return {
        **{
            f"{label} beside an image without a recorded digest stops with exit two and gives no advice to publish": seen[0] == 2
            and "analytics: missing" in seen[1]
            and "docker push" not in seen[1]
            and "expire an older image" not in said(seen)
            for label, seen in beside.items()
        },
        "a repeated --only checks the images of both lists": repeated[0] == 1 and "training: present" in repeated[1] and "analytics: missing" in repeated[1],
        "a digest that ECR holds passes with exit zero and prints no plan": present[0] == 0 and "docker push" not in said(present),
        "the check is one read-only describe-images call by digest with the profile and region named": len(present_calls) == 1
        and present_calls[0].startswith("aws ecr describe-images ")
        and f"--image-ids imageDigest={OTHER}" in present_calls[0]
        and "--repository-name example_project_training_dev" in present_calls[0]
        and "--profile example_project_dev --region us-west-2" in present_calls[0],
        "an answer that names another digest counts as missing": other[0] == 1,
        "a missing image stops with exit one, prints the build and push commands and says to record and run the script again": missing[0] == 1
        and "docker push" in missing[1]
        and "run the script again" in said(missing),
        "a missing repository stops the same way": no_repository[0] == 1 and "docker push" in no_repository[1],
        "a digest that is not recorded is missing and makes no ECR call": unrecorded[0] == 1 and len(unrecorded_calls) == 0,
        "a refused call is not guessed: exit two, no plan, a message that nothing was changed": denied[0] == 2
        and "docker push" not in denied[1]
        and "could not be checked" in said(denied),
        "a failed call (exit 255) stops with exit two": failed[0] == 2 and "could not be checked" in said(failed),
        "a call that does not answer within its limit stops with exit two near the limit": hung[0] == 2 and "did not answer" in said(hung) and "[1." in hung[2],
    }


def record_refusals() -> dict[str, bool]:
    """An ECR digest that differs from the upstream digest, the database image, an unknown name and a malformed digest change nothing and say why."""
    with tempfile.TemporaryDirectory(prefix="push_images_refuse_") as directory:
        root = scratch_root(Path(directory))
        reference = {relative: (root / relative).read_bytes() for relative in (METADATA_FILE,)}
        mismatch = run(root, "record", f"openmetadata_server={OTHER}")
        mixed = run(root, "record", f"openmetadata_ingestion={UPSTREAM['openmetadata_ingestion']}", f"openmetadata_search={OTHER}")
        database = run(root, "record", f"openmetadata_database={UPSTREAM['openmetadata_server']}")
        unknown = run(root, "record", f"openmetadata_other={UPSTREAM['openmetadata_server']}")
        malformed = run(root, "record", "openmetadata_server=sha256:1234")
        unchanged = {relative: (root / relative).read_bytes() for relative in reference} == reference and not (root / DIGEST_FILE).exists()
    return {
        "an ECR digest that differs from the upstream digest exits one and names the image and both digests": mismatch[0] == 1
        and "openmetadata_server" in mismatch[2]
        and OTHER in mismatch[2]
        and UPSTREAM["openmetadata_server"] in mismatch[2]
        and "differs" in mismatch[2],
        "one differing digest among valid ones fails the whole record": mixed[0] == 1 and "openmetadata_search" in mixed[2],
        "the database image cannot be recorded": database[0] == 1 and "openmetadata_database" in database[2],
        "an unknown name cannot be recorded": unknown[0] == 1 and "openmetadata_other" in unknown[2],
        "a malformed digest cannot be recorded": malformed[0] == 1 and "sha256" in malformed[2],
        "after every refusal neither file has changed and no variable file exists": unchanged,
    }


def require_resolved() -> dict[str, bool]:
    """The plain check passes with unresolved digests; the activation check fails on each cause and passes once both files agree."""
    with tempfile.TemporaryDirectory(prefix="push_images_resolved_") as directory:
        root = scratch_root(Path(directory))
        plain = run(root, "check")
        fresh = run(root, "check", "--require-resolved")
        run(root, "record", *assignments(UPSTREAM))
        resolved = run(root, "check", "--require-resolved")
        tfvars = root / DIGEST_FILE
        saved = tfvars.read_text(encoding="utf-8")
        tfvars.write_text(json.dumps({"image_digests": {k: v for k, v in digests_of(root).items() if k != "openmetadata_search"}}), encoding="utf-8")
        missing = run(root, "check", "--require-resolved")
        tfvars.write_text(json.dumps({"image_digests": {**digests_of(root), "openmetadata_ingestion": OTHER}}), encoding="utf-8")
        differs = run(root, "check", "--require-resolved")
        tfvars.write_text(saved, encoding="utf-8")
        tfvars.unlink()
        no_file = run(root, "check", "--require-resolved")
    return {
        "the plain check passes while the digests are unresolved": plain[0] == 0,
        "the activation check fails while the digests are unresolved and names each image": fresh[0] == 1
        and all(name in said(fresh) for name in UPSTREAM)
        and "TO_RESOLVE" in said(fresh),
        "the activation check passes once the digests are recorded": resolved[0] == 0,
        "the activation check fails when the variable file lacks an image": missing[0] == 1 and "openmetadata_search" in said(missing),
        "the activation check fails when the two files differ": differs[0] == 1 and "openmetadata_ingestion" in said(differs) and "differs" in said(differs),
        "the activation check fails when the variable file does not exist": no_file[0] == 1 and DIGEST_FILE in said(no_file),
    }


WATCHED = ("subprocess.Popen", "os.system", "os.exec", "os.posix_spawn", "os.spawn", "os.fork", "pty.spawn")
STARTS: list[str] = []
WATCHING: list[bool] = []


def watch(event: str, arguments: tuple[object, ...]) -> None:
    """An audit hook that records a program start while a case is watching; a hook cannot be removed, so it only reads the flag."""
    if WATCHING and event in WATCHED:
        STARTS.append(event)


def no_program() -> dict[str, bool]:
    """The command line starts no program: the audit events of every way to start one are recorded, and every command still finishes."""
    if watch not in AUDITED:
        sys.addaudithook(watch)
        AUDITED.append(watch)
    STARTS.clear()
    WATCHING.append(True)
    try:
        with tempfile.TemporaryDirectory(prefix="push_images_quiet_") as directory:
            root = scratch_root(Path(directory))
            urls = repository_urls(Path(directory))
            codes = [
                run(root, "check")[0],
                run(root, "plan", "--repository-urls", str(urls), "--profile", "p", "--region", "us-west-2", "--only", *UPSTREAM)[0],
                run(root, "record", *assignments(UPSTREAM))[0],
            ]
    finally:
        WATCHING.clear()
    return {"check, plan and record all exit zero without starting a program": codes == [0, 0, 0] and not STARTS}


ENTRY_IMAGES = {
    "model_api": [
        "module:scripts.serving.main",
        "module:scripts.model_code",
        "module:scripts.training.models.common",
        "module:scripts.training.models.elastic",
        "module:scripts.training.models.linear",
        "module:scripts.training.models.preprocessing",
        "module:scripts.training.models.trees",
        "file:data_contracts/serving/predictions.json",
        "file:data_contracts/training/model_code.json",
        "file:feature_store/feature_store_aws.yaml",
    ],
    "streamlit": ["file:scripts/streamlit_app/app.py", "file:.streamlit/config.toml"],
    "mlflow": ["file:/opt/mlflow/start_server.py", "file:/opt/mlflow/schema_check.py"],
    "training": ["file:/opt/hai/fetch_code.py", "file:/opt/hai/task_step.py", "file:/opt/hai/evidently_restore.py", "file:/opt/hai/subreaper_exec"],
}


def printed(name: str, config: dict[str, Any] | None = None) -> list[str]:
    """The printed plan lines of one image of the real list (or of ``config``)."""
    with tempfile.TemporaryDirectory(prefix="push_images_entry_") as directory:
        urls = push_images.repository_urls(repository_urls(Path(directory)))
    return push_images.plan(config or real_config(), urls, "example_profile", "us-west-2", [name], LOGIN)


def docker_ran(commands: Sequence[str], *words: str) -> bool:
    """Whether the stand-in saw a docker command that starts with one of the words."""
    return any(line.startswith(tuple(f"docker {word}" for word in words)) for line in commands)


def stopped_before_push(result: PlanRun) -> bool:
    """A plan that exited non-zero, ran the entry check once, tagged and pushed nothing and left the registry empty."""
    return result.code != 0 and docker_ran(result.commands, "run") and not docker_ran(result.commands, "tag", "push") and result.registry == []


def entry_checks() -> dict[str, bool]:
    """An image that sets file modes with COPY --chmod names the entries that its user must reach, and the plan runs the image as that user."""
    config = real_config()
    plans = {name: printed(name, config) for name in (*ENTRY_IMAGES, "drift")}

    def runs(name: str) -> list[str]:
        return [line for line in plans[name] if "docker run" in line]

    def first(name: str) -> str:
        return next(iter(runs(name)), "")

    def order(name: str) -> list[int]:
        """The line numbers of the platform check, the entry call and the tag assignment of one plan, or an empty list when the plan lacks one."""
        starts = ("docker image inspect --format '{{.Os}}", f"entry_check_{name} ", "TAG_")
        found = [next((i for i, line in enumerate(plans[name]) if line.startswith(start)), -1) for start in starts]
        return found if -1 not in found else []

    def problems(changed: dict[str, Any]) -> str:
        return "\n".join(push_images.check(changed))

    without = copy.deepcopy(config)
    without["images"]["model_api"].pop("entry_check", None)
    string_modules = copy.deepcopy(config)
    string_modules["images"]["model_api"]["entry_check"] = {"modules": "scripts.serving.main"}
    empty = copy.deepcopy(config)
    empty["images"]["streamlit"]["entry_check"] = {"files": []}
    unknown_key = copy.deepcopy(config)
    unknown_key["images"]["streamlit"].setdefault("entry_check", {})["user"] = "root"
    ok = run_plan([], OTHER, "model_api", run="ok")
    closed = run_plan([], OTHER, "model_api", run="closed")
    return {
        "the list is valid with the entry checks": push_images.check(config) == [],
        "each image of the list that uses COPY --chmod names its entries": all(
            [f"module:{m}" for m in images_entry.get("modules", [])] + [f"file:{f}" for f in images_entry.get("files", [])] == ENTRY_IMAGES[name]
            for name, images_entry in ((name, config["images"][name].get("entry_check", {})) for name in ENTRY_IMAGES)
        ),
        "each such plan runs the built image once, after the platform check and before any tag": all(
            len(runs(name)) == 1 and order(name) != [] and order(name) == sorted(order(name)) for name in ENTRY_IMAGES
        ),
        "the run keeps the user of the image and starts no network": all(
            "--user" not in first(name) and "--network none" in first(name) and "--entrypoint python" in first(name) for name in ENTRY_IMAGES
        ),
        "the run reads each entry of the list": all(all(entry in first(name) for entry in ENTRY_IMAGES[name]) for name in ENTRY_IMAGES),
        "an image that needs no file mode still has a run": len(runs("drift")) == 1,
        "a Dockerfile with COPY --chmod and no entries is refused": "model_api" in problems(without) and "entry_check" in problems(without),
        "entries that are not lists of names are refused": "model_api" in problems(string_modules) and "modules" in problems(string_modules),
        "an entry check with nothing to read is refused": "streamlit" in problems(empty) and "entry_check" in problems(empty),
        "an unknown key of the entry check is refused": "streamlit" in problems(unknown_key) and "user" in problems(unknown_key),
        "a run that reads every entry lets the plan push once": ok[0] == 0 and sum(line.startswith("docker run") for line in ok[1]) == 1 and len(ok[2]) == 1,
        "a run that cannot enter a folder stops the plan before the tag and the push": stopped_before_push(closed),
    }


def entry_run_status() -> dict[str, bool]:
    """The plan stops on the exit status of the entry run and on its output, whatever shell options the caller sets."""
    exit_with_output = {errexit: run_plan([], OTHER, "model_api", run="exit23", errexit=errexit) for errexit in (True, False)}
    closed = {errexit: run_plan([], OTHER, "model_api", run="closed", errexit=errexit) for errexit in (True, False)}
    plain = run_plan([], OTHER, "model_api", errexit=False)
    return {
        "a run that prints ok and exits 23 stops the plan under sh -e": stopped_before_push(exit_with_output[True]),
        "a run that prints ok and exits 23 stops the plan under plain sh": stopped_before_push(exit_with_output[False]),
        "a run that fails stops the plan under plain sh, without errexit": stopped_before_push(closed[False]),
        "a run that fails stops the plan under sh -e": stopped_before_push(closed[True]),
        "a run that reads every entry and exits zero pushes once under plain sh": plain[0] == 0 and docker_ran(plain[1], "push") and len(plain[2]) == 1,
    }


def entry_deadline() -> dict[str, bool]:
    """A hanging entry run is stopped at a finite deadline: no tag, no push and no container of the plan is left."""
    hung = run_plan([], OTHER, "model_api", run="hang", errexit=False, deadline=2)
    stuck = run_plan([], OTHER, "model_api", run="stuck", errexit=False, deadline=2)
    text = "\n".join(printed("model_api"))
    return {
        "the printed plan names a finite deadline for the entry run": f"-lt {push_images.ENTRY_DEADLINE_SECONDS}" in text
        and push_images.ENTRY_DEADLINE_SECONDS > 0,
        "a hanging run stops the plan before the tag and the push": stopped_before_push(hung),
        "the stop comes within a bound of the deadline": hung.seconds < 30,
        "the plan removed the container by the ID that its create returned": len(hung.created) == 1
        and [line for line in hung.commands if line.startswith(("docker rm", "docker kill"))] == [f"docker rm -f {hung.created[0]}"],
        "no container of the plan is left": hung.containers == [],
        "a run that ignores the stop signal and cannot be removed still stops the plan before the tag and the push": stopped_before_push(stuck),
        "the plan names the container that it could not remove": len(stuck.containers) == 1
        and stuck.containers[0] in stuck.errors
        and "still there" in stuck.errors,
        "the plan kills the run that ignores the stop signal, so the stop stays within a bound": stuck.seconds < 30,
    }


def entry_name_taken() -> dict[str, bool]:
    """A container that the entry run did not create keeps its name: the plan stops, and no docker command removes, kills or stops anything.

    ``taken``: another container holds the name, so the create is refused at once. ``pending``: another container holds the name and the create has not
    returned when the deadline passes, so the plan has no ID of its own."""
    runs = {errexit: run_plan([], OTHER, "model_api", run="taken", errexit=errexit) for errexit in (True, False)}
    pending = run_plan([], OTHER, "model_api", run="pending", errexit=False, deadline=2)
    malformed = {mode: run_plan([], OTHER, "model_api", run=mode, errexit=False) for mode in ("badname", "badprefix")}

    def untouched(result: PlanRun) -> bool:
        return len(result.foreign) == 1 and result.ids == result.foreign and result.created == []

    return {
        "a create refused for a taken name stops the plan before the tag and the push under sh -e": stopped_before_push(runs[True]),
        "a create refused for a taken name stops the plan before the tag and the push under plain sh": stopped_before_push(runs[False]),
        "the plan names the refused create and its status": all("Conflict" in r.errors and "status 125" in r.errors for r in runs.values()),
        "the container that holds the name is still there and no container of the plan was made": all(untouched(r) for r in runs.values()),
        "no docker command removes, kills or stops a container after a refused create": not any(
            docker_ran(r.commands, "rm", "kill", "stop", "container rm", "container kill", "container stop") for r in runs.values()
        ),
        "a create that has not returned at the deadline stops the plan before the tag and the push": stopped_before_push(pending),
        "the plan says that it has no container ID and removes nothing": "no container ID" in pending.errors
        and untouched(pending)
        and not docker_ran(pending.commands, "rm", "kill", "stop", "container rm", "container kill", "container stop"),
        "that stop stays within a bound": pending.seconds < 30,
        "an ID file that holds a name or the start of another ID stops the plan before the tag and the push": all(
            stopped_before_push(r) for r in malformed.values()
        ),
        "the plan calls that ID file malformed and the container it names is still there": all(
            "malformed" in r.errors and len(r.foreign) == 1 and r.foreign[0] in r.ids for r in malformed.values()
        ),
        "no docker command removes, kills or stops a container after a malformed ID file": not any(
            docker_ran(r.commands, "rm", "kill", "stop", "container rm", "container kill", "container stop") for r in malformed.values()
        ),
    }


def entry_owner_label() -> dict[str, bool]:
    """The plan removes a container only when it carries the owner label of this run, and an empty ID file never passes.

    ``refusedforeign``: the create is refused with exit 125 but the ID file names another container that carries no owner label. ``stalelabel``: the run
    ends with status 0 but the ID file names another container whose owner label holds another run's value. ``emptycid``: the run ends with status 0 and
    the ID file is empty."""
    refused = {errexit: run_plan([], OTHER, "model_api", run="refusedforeign", errexit=errexit) for errexit in (True, False)}
    stale = run_plan([], OTHER, "model_api", run="stalelabel", errexit=False)
    empty = run_plan([], OTHER, "model_api", run="emptycid", errexit=False)
    removing = ("rm", "kill", "stop", "container rm", "container kill", "container stop")

    def owner(result: PlanRun) -> list[str]:
        return [found for line in result.commands if line.startswith("docker run ") for found in re.findall(r"--label hai\.entry\.owner=(\S*)", line)]

    def kept(result: PlanRun) -> bool:
        return len(result.foreign) == 1 and result.foreign[0] in result.ids and not docker_ran(result.commands, *removing)

    labels = [owner(result) for result in (*refused.values(), stale, empty)]
    return {
        "every entry run carries one owner label of 32 hex digits": all(len(found) == 1 and re.fullmatch(r"[0-9a-f]{32}", found[0]) for found in labels),
        "each run has an owner value of its own": len({found[0] for found in labels if found}) == len(labels),
        "a refused create whose ID file names another container stops the plan before the tag and the push": all(
            stopped_before_push(result) for result in refused.values()
        ),
        "that container is still there and no docker command removes, kills or stops a container": all(kept(result) for result in refused.values()),
        "the plan says that the container is not the container of this run": all("not the container of this run" in r.errors for r in refused.values()),
        "a run whose ID file names a container with another run's owner label stops the plan before the tag and the push": stopped_before_push(stale),
        "that container is still there and nothing is removed": kept(stale) and "not the container of this run" in stale.errors,
        "a successful run with an empty ID file stops the plan before the tag and the push": stopped_before_push(empty),
        "the plan says that it has no container ID and removes nothing": "no container ID" in empty.errors
        and not docker_ran(empty.commands, *removing)
        and empty.containers == [],
    }


def entry_required() -> dict[str, bool]:
    """Every image that the plan can push needs a non-empty entry check, whatever its Dockerfile does with COPY."""
    config = real_config()
    pushable = [name for name, image in config["images"].items() if image["kind"] != "blocked"]
    lacks: dict[str, bool] = {}
    for name in pushable:
        changed = copy.deepcopy(config)
        changed["images"][name].pop("entry_check", None)
        lacks[name] = any(line.startswith(f"{name}:") and "entry_check" in line for line in push_images.check(changed))
    with tempfile.TemporaryDirectory(prefix="push_images_required_") as directory:
        root = scratch_root(Path(directory))
        document = read(root, SERVICES_FILE)
        document["images"]["drift"].pop("entry_check", None)
        document["images"]["redis"].pop("entry_check", None)
        (root / SERVICES_FILE).write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
        urls = repository_urls(Path(directory))
        refused = run(root, "plan", "--repository-urls", str(urls), "--profile", "p", "--region", "us-west-2", "--only", "drift", "redis")
    return {
        "the list is valid and gives each pushable image an entry check": push_images.check(config) == []
        and all(config["images"][name].get("entry_check") for name in pushable),
        "each image without an entry check is a list error that names it": all(lacks.values()),
        "a build without COPY --chmod (drift) and a mirror (redis) are refused by the plan command": refused[0] == 1
        and "drift" in refused[2]
        and "redis" in refused[2],
    }


def entry_program() -> dict[str, bool]:
    """The stand-in executes the exact entry program of the plan on synthetic readable and missing entries; a program that reads nothing would pass them."""
    readable = run_plan([], OTHER, "model_api", errexit=False)
    no_file = run_plan([], OTHER, "model_api", errexit=False, absent=["file:data_contracts/serving/predictions.json"])
    no_module = run_plan([], OTHER, "model_api", errexit=False, absent=["module:scripts.serving.main"])
    closed_file = run_plan([], OTHER, "model_api", errexit=False, unreadable=["file:feature_store/feature_store_aws.yaml"])
    no_absolute = run_plan([], OTHER, "mlflow", errexit=False, absent=["file:/opt/mlflow/start_server.py"])
    with patched("ENTRY_PROGRAM", 'print("ok")'):
        mutant = run_plan([], OTHER, "model_api", errexit=False, absent=["file:data_contracts/serving/predictions.json"])
    return {
        "every entry readable: the program prints ok and the plan pushes once": readable[0] == 0 and len(readable[2]) == 1,
        "a missing file stops the plan before the tag and the push": stopped_before_push(no_file),
        "a missing module stops the plan before the tag and the push": stopped_before_push(no_module),
        "a file that the user cannot read stops the plan before the tag and the push": stopped_before_push(closed_file),
        "a missing file at an absolute path stops the plan before the tag and the push": stopped_before_push(no_absolute),
        "the no-read mutant lets the missing file through, so these cases catch a program that reads nothing": mutant[0] == 0 and len(mutant[2]) == 1,
    }


def stand_in_switch_scope() -> dict[str, bool]:
    """``.env.example`` lists only settings of the real ``.env``; the test-only switch of the stand-in ``docker run`` is not among them."""
    example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    return {
        "PUSH_IMAGES_FAKE_RUN is not in .env.example": "PUSH_IMAGES_FAKE_RUN" not in example,
        "the stand-in reads the switch": 'os.environ.get("PUSH_IMAGES_FAKE_RUN"' in Path(fake_cloud.__file__).read_text(encoding="utf-8"),
    }


def dockerfile_bases() -> dict[str, bool]:
    """Every base image of a built Dockerfile is read as Docker reads it: a pinned base passes and an unpinned one is named, in every layout."""
    pinned = "python:3.13@sha256:" + "a" * 64
    good = f"FROM {pinned} AS build\nFROM {pinned}\nCOPY --from=build /one /two"
    bad = f"FROM {pinned} AS build\nFROM evil:latest\nCOPY --from=build /one /two"
    named = ["image/Dockerfile base image evil:latest is not pinned by digest"]
    checks = {}
    with tempfile.TemporaryDirectory(prefix="push_images_bases.") as folder:
        root = Path(folder)
        (root / "image").mkdir()

        def problems(text: str) -> list[str]:
            (root / "image/Dockerfile").write_text(text + "\n", encoding="utf-8")
            return push_images.dockerfile_problems(root / "image", root)

        for layout in dockerfile_layouts.LAYOUTS:
            checks[f"pinned bases written with {layout} pass"] = problems(dockerfile_layouts.written(good, layout)) == []
            checks[f"an unpinned base written with {layout} is named"] = problems(dockerfile_layouts.written(bad, layout)) == named
        escaped = f"FROM {pinned}\n{dockerfile_layouts.ESCAPED_BACKSLASH}FROM evil:latest"
        checks["an unpinned base after a line that ends in an escaped backslash is named"] = problems(escaped) == named
        checks["a FROM that the check cannot read is refused"] = problems(f"FROM {pinned} AS") != []
        checks["a heredoc is refused"] = problems(f"FROM {pinned}\nRUN <<EOF\ntrue\nEOF") != []
        for how, start in dockerfile_layouts.REFUSED_STARTS.items():
            found = problems(start + good)
            checks[f"{how} is refused"] = len(found) == 1 and found[0].endswith(
                "the Dockerfile has a syntax parser directive, which hands the file to another parser"
            )
    return checks


AUDITED: list[object] = []


CASES: dict[str, Case] = {
    "list_pins": list_pins,
    "list_refusals": list_refusals,
    "repository_groups": repository_groups,
    "plan_lines": plan_lines,
    "drift_image": drift_image,
    "dockerfile_bases": dockerfile_bases,
    "dhi_sign_in": dhi_sign_in,
    "step_program_images": step_program_images,
    "subreaper_helper_images": subreaper_helper_images,
    "entry_checks": entry_checks,
    "entry_run_status": entry_run_status,
    "entry_deadline": entry_deadline,
    "entry_name_taken": entry_name_taken,
    "entry_owner_label": entry_owner_label,
    "entry_required": entry_required,
    "entry_program": entry_program,
    "stand_in_switch_scope": stand_in_switch_scope,
    "publisher_analytics_image": publisher_analytics_image,
    "plan_execution": plan_execution,
    "registry_file": registry_file,
    "record_flow": record_flow,
    "require_recorded": require_recorded,
    "digest_check": digest_check,
    "record_refusals": record_refusals,
    "require_resolved": require_resolved,
    "no_program": no_program,
}


def main() -> int:
    """Run every case and print one line per check; exit one when a check fails or a case raises."""
    failed = False
    for name, function in CASES.items():
        try:
            checks = function()
        except Exception as error:
            checks = {f"the case ended with {type(error).__name__}": False}
        for check, ok in checks.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
            failed = failed or not ok
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
