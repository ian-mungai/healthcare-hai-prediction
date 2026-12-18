"""Plan the arm64 image build and ECR push for the AWS container host, and record the pushed digests; this script starts no program.

The coordinating agent runs the printed Docker and AWS commands, because only the launcher may call Docker. Three commands, run from the repository root:

    .venv/bin/python -m scripts.infrastructure.push_images check [--require-resolved]
    .venv/bin/python -m scripts.infrastructure.push_images plan --repository-urls urls.json --profile <PROFILE> --region <REGION> [--only NAME ...]
    .venv/bin/python -m scripts.infrastructure.push_images record NAME=sha256:<DIGEST> [NAME=sha256:<DIGEST> ...]

``check`` validates ``infra/services/images.json`` offline: every mirror pinned by digest, every build context present, every base image of a
built Dockerfile pinned by digest, and every mirrored reference equal to the pin the
local stack uses. ``plan`` prints the commands for each image. ``urls.json`` is the foundation output ``ecr_repository_urls`` (``terraform output
-json`` form or a plain object). The ECR repositories are immutable, so every push uses a unique tag: the tag in the list plus twelve hex digits of
the pinned source digest (mirror), or the local image ID (build). The printed push is skipped when ECR already
holds that tag, and the digest to record is read back from ECR. ``record`` merges those digests into ``infra/services/images.auto.tfvars.json``, the
variable file the services stack reads. Images run by digest, never by tag, so a rerun that finds the same tag records the same digest.

The three OpenMetadata images (``openmetadata_server``, ``openmetadata_ingestion`` and ``openmetadata_search``) are mirrors pinned to the linux/arm64
digest of the selected upstream release, and each names its entry in ``config/metadata/images.json`` (``metadata_image``). Their plan skips the pull and
the push when ECR already holds the digest under any tag, and asks ECR for the pinned digest and stops when it is absent (``read_back``). ``record`` takes
only a digest equal to the pin for these images and writes it to the variable file and to ``config/metadata/images.json`` together. ``check
--require-resolved`` is the activation check: it fails while a digest in that file is still ``TO_RESOLVE`` or the two files disagree. The finite catalog
task's database image is not part of this list.

Every image that the plan pushes names an ``entry_check``, and ``check`` refuses one without it. The check has one of two forms. ``modules`` and ``files`` name
what the user of a Python image must read; ``program``, ``arguments`` and ``expect`` give a program that any other image runs, with the text it must print.
The plan prints the run after the platform check and before the tag: the image runs as its own user, with no network, under a finite deadline
(``ENTRY_DEADLINE_SECONDS``), and the plan stops unless the run exits with status 0 and prints what the check expects. The plan stops with an explicit
``exit`` or ``return``, never through the shell options of the caller. It removes only the container whose ID its own create wrote (``--cidfile``), never a
container by name: when another container holds the name, the create is refused and the plan stops without removing anything. Docker 29 gave the
folders that ``COPY --chmod=0444`` created the mode 0444, and the model API and page tasks exited 1 at start (Nov 15 2026).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sys
import tempfile
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import urlsplit

from dotenv import dotenv_values

from scripts.infrastructure import secret_store
from scripts.infrastructure.render_project_config import ConfigurationError, load_docker_id, secret_name_inputs
from scripts.quality import dockerfile_reader

ROOT = Path(__file__).resolve().parents[2]
CONFIG_FILE = "infra/services/images.json"
DIGESTS_FILE = "infra/services/images.auto.tfvars.json"
METADATA_FILE = "config/metadata/images.json"
CONFIG = ROOT / CONFIG_FILE
DIGESTS = ROOT / DIGESTS_FILE
METADATA = ROOT / METADATA_FILE
OPENMETADATA = {"openmetadata_server": "server", "openmetadata_ingestion": "ingestion", "openmetadata_search": "search"}
PLATFORM = "linux/arm64"
KINDS = ("mirror", "build", "blocked")
# Which platform switch keeps the ECR repository of an image: always, or only while the monitoring or the serving switch is true.
REPOSITORY_GROUPS = ("always", "monitoring", "serving")
SERVICE_IMAGES = ("postgres", "redis", "polaris", "polaris_admin", "airflow")
LOCAL_PIN_FILES = ("docker-compose.yaml", "services/orchestration/egress_proxy.json")
PINNED = re.compile(r"@sha256:[0-9a-f]{64}$")
DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
NAME = re.compile(r"^[a-z][a-z0-9_]*$")
URL = re.compile(r"^[0-9]{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com/[a-z0-9._/-]+$")
MODULE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")
PROGRAM = re.compile(r"^[A-Za-z0-9_./-]+$")
FILE_KEYS = ("modules", "files")
PROGRAM_KEYS = ("program", "arguments", "expect")
ENTRY_KEYS = (*FILE_KEYS, *PROGRAM_KEYS)
ENTRY_DEADLINE_SECONDS = 60
OWNER_LABEL = "hai.entry.owner"
# The program of the entry run: it reads the first byte of each named file and of the file of each named module, as the user of the image.
ENTRY_PROGRAM = (
    'import importlib.util as u, sys; [open(u.find_spec(a[7:]).origin if a.startswith("module:") else a[5:], "rb").read(1) for a in sys.argv[1:]]; print("ok")'
)
# The words after the keyword of a FROM that the check reads: an optional platform, the base image and an optional stage name.
FROM_WORDS = re.compile(r"(?:--platform=\S+ )?(\S+)(?: AS (\S+))?", re.IGNORECASE)


class ImagesError(ValueError):
    """The image list, a repository URL or a digest is invalid; the message names it."""


def load_config(path: Path = CONFIG) -> dict[str, Any]:
    """The image list, read as JSON."""
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict) or config.get("platform") != PLATFORM or not isinstance(config.get("images"), dict):
        raise ImagesError(f"{path.name} must be an object with platform {PLATFORM} and an images object")
    return config


def dockerfile_problems(context: Path, root: Path, name: str = "Dockerfile") -> list[str]:
    """Problems with the Dockerfile of a build context: it must exist and pin every base image by digest. ``name`` is its path inside the context."""
    dockerfile = context / name
    if not dockerfile.is_file():
        return [f"{dockerfile.relative_to(root)} does not exist"]
    try:
        instructions = dockerfile_reader.instructions(dockerfile.read_text(encoding="utf-8"))
    except dockerfile_reader.DockerfileError as error:
        return [f"{dockerfile.relative_to(root)}:{error.line}: the Dockerfile {error.reason}"]
    problems: list[str] = []
    stages: set[str] = set()
    for instruction in instructions:
        if instruction.keyword != "FROM":
            continue
        match = FROM_WORDS.fullmatch(" ".join(instruction.words))
        if match is None:
            problems.append(f"{dockerfile.relative_to(root)}:{instruction.line}: the FROM line cannot be read: {instruction.body}")
            continue
        base, stage = match.groups()
        if base not in stages and not PINNED.search(base):
            problems.append(f"{dockerfile.relative_to(root)} base image {base} is not pinned by digest")
        if stage:
            stages.add(stage)
    return problems


def entry_problems(name: str, image: dict[str, Any]) -> list[str]:
    """The ``entry_check`` of an image that the plan pushes: modules and files to read, or a program to run with its output."""
    entry = image.get("entry_check")
    if image.get("kind") == "blocked":
        return [] if entry is None else [f"{name}: entry_check belongs to an image that the plan pushes, and a blocked image is not pushed"]
    if entry is None:
        return [f"{name}: entry_check is required: name the modules and files that the image user must read, or a program to run with the text it prints"]
    if not isinstance(entry, dict):
        return [f"{name}: entry_check must be an object with modules and files, or with program, arguments and expect"]
    problems = [f"{name}: entry_check has the unknown key {key}" for key in entry if key not in ENTRY_KEYS]
    for key in FILE_KEYS:
        values = entry.get(key, [])
        if not isinstance(values, list) or not all(isinstance(value, str) and value for value in values):
            problems.append(f"{name}: entry_check {key} must be a list of names")
        elif key == "modules" and not all(MODULE.match(value) for value in values):
            problems.append(f"{name}: entry_check modules must be dotted module names")
    if "program" in entry:
        arguments = entry.get("arguments", [])
        if not isinstance(entry["program"], str) or not PROGRAM.match(entry["program"]):
            problems.append(f"{name}: entry_check program must be the name or path of a program")
        if not isinstance(arguments, list) or not all(isinstance(value, str) for value in arguments):
            problems.append(f"{name}: entry_check arguments must be a list of text")
        if not isinstance(entry.get("expect"), str) or not entry["expect"]:
            problems.append(f"{name}: entry_check expect must be the text that the program prints")
        if any(entry.get(key) for key in FILE_KEYS):
            problems.append(f"{name}: entry_check names a program and modules or files; use one form")
    elif not problems and not any(entry.get(key) for key in FILE_KEYS):
        problems.append(f"{name}: entry_check names no module, file or program to run")
    elif any(key in entry for key in PROGRAM_KEYS):
        problems.append(f"{name}: entry_check arguments and expect need a program")
    return problems


def entry_function(name: str, local: str, entry: dict[str, Any]) -> list[str]:
    """The shell function that runs the image as its own user and returns 1 unless the run ended in time with status 0 and the expected output.

    The run is a named background job, so that the function can wait for it with a deadline. ``docker run --cidfile`` writes the ID of the container that this
    run created, and only after a successful create. The run also carries the label ``hai.entry.owner`` with 32 random hex digits of this run
    (``ENTRY_OWNER``). When the deadline passes the function stops the job (TERM, then KILL after 5 s). After the run it reads the ID. It never removes a
    container by name: an empty ID file (a create refused because another container holds the name, or one that has not returned at the deadline), whatever
    the status of the run, makes the function remove nothing, say so and return 1. An ID file that holds anything but 64 lowercase hex digits is malformed:
    the function removes nothing and returns 1. When the container of that ID is still there, the function reads its owner label and removes the container
    and confirms that it is gone only when the label is the value of this run; another or a missing label means that the container is not the one this run
    created, so the function removes nothing and returns 1. It never relies on ``errexit``: every failure is an explicit ``return 1``.
    """
    hex_id = "[0-9a-f]" * 64
    owner = "[0-9a-f]" * 32
    if "program" in entry:
        command = f"--entrypoint {shlex.quote(entry['program'])} {local} {' '.join(shlex.quote(value) for value in entry.get('arguments', []))}".rstrip()
        expected = f'grep -qF -- {shlex.quote(entry["expect"])} "$ENTRY_OUT" "$ENTRY_ERR"'
    else:
        names = [f"module:{value}" for value in entry.get("modules", [])] + [f"file:{value}" for value in entry.get("files", [])]
        command = f"--entrypoint python {local} -B -c {shlex.quote(ENTRY_PROGRAM)} {' '.join(shlex.quote(value) for value in names)}"
        expected = '[ "$(cat "$ENTRY_OUT")" = ok ]'
    limit = ENTRY_DEADLINE_SECONDS
    return [
        f"entry_check_{name}() {{   # the image runs as its own USER with no network; a closed folder or file, a failed run or a hung run stops the plan",
        f'  ENTRY_NAME="hai_entry_{name}_$$"',
        "  ENTRY_OWNER=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \\n')",
        f'  case "$ENTRY_OWNER" in {owner}) ;; *) echo "{name}: the entry check could not make the owner label of its run" >&2; return 1 ;; esac',
        "  ENTRY_DIR=$(mktemp -d) || return 1",
        '  ENTRY_OUT="$ENTRY_DIR/out" ENTRY_ERR="$ENTRY_DIR/err" ENTRY_CID="$ENTRY_DIR/cid"',
        f'  docker run --rm --cidfile "$ENTRY_CID" --name "$ENTRY_NAME" --label "{OWNER_LABEL}=$ENTRY_OWNER" --network none {command}'
        ' >"$ENTRY_OUT" 2>"$ENTRY_ERR" &',
        "  ENTRY_PID=$!",
        "  ENTRY_WAITED=0",
        f'  while kill -0 "$ENTRY_PID" 2>/dev/null && [ "$ENTRY_WAITED" -lt {limit} ]; do sleep 1; ENTRY_WAITED=$((ENTRY_WAITED + 1)); done',
        "  ENTRY_STATUS=0",
        '  if kill -0 "$ENTRY_PID" 2>/dev/null; then',
        f'    echo "{name}: the entry check ran longer than {limit} s; the run is stopped" >&2',
        '    kill "$ENTRY_PID" 2>/dev/null',
        "    ENTRY_REAPED=0",
        '    while kill -0 "$ENTRY_PID" 2>/dev/null && [ "$ENTRY_REAPED" -lt 25 ]; do sleep 0.2; ENTRY_REAPED=$((ENTRY_REAPED + 1)); done',
        '    kill -0 "$ENTRY_PID" 2>/dev/null && kill -9 "$ENTRY_PID" 2>/dev/null',
        '    wait "$ENTRY_PID" 2>/dev/null',
        "    ENTRY_STATUS=124",
        "  else",
        '    wait "$ENTRY_PID" || ENTRY_STATUS=$?',
        "  fi",
        '  ENTRY_ID=$(cat "$ENTRY_CID" 2>/dev/null)',
        f'  case "$ENTRY_ID" in {hex_id}) ;; "") ENTRY_ID=none ;; *) ENTRY_ID=malformed ;; esac',
        '  if [ "$ENTRY_ID" = none ] || [ "$ENTRY_ID" = malformed ]; then',
        f'    echo "{name}: the entry check has no container ID of its own ($ENTRY_ID), so it removes nothing; check for a container named $ENTRY_NAME" >&2',
        f'    echo "{name}: the entry check failed with status $ENTRY_STATUS" >&2',
        '    cat "$ENTRY_ERR" >&2',
        '    rm -rf "$ENTRY_DIR"',
        "    return 1",
        "  fi",
        f'  if ENTRY_LABEL=$(docker container inspect --format \'{{{{index .Config.Labels "{OWNER_LABEL}"}}}}\' "$ENTRY_ID" 2>/dev/null); then',
        '    if [ "$ENTRY_LABEL" != "$ENTRY_OWNER" ]; then',
        f'      echo "{name}: the container $ENTRY_ID of the ID file is not the container of this run (another or no owner label), so it removes nothing" >&2',
        '      rm -rf "$ENTRY_DIR"',
        "      return 1",
        "    fi",
        '    docker rm -f "$ENTRY_ID" >/dev/null 2>&1',
        '    if docker container inspect "$ENTRY_ID" >/dev/null 2>&1; then',
        f'      echo "{name}: the container $ENTRY_NAME ($ENTRY_ID) of the entry check is still there" >&2',
        '      rm -rf "$ENTRY_DIR"',
        "      return 1",
        "    fi",
        "  fi",
        f'  if [ "$ENTRY_STATUS" -eq 0 ] && {expected}; then',
        '    rm -rf "$ENTRY_DIR"',
        "    return 0",
        "  fi",
        f'  echo "{name}: the entry check failed with status $ENTRY_STATUS" >&2',
        '  cat "$ENTRY_ERR" >&2',
        '  rm -rf "$ENTRY_DIR"',
        "  return 1",
        "}",
    ]


def openmetadata_problems(images: dict[str, dict[str, Any]], metadata: dict[str, Any]) -> list[str]:
    """Problems with the three OpenMetadata mirrors: present, pinned to the upstream name and release of the metadata image file and read back from ECR."""
    problems: list[str] = []
    for name, key in OPENMETADATA.items():
        image = images.get(name)
        if image is None:
            problems.append(f"the OpenMetadata mirror needs an entry for {name}")
            continue
        entry = metadata.get("images", {}).get(key, {})
        if image.get("kind") != "mirror":
            problems.append(f"{name}: an OpenMetadata image must be a mirror of the upstream image")
            continue
        if image.get("metadata_image") != key:
            problems.append(f"{name}: metadata_image must be {key}, the entry of {METADATA_FILE}")
        if image.get("read_back") != "equal":
            problems.append(f"{name}: read_back must be equal, so that the ECR digest is compared with the pinned upstream digest")
        source = str(image.get("source", ""))
        if not source.startswith(f"{entry.get('upstream')}@sha256:"):
            problems.append(f"{name}: source must be the upstream {entry.get('upstream')} pinned by digest")
        if image.get("tag") != f"{entry.get('release')}-arm64":
            problems.append(f"{name}: the tag must be the release {entry.get('release')} followed by -arm64")
        if image.get("local_reference", True) is not False:
            problems.append(f"{name}: local_reference must be false, because the local stack does not run this image")
    return problems


def unresolved_problems(config: dict[str, Any], root: Path) -> list[str]:
    """Problems for the activation check: a digest still ``TO_RESOLVE``, a missing variable file or entry and files that disagree with each other or the pin."""
    metadata = json.loads((root / METADATA_FILE).read_text(encoding="utf-8"))["images"]
    path = root / DIGESTS_FILE
    recorded: dict[str, str] = dict(json.loads(path.read_text(encoding="utf-8")).get("image_digests", {})) if path.exists() else {}
    problems = [] if path.exists() else [f"{DIGESTS_FILE} does not exist; run record after the push"]
    for name, key in OPENMETADATA.items():
        digest = str(metadata.get(key, {}).get("digest", ""))
        if not DIGEST.match(digest):
            problems.append(f"{name}: the digest in {METADATA_FILE} is still {digest.split(':')[0] or 'missing'}; run record after the push")
        if path.exists() and name not in recorded:
            problems.append(f"{name}: missing from {DIGESTS_FILE}")
        elif path.exists() and DIGEST.match(digest) and recorded[name] != digest:
            problems.append(f"{name}: {DIGESTS_FILE} differs from {METADATA_FILE}")
        pin = str(config["images"].get(name, {}).get("source", "")).rpartition("@")[2]
        if DIGEST.match(digest) and digest != pin:
            problems.append(f"{name}: the digest in {METADATA_FILE} differs from the pinned upstream digest")
    return problems


def check(config: dict[str, Any], root: Path = ROOT) -> list[str]:
    """Every problem of the image list, as text lines; an empty list means the list is valid."""
    problems: list[str] = []
    metadata_file = root / METADATA_FILE
    problems.extend(openmetadata_problems(config["images"], json.loads(metadata_file.read_text(encoding="utf-8")) if metadata_file.exists() else {}))
    images: dict[str, dict[str, Any]] = config["images"]
    problems.extend(f"the services stack needs an entry for {name}" for name in SERVICE_IMAGES if name not in images)
    local_references = "\n".join((root / name).read_text(encoding="utf-8") for name in LOCAL_PIN_FILES if (root / name).is_file())
    seen_tags: dict[str, str] = {}
    for name, image in images.items():
        if not NAME.match(name):
            problems.append(f"{name}: use lowercase letters, digits and underscores")
        if image.get("kind") not in KINDS:
            problems.append(f"{name}: kind must be one of {', '.join(KINDS)}")
            continue
        for field in ("tag", "arm64", "runs_as"):
            if not isinstance(image.get(field), str) or not image[field]:
                problems.append(f"{name}: {field} is required")
        if not isinstance(image.get("repository_group"), str) or not image["repository_group"]:
            problems.append(f"{name}: repository_group is required")
        elif image["repository_group"] not in REPOSITORY_GROUPS:
            problems.append(f"{name}: repository_group must be one of {', '.join(REPOSITORY_GROUPS)}")
        if image.get("kind") in ("mirror", "blocked"):
            source = str(image.get("source", ""))
            if not PINNED.search(source):
                problems.append(f"{name}: source {source or '(missing)'} is not pinned by digest")
            elif image.get("local_reference", True) and source not in local_references:
                problems.append(f"{name}: source differs from the pin in the local stack")
        if image.get("kind") == "build":
            context = root / str(image.get("context", ""))
            problems.extend(
                dockerfile_problems(context, root, str(image.get("dockerfile", "Dockerfile")))
                if context.is_dir()
                else [f"{name}: build context {image.get('context')} does not exist"]
            )
            for build_name, path in dict(image.get("build_contexts", {})).items():
                if not (root / str(path)).is_dir():
                    problems.append(f"{name}: build context {build_name} points to {path}, which does not exist")
            if not isinstance(image.get("local_tag"), str) or not image["local_tag"]:
                problems.append(f"{name}: local_tag is required")
        problems.extend(entry_problems(name, image))
        owner = seen_tags.setdefault(f"{name}:{image.get('tag')}", name)
        if owner != name:
            problems.append(f"{name}: repeats a tag of {owner}")
    return problems


def repository_urls(path: Path) -> dict[str, str]:
    """The ECR repository URL of each image, from ``terraform output -json`` or a plain object."""
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and isinstance(data.get("value"), dict):
        data = data["value"]
    if not isinstance(data, dict):
        raise ImagesError(f"{path.name} must hold an object of image name to repository URL")
    urls = {str(key): str(value) for key, value in data.items()}
    for name, url in urls.items():
        if not URL.match(url):
            raise ImagesError(f"repository URL of {name} is not an ECR repository URL without a tag")
    return urls


def image_lines(name: str, image: dict[str, Any], url: str, profile: str, region: str) -> list[str]:
    """The commands that obtain, check, tag, push and read back one image."""
    repository = urlsplit("//" + url).path.lstrip("/")
    tag_variable = f"TAG_{name.upper()}"
    lines: list[str] = []
    if image.get("read_back") == "equal":
        return mirror_lines(name, image, url, profile, region)
    if image["kind"] == "mirror":
        local = str(image["source"])
        suffix = local.rsplit("@sha256:", maxsplit=1)[1][:12]
        lines.append(f"docker pull --platform {PLATFORM} {local}")
        tag = f"{image['tag']}-{suffix}"
    else:
        local = str(image["local_tag"])
        contexts = " ".join(f"--build-context {key}={path}" for key, path in sorted(dict(image.get("build_contexts", {})).items()))
        dockerfile = f"-f {str(Path(str(image['context'])) / str(image['dockerfile']))} " if "dockerfile" in image else ""
        arguments = " ".join(f"--build-arg {key}={value}" for key, value in sorted(dict(image.get("build_args", {})).items()))
        lines.append(
            f"docker build --platform {PLATFORM} --tag {local} {dockerfile}{contexts} {arguments} {image['context']}".replace("   ", " ").replace("  ", " ")
        )
        tag = ""
    lines.append(f"docker image inspect --format '{{{{.Os}}}}/{{{{.Architecture}}}}' {local}   # must print {PLATFORM}")
    lines.extend(entry_function(name, local, image["entry_check"]))
    lines.append(f"entry_check_{name} || exit 1")
    if tag:
        lines.append(f"{tag_variable}={tag}")
    else:
        lines.append(f"{tag_variable}={image['tag']}-$(docker image inspect --format '{{{{.Id}}}}' {local} | sed 's/^sha256://' | cut -c1-12)")
    describe = f"aws ecr describe-images --profile {profile} --region {region} --repository-name {repository} --image-ids imageTag=${tag_variable}"
    target = f"{url}:${tag_variable}"
    lines.append(
        f"{describe} >/dev/null 2>&1 || {{ docker tag {local} {target} && docker push {target}; }}   # the repository is immutable: a tag is pushed once"
    )
    lines.append(f"{describe} --query 'imageDetails[0].imageDigest' --output text   # the digest to record for {name}")
    return lines


def mirror_lines(name: str, image: dict[str, Any], url: str, profile: str, region: str) -> list[str]:
    """The commands that mirror one pinned upstream image: skip it when ECR holds the digest, push it once and stop when ECR lacks the pinned digest.

    The digest is known, so every check reads the image by digest (``imageDigest=``). A tag only names the push, and an image that ECR holds under another
    tag counts as present.
    """
    repository = urlsplit("//" + url).path.lstrip("/")
    source = str(image["source"])
    digest = source.rpartition("@")[2]
    tag_variable = f"TAG_{name.upper()}"
    tag = f"{image['tag']}-{digest.removeprefix('sha256:')[:12]}"
    target = f"{url}:${tag_variable}"
    describe = f"aws ecr describe-images --profile {profile} --region {region} --repository-name {repository} --image-ids imageDigest={digest}"
    inspect = f"docker image inspect --format '{{{{.Os}}}}/{{{{.Architecture}}}}' {source}"
    return [
        *entry_function(name, source, image["entry_check"]),
        f"{tag_variable}={tag}",
        f"{describe} >/dev/null 2>&1 || {{ docker pull --platform {PLATFORM} {source} "
        f'&& [ "$({inspect})" = {PLATFORM} ] && entry_check_{name} && docker tag {source} {target} && docker push {target}; }} '
        "|| exit 1   # skipped when ECR holds the digest under any tag",
        f"[ \"$({describe} --query 'imageDetails[0].imageDigest' --output text 2>/dev/null)\" = {digest} ] "
        f'|| {{ echo "{name}: ECR does not hold the pinned upstream digest" >&2; exit 1; }}   # the digest to record for {name} is {digest}',
    ]


class DhiLogin(NamedTuple):
    """The non-secret half of the dhi.io login: the Docker ID (the ``DHI_USERNAME`` setting of ``.env``) and the Secrets Manager name of the read token."""

    docker_id: str
    credential_id: str


def dhi_login(root: Path) -> DhiLogin:
    """The Docker ID and the token's secret name from the ``.env`` of ``root``; the name is the IAM variable's committed default when ``.env`` sets none.

    A missing ``.env`` or Docker ID setting stops with the bootstrap step that asks for it (``scripts.infrastructure.external_secrets``). No secret is read.
    """
    env = root / ".env"
    try:
        docker_id = load_docker_id(env)
        # The five names are validated together, after their defaults: a token setting that names the secret of another setting would sign in with that secret.
        named = secret_name_inputs(dict(dotenv_values(env, interpolate=False)))
        credential_id = (
            named.get(secret_store.DOCKER_READ_NAME_VARIABLE)
            or secret_store.terraform_variables(root / secret_store.VARIABLES)[secret_store.DOCKER_READ_NAME_VARIABLE]
        )
    except (ConfigurationError, KeyError, OSError) as error:
        raise ImagesError(
            str(error) if isinstance(error, ConfigurationError) else "the Docker read token's secret name has no default in infra/iam/variables.tf"
        ) from None
    return DhiLogin(docker_id, credential_id)


def dhi_sign_in(profile: str, region: str, login: DhiLogin) -> str:
    """The sign-in to dhi.io: the token is read from its Secrets Manager secret by the configured name, on standard input; the Docker ID is the setting.

    The owner creates the secret by hand. No value of a secret is in the plan.
    """
    shown = shlex.quote
    read = (
        f"aws secretsmanager get-secret-value --profile {profile} --region {region} --secret-id={shown(login.credential_id)} --query SecretString --output text"
    )
    return f"{read} | docker login dhi.io --username {shown(login.docker_id)} --password-stdin"


def login_for(config: dict[str, Any], only: list[str], root: Path) -> DhiLogin | None:
    """The dhi.io login when the chosen images include a build, else ``None``: a plan of mirrors only needs no ``.env``."""
    chosen = [image for name, image in config["images"].items() if not only or name in only]
    return dhi_login(root) if any(image["kind"] == "build" for image in chosen) else None


def plan(config: dict[str, Any], urls: dict[str, str], profile: str, region: str, only: list[str], login: DhiLogin | None = None) -> list[str]:
    """The commands for the chosen images, in order, as text lines; blocked images appear as comments.

    A plan that builds an image signs in to dhi.io first and so needs ``login``; without it the plan stops and names the bootstrap step that asks for the login.
    """
    images: dict[str, dict[str, Any]] = config["images"]
    unknown = [name for name in only if name not in images]
    if unknown:
        raise ImagesError(f"unknown image: {', '.join(unknown)}")
    chosen = {name: image for name, image in images.items() if not only or name in only}
    missing = [name for name, image in chosen.items() if image["kind"] != "blocked" and name not in urls]
    if missing:
        raise ImagesError(f"no repository URL for {', '.join(missing)}")
    registries = {urlsplit("//" + urls[name]).netloc for name, image in chosen.items() if image["kind"] != "blocked"}
    lines = [f"# Every image is {PLATFORM}. Run these from the repository root; the profile is named on each AWS command."]
    for registry in sorted(registries):
        lines.append(f"aws ecr get-login-password --profile {profile} --region {region} | docker login --username AWS --password-stdin {registry}")
    if any(image["kind"] == "build" for image in chosen.values()):
        if login is None:
            raise ImagesError(
                "a plan that builds an image needs the dhi.io login: run the bootstrap step .venv/bin/python -m scripts.infrastructure.external_secrets"
            )
        lines.append(
            dhi_sign_in(profile, region, login)
            + "   # the hardened base images refuse an anonymous pull; the token is the shared secret that the bootstrap step external_secrets names"
        )
        lines.append(".venv/bin/python -m scripts.quality.lock_env images   # writes the Git-ignored requirement files the Dockerfiles copy, from uv.lock")
    for name, image in chosen.items():
        lines.append("")
        if image["kind"] == "blocked":
            lines.append(f"# {name}: blocked. {image['arm64']}. Build an arm64 image from source or choose another route before this image is pushed.")
            continue
        lines.extend(image_lines(name, image, urls[name], profile, region))
    names = " ".join(f"{name}=sha256:<DIGEST>" for name, image in chosen.items() if image["kind"] != "blocked")
    lines.extend(["", f"# Then record the digests: .venv/bin/python -m scripts.infrastructure.push_images record {names}"])
    return lines


def require(config: dict[str, Any], args: argparse.Namespace, root: Path) -> int:
    """Exit zero when every named image has a recorded digest. Otherwise print the plan of the images without one and tell the owner to publish and record them
    and run the script again: a script that needs the images stops here instead of going on without them."""
    problems = check(config, root)
    if problems:
        sys.stderr.write("\n".join(problems) + "\n")
        return 1
    unknown = [name for name in args.only if name not in config["images"]]
    if unknown:
        raise ImagesError(f"unknown image: {', '.join(unknown)}")
    path = root / DIGESTS_FILE
    recorded = dict(json.loads(path.read_text(encoding="utf-8")).get("image_digests", {})) if path.exists() else {}
    missing = [name for name in args.only if name not in recorded]
    if not missing:
        sys.stdout.write(f"Recorded digests found for: {', '.join(args.only)}.\n")
        return 0
    login = login_for(config, missing, root)
    sys.stdout.write("\n".join(plan(config, repository_urls(args.repository_urls), args.profile, args.region, missing, login)) + "\n")
    sys.stderr.write(f"No digest is recorded for {', '.join(missing)}. Run the commands above, record the digests, then run the script again.\n")
    return 1


def write_atomically(path: Path, text: str) -> None:
    """Replace a file with the text through a temporary file in its folder."""
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=".images_", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(text)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def record(config: dict[str, Any], assignments: list[str], path: Path = DIGESTS, metadata_path: Path = METADATA) -> dict[str, str]:
    """Merge ``name=digest`` pairs into the variable file and the OpenMetadata ones also into the metadata image file; return the variable file's digests.

    An OpenMetadata image takes only the digest equal to its pin. Everything is checked before the first write, and a rerun writes the same bytes.
    """
    known: set[str] = {name for name, image in config["images"].items() if image["kind"] != "blocked"}
    current: dict[str, str] = {}
    if path.exists():
        current = dict(json.loads(path.read_text(encoding="utf-8")).get("image_digests", {}))
    for assignment in assignments:
        name, separator, digest = assignment.partition("=")
        if not separator or name not in known or not DIGEST.match(digest):
            raise ImagesError(f"{name or assignment}: use NAME=sha256:<64 hex digits> with an image that is not blocked")
        pin = str(config["images"][name].get("source", "")).rpartition("@")[2]
        if name in OPENMETADATA and digest != pin:
            raise ImagesError(f"{name}: the ECR digest {digest} differs from the pinned upstream digest {pin}; nothing was recorded")
        current[name] = digest
    texts = {path: json.dumps({"image_digests": dict(sorted(current.items()))}, indent=2) + "\n"}
    chosen = {name: current[name] for name in OPENMETADATA if name in current}
    if chosen and metadata_path.exists():
        document = json.loads(metadata_path.read_text(encoding="utf-8"))
        for name, digest in chosen.items():
            document["images"][OPENMETADATA[name]]["digest"] = digest
        texts[metadata_path] = json.dumps(document, indent=2, ensure_ascii=False) + "\n"
    for target, text in texts.items():
        write_atomically(target, text)
    return dict(sorted(current.items()))


def main(argv: list[str] | None = None) -> int:
    """Run one command and return the exit code."""
    cli = argparse.ArgumentParser(description=__doc__.split("\n", maxsplit=1)[0] if __doc__ else None)
    cli.add_argument("--root", type=Path, default=ROOT, help="the repository folder that holds the image files (a test passes a scratch copy)")
    commands = cli.add_subparsers(dest="command", required=True)
    checker = commands.add_parser("check", help="validate the image list offline")
    checker.add_argument("--require-resolved", action="store_true", help="also fail while an OpenMetadata digest is still TO_RESOLVE or the files disagree")
    planner = commands.add_parser("plan", help="print the build, push and digest commands")
    planner.add_argument("--repository-urls", type=Path, required=True)
    planner.add_argument("--profile", required=True)
    planner.add_argument("--region", required=True)
    planner.add_argument("--only", nargs="+", default=[])
    requirer = commands.add_parser("require", help="pass when every named image has a recorded digest, else print its plan and stop")
    requirer.add_argument("--repository-urls", type=Path, required=True)
    requirer.add_argument("--profile", required=True)
    requirer.add_argument("--region", required=True)
    requirer.add_argument("--only", nargs="+", required=True)
    recorder = commands.add_parser("record", help="merge pushed digests into the services variable file")
    recorder.add_argument("assignments", nargs="+")
    args = cli.parse_args(argv)
    root: Path = args.root
    try:
        config = load_config(root / CONFIG_FILE)
        if args.command == "check":
            problems = check(config, root)
            if args.require_resolved:
                problems += unresolved_problems(config, root)
            sys.stdout.write("\n".join(problems or ["The image list is valid."]) + "\n")
            return 1 if problems else 0
        if args.command == "plan":
            problems = check(config, root)
            if problems:
                sys.stderr.write("\n".join(problems) + "\n")
                return 1
            login = login_for(config, args.only, root)
            sys.stdout.write("\n".join(plan(config, repository_urls(args.repository_urls), args.profile, args.region, args.only, login)) + "\n")
            return 0
        if args.command == "require":
            return require(config, args, root)
        digests = record(config, args.assignments, root / DIGESTS_FILE, root / METADATA_FILE)
        sys.stdout.write(f"Recorded {len(digests)} digests in {DIGESTS_FILE}.\n")
        return 0
    except (ImagesError, OSError, ValueError) as error:
        sys.stderr.write(f"{error}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
