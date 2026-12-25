"""Plan the arm64 image build and ECR push for the AWS container host, and record the pushed digests; this script starts no program.

The coordinating agent runs the printed Docker and AWS commands, because only the launcher may call Docker. The commands, run from the repository root:

    .venv/bin/python -m scripts.infrastructure.push_images check [--require-resolved]
    .venv/bin/python -m scripts.infrastructure.push_images plan --repository-urls urls.json --profile <PROFILE> --region <REGION> [--only NAME ...]
    .venv/bin/python -m scripts.infrastructure.push_images repush (--platform-inputs inputs.json | --terraform-plan plan.json) \
        --repository-urls urls.json --profile <PROFILE> --region <REGION> [--phase preserve|delete|push|pull] [--copy-dir DIR] \
        [--expected-digests digests.json] [--kms-key-arn ARN] [--only NAME ...] [--dry-run]
    .venv/bin/python -m scripts.infrastructure.push_images urls --saved urls.json --current output.json --platform-inputs inputs.json
    .venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir DIR --expected-digests digests.json [--only NAME ...]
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

``repush`` prints the phases of a move of the repositories to another encryption, which ECR cannot change in place. ``preserve`` copies each image
out of ECR by its recorded digest into an archive (an OCI layout). ``delete`` deletes a repository only after ``copy-check`` proved its archive and only
while it is not in the target encryption (the key of ``--kms-key-arn``, or AES256 without it). ``push`` does nothing for an image whose recorded digest
ECR holds under any tag, else it pushes the proven copy, else a mirror from its source by the recorded digest or a new build. When ECR then holds
another digest, the script stops and names the ``record`` command that accepts it. ``pull`` removes the local names of an image and pulls it from ECR.
``urls`` completes the current output with the saved URLs of listed images: an apply that stopped halfway drops the URL of each deleted repository. It refuses
an image without a URL, with the commands that create its repository, and a URL that is not the one of its image.
Every repository must be the one that the platform inputs or the saved plan give for its image, in one account and region.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import sys
import tarfile
import tempfile
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import urlsplit

from dotenv import dotenv_values

from scripts.command_flags import Once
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
KEY_ARN = re.compile(r"^arn:aws:kms:([a-z]{2}(?:-[a-z]+)+-[0-9]+):([0-9]{12}):key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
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
# The platform inputs that name every repository, its account and its region, in the order of ``Identity``.
IDENTITY_KEYS = ("project_name", "environment", "expected_account_id", "aws_region")
PHASES = ("preserve", "delete", "push", "pull")
ENCRYPTION_QUERY = "repositories[0].encryptionConfiguration | [encryptionType || '', kmsKey || ''] | join(' ', @)"
CONTAINERD_STORE = "io.containerd.snapshotter"
NO_URL = "no repository URL for {}: the platform state holds no repository for it. Create it on the project key, then run the same script again:"
DOCUMENT_BYTES = 8 * 1024 * 1024
READ_BYTES = 1024 * 1024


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
    data = load_json_unique(path)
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


def load_json_unique(path: Path) -> Any:
    """Read JSON from ``path``, refusing duplicate keys inside any object."""

    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ImagesError(f"{path.name}: duplicate key {key}")
            result[key] = value
        return result

    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)


def expected_digests(path: Path) -> dict[str, str]:
    """Read expected image digests from ``images.auto.tfvars.json`` or a plain mapping."""
    data = load_json_unique(path)
    if isinstance(data, dict) and isinstance(data.get("image_digests"), dict):
        data = data["image_digests"]
    if not isinstance(data, dict):
        raise ImagesError(f"{path.name} must hold an object of image name to sha256 digest")
    digests: dict[str, str] = {}
    for name, value in data.items():
        if not isinstance(value, str) or not DIGEST.match(value):
            raise ImagesError(f"{path.name}: digest of {name} must match sha256:<64 hex digits>")
        digests[str(name)] = value
    return digests


class Identity(NamedTuple):
    """The deployment that owns the repositories: every repository name and URL of an image follows from it."""

    project: str
    environment: str
    account: str
    region: str

    def repository(self, name: str) -> str:
        return f"{self.project}_{name}_{self.environment}"

    def url(self, name: str) -> str:
        return f"{self.account}.dkr.ecr.{self.region}.amazonaws.com/{self.repository(name)}"


def identity_of(values: Any, source: str) -> Identity:
    """The identity from the four platform inputs. A missing or empty one is refused by name."""
    if not isinstance(values, dict):
        raise ImagesError(f"{source} must hold an object of platform inputs")
    missing = [key for key in IDENTITY_KEYS if not isinstance(values.get(key), str) or not values[key]]
    if missing:
        raise ImagesError(f"{source} does not name {', '.join(missing)}")
    return Identity(*(values[key] for key in IDENTITY_KEYS))


def read_plan(path: Path) -> tuple[Identity, dict[str, Any]]:
    """The identity and the root ``aws_ecr_repository.image`` changes by image name, from the ``terraform show -json`` form of a saved platform plan."""
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict) or not isinstance(document.get("resource_changes"), list) or not isinstance(document.get("variables"), dict):
        raise ImagesError(f"{path.name} must be a Terraform plan JSON object with variables and resource_changes")
    values = {name: item.get("value") for name, item in document["variables"].items() if isinstance(item, dict)}
    changes = {
        str(item.get("index")): item.get("change") or {}
        for item in document["resource_changes"]
        if (item.get("mode"), item.get("type"), item.get("name")) == ("managed", "aws_ecr_repository", "image")
        and not item.get("module_address")
        and not item.get("deposed")
    }
    return identity_of(values, path.name), changes


def plan_problem(name: str, change: dict[str, Any] | None, identity: Identity, kms_key_arn: str | None) -> str | None:
    """Why a plan does not give the image its repository, or None."""
    if change is None:
        return f'{name}: the Terraform plan holds no aws_ecr_repository.image["{name}"]'
    if change.get("actions") == ["delete"] or not isinstance(change.get("after"), dict):
        return f"{name}: the Terraform plan only deletes the repository"
    after = change["after"]
    if after.get("name") != identity.repository(name):
        return f"{name}: the Terraform plan names the repository {after.get('name')}, expected {identity.repository(name)}"
    blocks = after.get("encryption_configuration") or [{}]
    if kms_key_arn is not None and blocks[0].get("kms_key") != kms_key_arn:
        return f"{name}: the Terraform plan does not put the repository on {kms_key_arn}"
    return None


def create_lines(name: str) -> list[str]:
    """The wrapper commands that create the repository of one image on the project key: the one plan with a target that the wrapper applies."""
    wrapper, saved = "bash scripts/infrastructure/terraform.sh --platform --data-key-service registry", '"$PWD/plans/ecr_kms/missing.tfplan"'
    targets = " ".join(f"-target='{kind}.image[\"{name}\"]'" for kind in ("aws_ecr_repository", "aws_ecr_lifecycle_policy"))
    return [f"{wrapper} plan -no-color {targets} -out {saved}", f"{wrapper} apply {saved}"]


def url_problems(urls: dict[str, str], names: list[str], identity: Identity) -> list[str]:
    """Each URL that is not the one of its image. An image without a URL is refused with the commands that create its repository."""
    missing = [name for name in names if name not in urls]
    if missing:
        raise ImagesError("\n".join([NO_URL.format(", ".join(missing)), *(line for name in missing for line in create_lines(name))]))
    return [f"{name}: the repository URL is {urls[name]}, expected {identity.url(name)}" for name in names if urls[name] != identity.url(name)]


def repush_targets(
    config: dict[str, Any],
    urls: dict[str, str],
    region: str,
    only: list[str],
    expected: dict[str, str],
    identity: Identity,
    *,
    kms_key_arn: str | None = None,
    planned: dict[str, Any] | None = None,
) -> list[dict[str, str]]:
    """Validate and return the unique ordered targets for recreating and re-pushing ECR images.

    Each image is bound to one repository: its URL must be the one that the identity gives, and a plan must hold that image under its own index.
    """
    images: dict[str, dict[str, Any]] = config["images"]
    unknown = [name for name in only if name not in images]
    if unknown:
        raise ImagesError(f"unknown image: {', '.join(unknown)}")
    duplicates = sorted({name for name in only if only.count(name) > 1})
    if duplicates:
        raise ImagesError(f"duplicate image in --only: {', '.join(duplicates)}")
    blocked_only = [name for name in only if images[name]["kind"] == "blocked"]
    if blocked_only:
        raise ImagesError(f"blocked image cannot be re-pushed: {', '.join(blocked_only)}")

    pushable = {name for name, image in images.items() if image["kind"] != "blocked"}
    unplanned_urls = sorted(name for name in urls if name not in pushable)
    if unplanned_urls:
        raise ImagesError(f"unplanned repository: {', '.join(unplanned_urls)}")
    chosen_names = list(only) if only else [name for name in images if name in pushable]
    if not chosen_names:
        raise ImagesError("no images selected to re-push")
    problems = url_problems(urls, chosen_names, identity)
    if region != identity.region:
        raise ImagesError(f"--region {region} differs from the region {identity.region} of the platform inputs")
    if kms_key_arn is not None:
        key_match = KEY_ARN.match(kms_key_arn)
        if key_match is None:
            raise ImagesError("kms_key_arn must be a KMS key ARN (arn:aws:kms:REGION:ACCOUNT:key/UUID), not an alias")
        if key_match.groups() != (identity.region, identity.account):
            raise ImagesError(f"kms_key_arn {kms_key_arn} is not in the region {identity.region} and the account {identity.account} of the repositories")
    if planned is not None:
        problems += [problem for name in chosen_names if (problem := plan_problem(name, planned.get(name), identity, kms_key_arn))]
        extra = sorted(set(planned) - set(chosen_names))
        if extra and not only:
            problems.append(f"unplanned Terraform repositories not matched by images: {', '.join(extra)}")
    for name in chosen_names:
        digest = expected.get(name, "")
        pin = str(images[name].get("source", "")).rpartition("@")[2]
        if not DIGEST.match(digest):
            problems.append(f"{name}: missing or malformed expected digest")
        elif name in OPENMETADATA and digest != pin:
            problems.append(f"{name}: expected digest {digest} differs from pinned upstream digest {pin}")
    if problems:
        raise ImagesError("\n".join(problems))
    return [
        {"image": name, "repository": identity.repository(name), "url": urls[name], "expected_digest": expected[name], "kind": str(images[name]["kind"])}
        for name in chosen_names
    ]


class CopyError(ValueError):
    """An archive is not a whole copy of its image; the message names what is missing or differs."""


def read_copy(archive: tarfile.TarFile, members: dict[str, tarfile.TarInfo], name: str) -> bytes:
    """One JSON document of the archive."""
    member = members.get(name)
    stream = archive.extractfile(member) if member is not None else None
    if member is None or stream is None:
        raise CopyError(f"{name} is missing, so this is no OCI layout")
    if member.size > DOCUMENT_BYTES:
        raise CopyError(f"{name} is larger than {DOCUMENT_BYTES} bytes")
    return stream.read()


def check_blob(archive: tarfile.TarFile, members: dict[str, tarfile.TarInfo], descriptor: dict[str, Any], document: bool) -> None:
    """Check the size and the SHA-256 of a blob and, for an index or a manifest, of every blob that it names."""
    digest = str(descriptor["digest"])
    if not DIGEST.match(digest):
        raise CopyError(f"a descriptor names {digest}, which is no sha256 digest")
    member = members.get(f"blobs/sha256/{digest.removeprefix('sha256:')}")
    stream = archive.extractfile(member) if member is not None else None
    if member is None or stream is None:
        raise CopyError(f"the blob {digest} is missing")
    if member.size != descriptor["size"]:
        raise CopyError(f"the blob {digest} holds {member.size} bytes, expected {descriptor['size']}")
    actual = hashlib.sha256()
    while part := stream.read(READ_BYTES):
        actual.update(part)
    if f"sha256:{actual.hexdigest()}" != digest:
        raise CopyError(f"the bytes of the blob {digest} have another SHA-256")
    if not document:
        return
    content = json.loads(read_copy(archive, members, member.name))
    children = content["manifests"] if "manifests" in content else [content["config"], *content["layers"]]
    if not children:
        raise CopyError(f"the index {digest} names no image")
    for child in children:
        check_blob(archive, members, child, "manifests" in content)


def copy_problem(path: Path, expected: str) -> str | None:
    """Why the archive is not a whole OCI layout of the expected digest, or None. The archive is only read: nothing is extracted and no program starts."""
    if not path.is_file():
        return f"{path} does not exist"
    try:
        with tarfile.open(path, "r:") as archive:
            members = {member.name: member for member in archive if member.isfile()}
            read_copy(archive, members, "oci-layout")
            named = [item for item in json.loads(read_copy(archive, members, "index.json"))["manifests"] if item["digest"] == expected]
            if not named:
                return f"index.json of {path} does not name {expected}"
            check_blob(archive, members, named[0], True)
    except CopyError as error:
        return f"{path}: {error}"
    except (tarfile.TarError, OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        return f"{path} is no readable OCI layout ({type(error).__name__})"
    return None


def short(digest: str) -> str:
    return digest.removeprefix("sha256:")[:12]


def archive_name(name: str, digest: str) -> str:
    """The file name of the kept copy of one digest: a new digest gets its own archive beside the earlier one."""
    return f"{name}.{short(digest)}.tar"


def copy_check(config: dict[str, Any], folder: Path, expected: dict[str, str], only: list[str]) -> int:
    """Exit zero when every named image has a whole copy of its expected digest; every other image is named with its first problem."""
    names = only or [name for name, image in config["images"].items() if image["kind"] != "blocked"]
    unknown = [name for name in names if name not in expected or name not in config["images"]]
    if unknown:
        raise ImagesError(f"no expected digest for {', '.join(unknown)}")
    problems = [f"{name}: {problem}" for name in names if (problem := copy_problem(folder / archive_name(name, expected[name]), expected[name]))]
    sys.stderr.write("".join(f"{problem}\n" for problem in problems))
    if not problems:
        sys.stdout.write(f"Whole copies of the expected digests: {', '.join(names)}.\n")
    return 1 if problems else 0


class Printer(NamedTuple):
    """What every printed line of one ``repush`` needs: the AWS account, profile and region, the key, the copy folder and the file with the expected digests."""

    account: str
    profile: str
    region: str
    kms_key_arn: str | None
    copies: Path | None
    digests: Path

    def aws(self) -> str:
        return f"--profile {shlex.quote(self.profile)} --region {shlex.quote(self.region)}"

    def registry(self) -> str:
        return f"--registry-id {self.account} {self.aws()}"

    def caller(self) -> list[str]:
        """Stop unless the profile signs in to the account of the repositories."""
        return [
            f"ECR_CALLER=$(aws sts get-caller-identity --query Account --output text {self.aws()}) || exit 1",
            f'[ "$ECR_CALLER" = {self.account} ] || {{ echo "The project profile signs in to the account $ECR_CALLER, '
            f'but the repositories are in {self.account}. Nothing was changed." >&2; exit 1; }}',
        ]

    def archive(self, entry: dict[str, str]) -> str:
        return shlex.quote(str(self.copies / archive_name(entry["image"], entry["expected_digest"]))) if self.copies is not None else ""

    def check(self, name: str) -> str:
        """The command that proves the copy of one image."""
        folder, digests = shlex.quote(str(self.copies)), shlex.quote(str(self.digests))
        return f".venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir {folder} --expected-digests {digests} --only {name}"

    def encryption(self, repository: str) -> str:
        """Read the encryption of a repository into ``ECR_ENCRYPTION``."""
        return f'ECR_ENCRYPTION=$(ecr_read describe-repositories --repository-names {repository} --query "{ENCRYPTION_QUERY}") || exit 1'

    def digest(self, repository: str, image_id: str) -> str:
        """Read the digest that ECR holds for a digest or a tag into ``ECR_DIGEST``."""
        return f"ECR_DIGEST=$(ecr_read describe-images --repository-name {repository} --image-ids {image_id} --query 'imageDetails[0].imageDigest') || exit 1"

    def reader(self) -> list[str]:
        """The shell function that reads ECR. Only an answer that names an absent repository or image counts as absent: every other failure stops the script."""
        return [
            "ECR_ERROR=$(mktemp) || exit 1",
            "trap 'rm -f \"$ECR_ERROR\"' EXIT",
            "ecr_read() {   # prints the answer, or absent; a refused or failed call stops the script",
            f'  if ECR_ANSWER=$(aws ecr "$@" {self.registry()} --output text 2>"$ECR_ERROR"); then printf \'%s\\n\' "$ECR_ANSWER"; return 0; fi',
            "  if grep -qE '(Repository|Image)NotFoundException' \"$ECR_ERROR\"; then echo absent; return 0; fi",
            '  cat "$ECR_ERROR" >&2',
            "  return 1",
            "}",
        ]


def copy_name(entry: dict[str, str]) -> str:
    """The local name of the kept copy: it keeps the image out of an image prune and names it inside the archive."""
    return f"hai_copy/{entry['image']}:{short(entry['expected_digest'])}"


def source_by_digest(image: dict[str, Any], digest: str) -> str:
    """The source repository of a mirror with the recorded digest. The pin of the list can be an upstream index, which has another digest."""
    folder, separator, last = str(image["source"]).partition("@")[0].rpartition("/")
    return f"{folder}{separator}{last.partition(':')[0]}@{digest}"


def preserve_lines(entry: dict[str, str], image: dict[str, Any], printer: Printer) -> list[str]:
    """Copy one image from ECR into its archive by the recorded digest and prove the copy. A proven copy is left alone."""
    name, digest, copy, archive = entry["image"], entry["expected_digest"], copy_name(entry), printer.archive(entry)
    if entry["kind"] == "mirror":
        absent = f"COPY_SOURCE={source_by_digest(image, digest)}"
    else:
        absent = f'echo "{name}: ECR does not hold the recorded digest {digest} and a built image has no other source. Nothing was deleted." >&2; exit 1'
    return [
        f"if {printer.check(name)} 2>/dev/null; then :; else",
        f"  {printer.digest(entry['repository'], f'imageDigest={digest}')}",
        '  case "$ECR_DIGEST" in',
        f"    {digest}) COPY_SOURCE={entry['url']}@{digest} ;;",
        f"    absent) {absent} ;;",
        f'    *) echo "{name}: ECR answered $ECR_DIGEST for {digest}" >&2; exit 1 ;;',
        "  esac",
        '  docker pull "$COPY_SOURCE" || exit 1',
        f'  docker tag "$COPY_SOURCE" {copy} || exit 1',
        f"  docker save -o {archive}.part {copy} || exit 1",
        f"  mv {archive}.part {archive} || exit 1",
        f"  {printer.check(name)} || exit 1",
        "fi",
    ]


def delete_lines(entry: dict[str, str], printer: Printer) -> list[str]:
    """Delete one repository after the check of its copy, only when it exists and is not in the target encryption: the key when one is given, else AES256."""
    name, repository = entry["image"], entry["repository"]
    default, keyed = "AES256|'AES256 '", "'KMS arn:aws:kms:'*"
    target, others = (f"'KMS {printer.kms_key_arn}'", f"{default}|{keyed}") if printer.kms_key_arn is not None else (default, keyed)
    return [
        f"{printer.check(name)} || exit 1",
        printer.encryption(repository),
        'case "$ECR_ENCRYPTION" in',
        f'  absent) echo "{name}: the repository {repository} is deleted already" ;;',
        f'  {target}) echo "{name}: the repository {repository} has the target encryption already" ;;',
        f"  {others}) aws ecr delete-repository --force --repository-name {repository} {printer.registry()} >/dev/null || exit 1",
        f'    echo "{name}: the repository {repository} was deleted" ;;',
        f'  *) echo "{name}: the repository {repository} has the unknown encryption $ECR_ENCRYPTION. It was not deleted" >&2; exit 1 ;;',
        "esac",
    ]


def pull_lines(entry: dict[str, str], image: dict[str, Any]) -> list[str]:
    """Remove the local names of one image, prove that Docker holds the image under no name any more and pull it from ECR by the recorded digest. Docker
    deletes the content together with the last name. Only an answer that names no such image counts as gone."""
    name, digest, reference = entry["image"], entry["expected_digest"], f"{entry['url']}@{entry['expected_digest']}"
    names = [copy_name(entry), f"{entry['url']}:{image['tag']}-{short(digest)}", reference]
    if entry["kind"] == "mirror":
        names.append(source_by_digest(image, digest))
    return [
        f"for LOCAL_NAME in {' '.join(names)}; do",
        '  if docker image inspect --format \'{{.Id}}\' "$LOCAL_NAME" >/dev/null 2>&1; then docker image rm "$LOCAL_NAME" >/dev/null || exit 1; fi',
        "done",
        f"if docker image inspect --format '{{{{.Id}}}}' {digest} >/dev/null 2>\"$ECR_ERROR\"; then",
        f'  echo "{name}: another local name still holds {digest}, so a pull would prove nothing. Find it with: docker image ls --all --no-trunc" >&2; exit 1',
        "fi",
        'grep -qi \'no such image\' "$ECR_ERROR" || { cat "$ECR_ERROR" >&2; exit 1; }',
        f'docker pull {reference} || {{ echo "{name}: ECR did not serve the recorded digest" >&2; exit 1; }}',
    ]


def source_lines(entry: dict[str, str], image: dict[str, Any]) -> list[str]:
    """Get an image that has no copy: a mirror from its source by the recorded digest, a built image from its build. Sets ``IMAGE_LOCAL`` and ``IMAGE_TAG``."""
    name = entry["image"]
    if entry["kind"] == "mirror":
        local = source_by_digest(image, entry["expected_digest"])
        lines = [f"docker pull --platform {PLATFORM} {local} || exit 1"]
        suffix = short(entry["expected_digest"])
    else:
        local = str(image["local_tag"])
        contexts = " ".join(f"--build-context {key}={path}" for key, path in sorted(dict(image.get("build_contexts", {})).items()))
        dockerfile = f"-f {str(Path(str(image['context'])) / str(image['dockerfile']))} " if "dockerfile" in image else ""
        arguments = " ".join(f"--build-arg {key}={value}" for key, value in sorted(dict(image.get("build_args", {})).items()))
        build = f"docker build --platform {PLATFORM} --tag {local} {dockerfile}{contexts} {arguments} {image['context']}"
        lines = [".venv/bin/python -m scripts.quality.lock_env images || exit 1", f"{re.sub(' +', ' ', build)} || exit 1"]
        suffix = f"$(docker image inspect --format '{{{{.Id}}}}' {local} | sed 's/^sha256://' | cut -c1-12)"
    inspect = f"docker image inspect --format '{{{{.Os}}}}/{{{{.Architecture}}}}' {local}"
    return [
        *lines,
        f'[ "$({inspect})" = {PLATFORM} ] || {{ echo "{name}: image platform is not {PLATFORM}" >&2; exit 1; }}',
        *entry_function(name, local, image["entry_check"]),
        f"entry_check_{name} || exit 1",
        f"IMAGE_LOCAL={local}",
        f"IMAGE_TAG={image['tag']}-{suffix}",
    ]


def push_lines(entry: dict[str, str], image: dict[str, Any], printer: Printer) -> list[str]:
    """Push one image unless ECR holds its recorded digest under any tag: from its proven copy, else from its source. Another digest stops the script."""
    name, repository, digest = entry["image"], entry["repository"], entry["expected_digest"]
    lines: list[str] = []
    if printer.kms_key_arn is not None:
        lines += [
            printer.encryption(repository),
            f'[ "$ECR_ENCRYPTION" = "KMS {printer.kms_key_arn}" ] || '
            f"{{ echo \"{name}: repository {repository} encryption '$ECR_ENCRYPTION' differs from KMS {printer.kms_key_arn}\" >&2; exit 1; }}",
        ]
    obtain = source_lines(entry, image)
    if printer.copies is not None:
        loaded = [f"docker load -i {printer.archive(entry)} || exit 1", f"IMAGE_LOCAL={copy_name(entry)}", f"IMAGE_TAG={image['tag']}-{short(digest)}"]
        obtain = [f"if {printer.check(name)}; then", *loaded, "else", *obtain, "fi"]
    accept = f". To accept it, run: .venv/bin/python -m scripts.infrastructure.push_images record {name}=$ECR_DIGEST"
    refusal = f"{name}: ECR holds $ECR_DIGEST, not the recorded digest {digest}{'' if image.get('read_back') == 'equal' else accept}"
    return [
        *lines,
        printer.digest(repository, f"imageDigest={digest}"),
        f'if [ "$ECR_DIGEST" = {digest} ]; then echo "{name}: ECR holds the recorded digest"; else',
        *obtain,
        printer.digest(repository, 'imageTag="$IMAGE_TAG"'),
        'if [ "$ECR_DIGEST" = absent ]; then   # the repository is immutable: a tag is pushed once',
        f'docker tag "$IMAGE_LOCAL" {entry["url"]}:"$IMAGE_TAG" && docker push {entry["url"]}:"$IMAGE_TAG" || exit 1',
        printer.digest(repository, 'imageTag="$IMAGE_TAG"'),
        "fi",
        f'[ "$ECR_DIGEST" != absent ] || {{ echo "{name}: ECR does not hold the pushed tag $IMAGE_TAG" >&2; exit 1; }}',
        f'[ "$ECR_DIGEST" = {digest} ] || {{ echo "{refusal}" >&2; exit 1; }}',
        "fi",
    ]


def preserve_start(entries: list[dict[str, str]], printer: Printer) -> list[str]:
    """What a copy run needs first: the containerd image store, the folder and the sizes to compare with the free space."""
    folder = shlex.quote(str(printer.copies))
    sizes = [
        f"ECR_SIZE=$(ecr_read describe-images --repository-name {entry['repository']} --query 'sum(imageDetails[].imageSizeInBytes)') || exit 1; "
        f'echo "{entry["image"]}: ECR holds $ECR_SIZE bytes"'
        for entry in entries
    ]
    return [
        f"docker info --format '{{{{.DriverStatus}}}}' | grep -qF {CONTAINERD_STORE} || {{ echo "
        '"Docker does not use the containerd image store, so docker save would not keep the exact digest. Nothing was copied." >&2; exit 1; }',
        f"mkdir -p {folder} || exit 1",
        *sizes,
        f"df -h {folder}",
    ]


def repush_lines(config: dict[str, Any], entries: list[dict[str, str]], phase: str, printer: Printer) -> list[str]:
    """The commands of one phase for the validated entries, for plain ``sh``: every line that fails ends the script."""
    lines = [f"# {phase} {len(entries)} {PLATFORM} images. Run from the repository root with sh. A second run changes nothing that is done."]
    lines += [*printer.caller(), *printer.reader()]
    if phase == "preserve":
        lines += preserve_start(entries, printer)
    if phase != "delete":
        for registry in sorted({urlsplit("//" + entry["url"]).netloc for entry in entries}):
            lines.append(f"aws ecr get-login-password {printer.aws()} | docker login --username AWS --password-stdin {registry} || exit 1")
    for entry in entries:
        image = config["images"][entry["image"]]
        lines.append("")
        if phase == "preserve":
            lines += preserve_lines(entry, image, printer)
        elif phase == "delete":
            lines += delete_lines(entry, printer)
        elif phase == "pull":
            lines += pull_lines(entry, image)
        else:
            lines += push_lines(entry, image, printer)
    return lines


def repush(config: dict[str, Any], args: argparse.Namespace, root: Path) -> int:
    """Validate every repository against its identity, then print the inventory (``--dry-run``) or the script of one phase."""
    problems = check(config, root)
    if problems:
        sys.stderr.write("\n".join(problems) + "\n")
        return 1
    planned = None
    if args.terraform_plan is not None:
        identity, planned = read_plan(args.terraform_plan)
    else:
        identity = identity_of(load_json_unique(args.platform_inputs), args.platform_inputs.name)
    digests_path = args.expected_digests or root / DIGESTS_FILE
    urls, digests = repository_urls(args.repository_urls), expected_digests(digests_path)
    entries = repush_targets(config, urls, args.region, args.only, digests, identity, kms_key_arn=args.kms_key_arn, planned=planned)
    if args.dry_run:
        summary = {"dry_run": True, "region": args.region, "kms_key_arn": args.kms_key_arn, "count": len(entries), "entries": entries}
        sys.stdout.write(json.dumps(summary, indent=2) + "\n")
        return 0
    printer = Printer(identity.account, args.profile, args.region, args.kms_key_arn, args.copy_dir, digests_path)
    sys.stdout.write("\n".join(repush_lines(config, entries, args.phase, printer)) + "\n")
    return 0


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


def joined_urls(config: dict[str, Any], saved: Path, current: Path, identity: Identity) -> dict[str, str]:
    """The current repository URLs, with the saved URL of each listed image that the current ones lack: an apply that stopped halfway drops it. Every image
    needs a URL, each one must be the one that the identity gives, and a current URL of an image that is not in the list is refused."""
    names = [name for name, image in config["images"].items() if image["kind"] != "blocked"]
    kept = repository_urls(saved) if saved.exists() else {}
    found = repository_urls(current)
    urls = {name: url for name, url in kept.items() if name in names} | found
    unlisted = [f"{name}: the repository URL {url} belongs to no image of the list" for name, url in found.items() if name not in names]
    problems = unlisted + url_problems(urls, names, identity)
    if problems:
        raise ImagesError("\n".join(problems))
    return urls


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
    planner.add_argument("--only", action="extend", nargs="+", default=[])
    requirer = commands.add_parser("require", help="pass when every named image has a recorded digest, else print its plan and stop")
    requirer.add_argument("--repository-urls", type=Path, required=True)
    requirer.add_argument("--profile", required=True)
    requirer.add_argument("--region", required=True)
    requirer.add_argument("--only", action="extend", nargs="+", required=True)
    recorder = commands.add_parser("record", help="merge pushed digests into the services variable file")
    recorder.add_argument("assignments", nargs="+")
    joiner = commands.add_parser("urls", help="print the current repository URLs, completed with the saved ones")
    joiner.add_argument("--saved", type=Path, required=True)
    joiner.add_argument("--current", type=Path, required=True)
    joiner.add_argument("--platform-inputs", type=Path, required=True, help="the rendered platform inputs: they name the repository of every image")
    copier = commands.add_parser("copy-check", help="prove offline that each archive is a whole copy of the expected digest")
    copier.add_argument("--copy-dir", type=Path, required=True)
    copier.add_argument("--expected-digests", type=Path, required=True)
    copier.add_argument("--only", action="extend", nargs="+", default=[])
    repusher = commands.add_parser("repush", help="print one phase of the move of the ECR repositories to another encryption, or its inventory")
    repusher.add_argument("--repository-urls", type=Path, required=True)
    repusher.add_argument("--expected-digests", type=Path, default=None)
    repusher.add_argument("--kms-key-arn", default=None)
    identity = repusher.add_mutually_exclusive_group(required=True)
    identity.add_argument("--terraform-plan", type=Path, help="the saved platform plan as JSON: it names every repository and its change")
    identity.add_argument("--platform-inputs", type=Path, help="the rendered platform inputs: they name every repository")
    repusher.add_argument("--phase", action=Once, choices=PHASES, default="push")
    repusher.add_argument("--copy-dir", type=Path, help="the folder of the image archives (needed to preserve and to delete)")
    repusher.add_argument("--profile", required=True)
    repusher.add_argument("--region", required=True)
    repusher.add_argument("--only", action="extend", nargs="+", default=[])
    repusher.add_argument("--dry-run", action="store_true")
    args = cli.parse_args(argv)
    if args.command == "repush" and args.phase in ("preserve", "delete") and args.copy_dir is None:
        repusher.error(f"--phase {args.phase} needs --copy-dir")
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
        if args.command == "urls":
            owner = identity_of(load_json_unique(args.platform_inputs), args.platform_inputs.name)
            sys.stdout.write(json.dumps(joined_urls(config, args.saved, args.current, owner), indent=2, sort_keys=True) + "\n")
            return 0
        if args.command == "require":
            return require(config, args, root)
        if args.command == "repush":
            return repush(config, args, root)
        if args.command == "copy-check":
            return copy_check(config, args.copy_dir, expected_digests(args.expected_digests), args.only)
        digests = record(config, args.assignments, root / DIGESTS_FILE, root / METADATA_FILE)
        sys.stdout.write(f"Recorded {len(digests)} digests in {DIGESTS_FILE}.\n")
        return 0
    except (ImagesError, OSError, ValueError) as error:
        sys.stderr.write(f"{error}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
