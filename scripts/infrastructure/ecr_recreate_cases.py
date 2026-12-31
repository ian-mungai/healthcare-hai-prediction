"""Run the printed ``push_images repush`` scripts and the owner scripts ``ecr_recreate.sh`` and ``ecr_recreate_rollback.sh`` against stand-in tools, stop them
after every change and run them again.

Each case builds a scratch repository root with a short image list, the real ``push_images`` and ``image_digest_check`` and the tools of
``ecr_recreate_stand_ins`` first on the PATH. A run that was stopped must be finished by the same command, with one deletion per repository and never one
without a proven copy. ``Scratch.observed`` is the one description of the recovery state: every file that a later run reads and every part of the world that a
tool writes. The comparison "nothing was changed", the merge of equal stops and the end check all take it.

``after_stops`` takes the state after every single change of one script and runs the move and the way back from each: a run ends with one digest everywhere, or
the move refuses because the way back holds the launches. ``failed_reads`` fails every read of step 0 in the same states and ``every_stop`` stops one run after
the other at each kind of change. These groups use six images: two mirrors of an upstream index (``postgres``, which moves alone, and ``redis``), a built image
(``model_api``) and the three mirrors that equal their pin (OpenMetadata). ``cases`` checks that these are all kinds of the real list. Other scenes use nine.

In the name of a check, the text before `` :: `` is fixed and the rest shows what was seen. Every command that the owner scripts ran is returned, so the caller
gives each one to its real parser. The planted defects are changes to the script text, and each one names the first check that must fail.
``tests/test_kms_ecr.py`` uses the same scratch root for the single phases.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import re
import shutil
import sys
import tempfile
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

from scripts.infrastructure import ecr_recreate_stand_ins as world
from scripts.infrastructure import push_images
from scripts.process import LaunchPool, run_command

ROOT = Path(__file__).resolve().parents[2]
SCRIPT, ROLLBACK = "ecr_recreate.sh", "ecr_recreate_rollback.sh"
OWNER = "scripts/infrastructure/owner"
STAND_INS = Path(world.__file__).resolve()
# The two real programs and every module of the repository that they import.
REAL_CODE = (
    "scripts/data_key.py",
    "scripts/command_flags.py",
    "scripts/process.py",
    "orchestration/__init__.py",
    "orchestration/interface.py",
    "scripts/project_names.py",
    "scripts/sdk_logs.py",
    "scripts/infrastructure/push_images.py",
    "scripts/infrastructure/image_digest_check.py",
    "scripts/infrastructure/render_project_config.py",
    "scripts/infrastructure/aws_answers.py",
    "scripts/infrastructure/secret_store.py",
    "scripts/quality/dockerfile_reader.py",
)
CONTAINERD, OVERLAY = "io.containerd.snapshotter.v1", "overlay2"
SCENES_AT_ONCE = 4
MIRRORS = {"postgres": "postgres:17", "redis": "redis:7.2", "polaris": "apache/polaris:1.8.0"}
UPSTREAM = {
    "openmetadata_server": "openmetadata/server",
    "openmetadata_ingestion": "openmetadata/ingestion",
    "openmetadata_search": "opensearchproject/opensearch",
}
BUILDS = ("polaris_admin", "airflow", "model_api")
NAMES = (*MIRRORS, *BUILDS, *UPSTREAM)
GROUP_NAMES = ("postgres", "redis", "model_api", *UPSTREAM)
# The commands that change something. A read, a plan and a confirmation change nothing.
CHANGES = re.compile(
    r"^aws (ecr delete-|autoscaling set-|ssm delete-)|^docker (push|save|load|build|pull) |^wrapper .* apply "
    r"|services_apply (hold|resolve)|host_session (stop|start|refresh)"
)
# Changes that the stops of each script must hold, in the order of a run, so that a group cannot pass without them.
SERVICES_STOPS = ("apply_jobs", "capacity", "touch refresh_pending", "apply_services", "refresh", "rm refresh_pending")
CREATED_STOPS = ("delete_redis", "apply_repository_redis", "apply_policy_redis", "apply_platform")
LOADED_STOPS = ("load", "tag")
RECORD_STOPS = ("mv urls.json", "hold", "mv images.auto.tfvars.json", "mv rollback_first_digests.json", "stop")
CANARY_STOPS = ("delete_postgres", "apply_canary", *LOADED_STOPS, "push_postgres", "untag", "pull")
STOPS = {
    (SCRIPT, False): (
        *("mv urls.json", "cp first_digests.json", "hold", "stop", "pull", "tag", "save", "mv redis"),
        *(*CANARY_STOPS, *CREATED_STOPS, *LOADED_STOPS, "push_redis", "start", "resolve"),
    ),
    (SCRIPT, True): ("mv model_api", "untag", *LOADED_STOPS, "push_openmetadata_search", *SERVICES_STOPS),
    (ROLLBACK, False): (*RECORD_STOPS, *CREATED_STOPS, *LOADED_STOPS, "push_postgres", "push_redis", "start", "resolve"),
    (ROLLBACK, True): (*RECORD_STOPS, *LOADED_STOPS, "push_model_api", *SERVICES_STOPS),
}
END = {SCRIPT: "Every repository is on the project key.", ROLLBACK: "No repository is on a key and every definition names a recorded digest."}
STOP_PARTS = {(SCRIPT, False): 6, (SCRIPT, True): 2, (ROLLBACK, False): 3, (ROLLBACK, True): 3}
FIRST, PENDING, PUT_BACK = (f"plans/ecr_kms/{name}" for name in ("first_digests.json", "refresh_pending", "rollback_first_digests.json"))
SAVED = "plans/ecr_kms/urls.json"
# The recovery state. The copies belong to it too. ``Scratch.save`` refuses a world with a part that neither list names.
PERSISTENT = (push_images.DIGESTS_FILE, FIRST, PUT_BACK, PENDING, SAVED)
WRITTEN = ("repositories", "state", "local", "builds", "host", "prepared", "hold", "lock", "jobs", "services", "deleted", "violations")
SET_BY_A_SCENE = ("images", "caller", "sources", "store", "push_changes", "fails", "loses", "rm_fails", "docker_down", "unstable", "answers", "break")
# The parts of the recovery state that ``ends`` leaves free, each with its reason.
FREE_AT_END = {
    "local": "a pull and a load leave images in the local store, and every check of an image reads the registry",
    "builds": "a counter of the stand-in, and a scene that must build nothing looks at the calls",
    "deleted": "it depends on the start: settled and deleted_once compare it with the repositories of the start",
    FIRST: "it depends on the start: settled compares it with the first record of the start",
    PUT_BACK: "it depends on the start: settled compares it with the first record of the start",
    world.COPIES: "it depends on the start: settled compares each copy of the start",
}
SAVED_LIST = "the saved address list names every image with its own repository, or nothing was ever deleted"
ADVICE = "make its lifecycle policy expire an older image"
BACK_REASON = "ECR repositories go back to AES256"
# The reads of step 0. The last image fails, so that in a halfway state another image is missing at the same time.
READS = (
    "output -json ecr_repository_urls",
    "get-caller-identity",
    "services_apply status",
    *(f"describe-{kind} .*search" for kind in ("repositories", "images")),
)


class Scratch:
    """A scratch repository root: images recorded in AES256 repositories, a running host and services on those digests."""

    def __init__(self, root: Path, scripts: dict[str, str] | None = None, names: tuple[str, ...] = NAMES) -> None:
        self.root, self.output, self.made, self.names = root, "", [""], names
        self.stand = root / "stand_in"
        self.stand.mkdir()
        self.file, self.copies, self.urls = self.stand / "world.json", root / world.COPIES, root / "urls.json"
        python = f'"{sys.executable}" -I -S "{STAND_INS}"'
        selecting = f'"{sys.executable}" -I -B "{STAND_INS}"'
        for tool in ("aws", "docker", "terraform"):
            self.write(f"bin/{tool}", f'#!/bin/sh\nexec {python} {tool} "$@"\n', 0o755)
        # A short real wait: with none, the 60 waits of the start check can end before the stand-in Docker does, and the check reports a run past its deadline.
        self.write("bin/sleep", "#!/bin/sh\nexec /bin/sleep 0.1\n", 0o755)
        for tool in ("cp", "mv", "rm", "touch"):
            changed = f'PATH=/usr/bin:/bin {tool} "$@" || exit\ncase "$*" in *plans/ecr_kms/*) exec {python} file {tool} "$@" ;; esac\n'
            self.write(f"bin/{tool}", f"#!/bin/sh\n{changed}", 0o755)
        # The wrapper has no execute bit, as in the repository, so a call without bash fails.
        self.write("scripts/infrastructure/terraform.sh", f'exec {selecting} wrapper "$@"\n')
        real = f'{python} log python "$@"; exec "{sys.executable}" -B "$@"'
        modules = "scripts.infrastructure.push_images | scripts.infrastructure.image_digest_check"
        self.write(".venv/bin/python", f'#!/bin/sh\ncase "$2" in\n  {modules}) {real} ;;\n  *) exec {selecting} python "$@" ;;\nesac\n', 0o755)
        for name in REAL_CODE:
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, root / name)
        for name, text in (scripts or {}).items():
            self.write(f"{OWNER}/{name}", text)
        blobs = self.stand / "blobs"
        self.digests = {name: world.make_image(blobs, name, "recorded", name in BUILDS) for name in names}
        self.pins = {name: world.make_image(blobs, name, "upstream index", True) for name in MIRRORS}
        self.write_images()
        self.record(self.digests)
        sources = {location.partition(":")[0]: [self.digests[name], self.pins[name]] for name, location in MIRRORS.items() if name in names}
        sources |= {f"docker.io/{location}": [self.digests[name]] for name, location in UPSTREAM.items()}
        self.save(
            {
                "images": list(names),
                "repositories": {world.repository_of(name): self.repository(name) for name in names},
                "state": {world.repository_of(name): {"encryption": world.AES256, "policy": True} for name in names},
                "caller": world.ACCOUNT,
                "sources": sources,
                "local": {},
                "store": CONTAINERD,
                "push_changes": {},
                "builds": 0,
                "fails": None,
                "loses": None,
                "rm_fails": False,
                "docker_down": False,
                "unstable": False,
                "host": True,
                "prepared": 1,
                "hold": "clear",
                "lock": None,
                "jobs": dict(self.digests),
                "services": dict(self.digests),
                "deleted": [],
                "violations": [],
                "answers": "yes",
                "break": None,
            }
        )
        self.urls.write_text(json.dumps({name: self.url(name) for name in names}), encoding="utf-8")

    def write(self, name: str, text: str, mode: int = 0o644) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        path.chmod(mode)

    def write_images(self) -> None:
        """The image list with its build contexts, the pins of the local stack and the metadata image file. ``push_images check`` asks for one entry per image
        of the services stack, so one that this root leaves out is a blocked entry, which has no repository."""
        common = {"arm64": "yes", "runs_as": "1000", "repository_group": "always"}
        images: dict[str, Any] = {}
        for name, location in MIRRORS.items():
            entry: dict[str, Any] = {"program": name, "arguments": ["--version"], "expect": f"{name} version"}
            images[name] = {**common, "kind": "mirror", "tag": "1-arm64", "source": f"{location}@{self.pins[name]}", "entry_check": entry}
        for name in BUILDS:
            self.write(f"services/{name}/Dockerfile", f"FROM python:3.13@{self.pins['postgres']}\n")
            entry = {"modules": ["json"]}
            images[name] = {**common, "kind": "build", "tag": "1-arm64", "context": f"services/{name}", "local_tag": f"hai-{name}:1", "entry_check": entry}
        metadata = {}
        for name, location in UPSTREAM.items():
            key, entry = push_images.OPENMETADATA[name], {"program": name, "expect": name}
            fields = {"kind": "mirror", "tag": "2.0.7-arm64", "source": f"docker.io/{location}@{self.digests[name]}", "metadata_image": key}
            images[name] = {**common, **fields, "read_back": "equal", "local_reference": False, "entry_check": entry}
            metadata[key] = {"upstream": f"docker.io/{location}", "release": "2.0.7", "digest": self.digests[name]}
        for name in sorted(set(push_images.SERVICE_IMAGES) - set(self.names)):
            images[name] = {**common, "kind": "blocked", "tag": "1", "source": f"{name}@{self.pins['postgres']}", "local_reference": False}
        self.write(push_images.CONFIG_FILE, json.dumps({"platform": push_images.PLATFORM, "images": images}))
        self.write(push_images.METADATA_FILE, json.dumps({"images": metadata}))
        self.write("docker-compose.yaml", "".join(f"image: {images[name]['source']}\n" for name in MIRRORS))
        (self.root / "infra/platform").mkdir(parents=True, exist_ok=True)

    def repository(self, name: str, encryption: str = world.AES256, digest: str | None = None) -> dict[str, Any]:
        """A repository that holds one image under the tag of an older build."""
        return {"encryption": encryption, "policy": True, "images": [{"digest": digest or self.digests[name], "tag": "1-arm64-older"}]}

    @staticmethod
    def url(name: str) -> str:
        return f"{world.REGISTRY}/{world.repository_of(name)}"

    def record(self, digests: dict[str, str]) -> None:
        self.write(push_images.DIGESTS_FILE, json.dumps({"image_digests": digests}))

    def recorded(self) -> dict[str, str]:
        found: dict[str, str] = json.loads((self.root / push_images.DIGESTS_FILE).read_text())["image_digests"]
        return found

    def read(self) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(self.file.read_text())
        return document

    def save(self, document: dict[str, Any]) -> None:
        unnamed = set(document) ^ {*WRITTEN, *SET_BY_A_SCENE}
        if unnamed:
            raise ValueError(f"name each part of the world in WRITTEN or SET_BY_A_SCENE: {sorted(unnamed)}")
        self.file.write_text(json.dumps(document))

    def set(self, **changes: Any) -> None:
        self.save({**self.read(), **changes})

    def set_repository(self, name: str, row: dict[str, Any] | None) -> None:
        """Replace one repository, or remove it when ``row`` is None."""
        document = self.read()
        for part in ("repositories", "state"):
            document[part].pop(world.repository_of(name), None)
        if row is not None:
            document["repositories"][world.repository_of(name)] = row
            document["state"][world.repository_of(name)] = {"encryption": row["encryption"], "policy": row["policy"]}
        self.save(document)

    def observed(self) -> dict[str, Any]:
        """The recovery state: every file that a later run reads and every part of the world that a tool writes."""
        files = {str(path.relative_to(self.root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in persistent(self.root)}
        return {"files": files} | {part: value for part, value in self.read().items() if part in WRITTEN}

    def restore(self, stop: Path) -> None:
        """Put the scratch root in the recovery state that a stop kept. No other file under ``plans`` comes back, so a run that reads one fails."""
        shutil.rmtree(self.root / "plans", ignore_errors=True)
        for path in persistent(stop):
            target = self.root / path.relative_to(stop)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
        shutil.copy2(stop / "world.json", self.file)
        self.set(push_changes={})

    def calls(self) -> list[str]:
        log = self.stand / "calls.log"
        return log.read_text(encoding="utf-8").splitlines() if log.exists() else []

    def plan_file(self, names: tuple[str, ...] = NAMES, keyed: bool = True) -> Path:
        """A saved platform plan as JSON that creates the repositories of ``names``."""
        path = self.root / "plan.json"
        changes = [["aws_ecr_repository", name] for name in names]
        path.write_text(json.dumps(world.plan_document({"images": list(names), "changes": changes, "keyed": keyed})), encoding="utf-8")
        return path

    def repush(self, *arguments: str) -> tuple[int, str, str]:
        """``push_images repush`` over the current record: its exit status, the printed script and the errors."""
        fixed = ["--repository-urls", str(self.urls), "--expected-digests", str(self.root / push_images.DIGESTS_FILE)]
        return command(self.root, "repush", *fixed, "--profile", world.PROFILE, "--region", world.REGION, *arguments)

    def start(self, script: str) -> int:
        environment = {"PATH": f"{self.root / 'bin'}:/usr/bin:/bin", "HOME": str(self.root), "ECR_STAND_IN_WORLD": str(self.file)}
        self.write("call.sh", script)
        result = run_command("bash", ["call.sh"], cwd=self.root, env=environment, timeout=240, own_session=True)
        self.output = result.stdout + result.stderr
        return result.returncode

    def sh(self, text: str) -> tuple[int, list[str]]:
        """Run a printed script with plain ``sh`` and return its exit status and its calls."""
        self.write("printed.sh", text)
        before = len(self.calls())
        return self.start("sh printed.sh\n"), self.calls()[before:]

    def run(self, stop_after: str | None = None, name: str = SCRIPT) -> tuple[int, list[str]]:
        """Run an owner script with typed answers and return its exit status and the calls that change something."""
        self.set(**{"break": stop_after})
        before = len(self.calls())
        pipe = "rm -f answers.fifo; mkfifo answers.fifo; set -o pipefail\n"
        code = self.start(f'{pipe}bash {OWNER}/{name} < answers.fifo 2>&1 | "{sys.executable}" -I -S "{STAND_INS}" answer > answers.fifo\n')
        printed = self.stand / "output.txt"
        self.output = printed.read_text(encoding="utf-8") if printed.exists() else self.output
        self.made = self.calls()[before:]
        return code, [call for call in self.made if CHANGES.search(f"{call} ")]

    def back(self, stop_after: str | None = None) -> tuple[int, list[str]]:
        """Run the way back."""
        return self.run(stop_after, ROLLBACK)

    def archive(self, name: str, digest: str) -> Path:
        """Write the whole copy of one digest under its own name."""
        self.copies.mkdir(parents=True, exist_ok=True)
        path = self.copies / f"{name}.{digest[7:19]}.tar"
        world.write_archive(path, self.stand / "blobs", digest, f"hai_copy/{name}:{digest[7:19]}")
        return path

    def on_the_key(self, new: bool) -> dict[str, str]:
        """Put the scratch root where a finished move leaves it and return its digests: every repository on the key, every copy written and the first record
        kept. With ``new``, model_api has another digest, which is recorded and applied."""
        digests = {**self.digests, **({"model_api": world.make_image(self.stand / "blobs", "model_api", "another", True)} if new else {})}
        for name, digest in digests.items():
            self.set_repository(name, self.repository(name, world.KEY, digest))
            for kept in {digest, self.digests[name]}:
                self.archive(name, kept)
        self.write(FIRST, (self.root / push_images.DIGESTS_FILE).read_text(encoding="utf-8"))
        self.write(SAVED, self.urls.read_text(encoding="utf-8"))
        self.record(digests)
        self.set(jobs=dict(digests), services=dict(digests))
        return digests


def persistent(root: Path) -> list[Path]:
    """The files of the recovery state that exist under a root."""
    return [path for path in (*(root / name for name in PERSISTENT), *sorted((root / world.COPIES).glob("*.tar"))) if path.exists()]


def command(root: Path, *arguments: str) -> tuple[int, str, str]:
    """Run one ``push_images`` command over a repository root and return its exit status, output and errors."""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = push_images.main(["--root", str(root), *arguments])
        except SystemExit as stop:
            code = stop.code if isinstance(stop.code, int) else 1
    return code, out.getvalue(), err.getvalue()


def ends(scratch: Scratch, key: str, digests: dict[str, str]) -> dict[str, bool]:
    """What holds after a finished run, by name. ``FREE_AT_END`` names the parts of the recovery state that it leaves free."""
    seen, row = scratch.observed(), {"encryption": key, "policy": True}
    exact = {world.repository_of(name): row for name in scratch.names}
    held = {name: [item["digest"] for item in found["images"]] for name, found in seen["repositories"].items()}
    saved = json.loads((scratch.root / SAVED).read_text(encoding="utf-8")) if SAVED in seen["files"] else None
    return {
        "exactly the repositories of the images exist with the target encryption and policy, in ECR and in the state": exact
        == {name: {part: found[part] for part in row} for name, found in seen["repositories"].items()}
        == seen["state"],
        "ECR holds the recorded digest of every image": all(digests[name] in held.get(world.repository_of(name), []) for name in scratch.names),
        "the record names the digests of this direction": scratch.recorded() == digests,
        "the jobs and the services name the recorded digests": seen["services"] == seen["jobs"] == scratch.recorded(),
        "nothing is deleted without a proven copy": not seen["violations"],
        "the host runs and is prepared": seen["host"] and seen["prepared"] > 0,
        "no hold, no lock and no open refresh is left": seen["hold"] == "clear" and seen["lock"] is None and PENDING not in seen["files"],
        SAVED_LIST: saved == {name: scratch.url(name) for name in scratch.names} or (saved is None and not seen["deleted"]),
    }


def deleted_once(scratch: Scratch) -> bool:
    return sorted(scratch.read()["deleted"]) == sorted(world.repository_of(name) for name in scratch.names)


def host_stops(scratch: Scratch) -> int:
    return sum("host_session stop" in call for call in scratch.calls())


def once_more(scratch: Scratch, name: str = SCRIPT) -> tuple[bool, list[str]]:
    """Run a script again after its end: whether it finishes and changes no part of the recovery state, and the calls that change something."""
    before = scratch.observed()
    code, calls = scratch.run(None, name)
    return code == 0 and not calls and before == scratch.observed(), calls


def stopped(scratch: Scratch, step: str, name: str = SCRIPT) -> dict[str, bool]:
    """Stop a run right after one change."""
    code, _ = scratch.run(step, name)
    said = "the script again" in scratch.output and END[name] not in scratch.output
    label = f"a run stopped after {step} exits with an error, names the rerun and reports no end :: {code}, {scratch.output[-200:]}"
    return {label: code != 0 and scratch.read()["break"] is None and said}


def moved(scratch: Scratch) -> bool:
    """Every repository is on the key with the recorded digest everywhere, and each one was deleted once."""
    return all(ends(scratch, world.KEY, scratch.recorded()).values()) and deleted_once(scratch)


def positions(calls: list[str], *parts: str) -> list[int]:
    """Where each part first appears in the calls, -1 when it does not."""
    return [next((index for index, call in enumerate(calls) if part in f"{call} "), -1) for part in parts]


def in_order(found: list[int]) -> bool:
    return -1 not in found and found == sorted(found)


def ordered(label: str, calls: list[str], order: tuple[str, ...]) -> dict[str, bool]:
    """One check for each pair of neighbors in the order of a run."""
    found = positions(calls, *order)
    pairs = zip(order, order[1:], found, found[1:], strict=False)
    return {f"{label} runs {first.strip()} before {second.strip()} :: {one}, {two}": in_order([one, two]) for first, second, one, two in pairs}


def registry_reads(scratch: Scratch, label: str) -> dict[str, bool]:
    reads = [call for call in scratch.made if call.startswith("aws ecr describe-")]
    lists = [call for call in reads if "describe-repositories" in call]
    return {
        f"every registry read of {label} names the account": bool(reads) and all(f"--registry-id {world.ACCOUNT} " in call for call in reads),
        f"every repository read of {label} names its repository": bool(lists) and all("--repository-names " in call for call in lists),
    }


def finished(scratch: Scratch, label: str) -> dict[str, bool]:
    """Run the script to its end and once more: the first run completes the move and the second one changes nothing."""
    code, _ = scratch.run()
    found = {f"{label} :: {code}, {scratch.output[-200:]}": code == 0 and moved(scratch)}
    same, again = once_more(scratch)
    return found | {f"{label} and a further run changes nothing :: {again[:3]}": same and moved(scratch)}


def full(scratch: Scratch) -> dict[str, bool]:
    code, calls = scratch.run()
    wrapped = [call for call in scratch.made if call.startswith("wrapper --platform")]
    found = registry_reads(scratch, "the move")
    found["every platform plan and apply of a move puts the registry on the key"] = bool(wrapped) and all(
        "--data-key-service registry" in call for call in wrapped
    )
    found[f"a full move ends on the key :: {code}, {scratch.output[-200:]}"] = code == 0 and moved(scratch)
    order = (
        "services_apply hold",
        "host_session stop",
        "docker save",
        "ecr delete-repository",
        " apply ",
        "docker push",
        "host_session start",
        "services_apply resolve",
    )
    found |= ordered("a full move", calls, order)
    pushed = [index for index, call in enumerate(calls) if call.startswith("docker push")]
    deleted = [index for index, call in enumerate(calls) if "delete-repository" in call]
    pulls = [index for index, call in enumerate(calls) if call.startswith("docker pull") and scratch.url("postgres") in call]
    found["the canary is pushed and pulled back before another repository is deleted"] = (
        len(deleted) > 1 and bool(pushed and pulls) and "postgres" in calls[deleted[0]] and deleted[0] < pushed[0] < pulls[-1] < deleted[1]
    )
    found["a full move builds nothing and pushes each image once"] = len(pushed) == len(NAMES) and not any("docker build" in call for call in calls)
    found["a full move with unchanged digests applies no services and no jobs"] = not any(
        call.startswith(("wrapper --services", "wrapper --jobs")) for call in calls
    )
    plans = [call for call in scratch.calls() if "push_images repush" in call and "--terraform-plan" in call]
    found[f"every push names the key, so that it checks each repository first :: {plans}"] = len(plans) > 1 and all(world.KEY in call for call in plans)
    same, again = once_more(scratch)
    return found | {f"a second full run changes nothing :: {again[:3]}": same and moved(scratch)}


def half_saved(scratch: Scratch) -> dict[str, bool]:
    """Docker stops in the middle of an archive."""
    return stopped(scratch, "save_halfway") | finished(scratch, "a move stopped inside a copy is finished by the same command")


def back_half_saved(scratch: Scratch) -> dict[str, bool]:
    return stopped(scratch, "save_halfway") | went_back(scratch, "after a stop inside a copy")


def accepted(scratch: Scratch, label: str, name: str) -> tuple[str, dict[str, bool]]:
    """The registry stores another digest for model_api: the script stops, and the owner accepts the digest with the printed command."""
    other = world.make_image(scratch.stand / "blobs", "model_api", f"another on the {label}", True)
    scratch.set(push_changes={"model_api": other})
    code, _ = scratch.run(None, name)
    accept = f".venv/bin/python -m scripts.infrastructure.push_images record model_api={other}"
    found = {f"setup: a changed digest stops the {label} and prints the command that accepts it": code != 0 and accept in scratch.output}
    code = scratch.start(f"{accept}\n")
    found[f"setup: the printed record command of the {label} runs"] = code == 0 and scratch.recorded()["model_api"] == other
    return other, found


def changed(scratch: Scratch) -> dict[str, bool]:
    """The registry stores another digest for one built image: the move stops, the owner accepts the digest and runs the script again."""
    _, found = accepted(scratch, "move", SCRIPT)
    first = json.loads((scratch.root / FIRST).read_text(encoding="utf-8"))["image_digests"]
    code, calls = scratch.run()
    kept = json.loads((scratch.root / FIRST).read_text(encoding="utf-8"))["image_digests"]
    found["the digests of the start stay in the first record"] = first == kept == scratch.digests
    found |= ordered(
        "a move with a changed digest", calls, ("wrapper --jobs apply", "set-desired-capacity", "wrapper --services apply", "host_session refresh")
    )
    found["an accepted image is not pushed again"] = code == 0 and not any("docker push" in call and "model_api" in call for call in calls)
    return found | finished(scratch, "a move with a changed digest ends on the key")


def unapplied(scratch: Scratch) -> dict[str, bool]:
    """The recorded digests are those of the start, but the jobs and the services still name an older digest that ECR does not hold."""
    older = {**scratch.digests, "model_api": f"sha256:{'d' * 64}"}
    scratch.set(jobs=older, services=older)
    code, calls = scratch.run()
    found = {f"a move with digests that no apply brought to the stacks ends on the key :: {code}, {scratch.output[-200:]}": code == 0 and moved(scratch)}
    order = ("wrapper --jobs apply", "set-desired-capacity", "wrapper --services apply", "host_session refresh")
    found |= ordered("a move with digests that no apply brought to the stacks", calls, order)
    return found | finished(scratch, "a move with digests that no apply brought to the stacks stays on the key")


def refusals(scratch: Scratch) -> dict[str, bool]:
    found = {}
    for label, state, message in (
        ("a held apply lock", {"lock": "example-host:4242:20261112T000000Z:0123abcd"}, "code_checkout_resolve_apply_lock.sh"),
        ("a hold of another change", {"hold": world.hold_of("another change")}, "another change"),
        ("a sign-in to another account", {"caller": "222222222222"}, "222222222222"),
    ):
        before = scratch.read()
        scratch.set(**state)
        found[f"{label} stops the move before any change"] = unchanged(scratch, scratch.run, message)
        scratch.save(before)
    scratch.set(store=OVERLAY)
    code, calls = scratch.run()
    refused = code != 0 and "containerd" in scratch.output and not any(call.startswith(("docker", "aws")) for call in calls)
    found["a Docker without the containerd image store stops the move before a pull"] = refused
    scratch.set(store=CONTAINERD, answers="no")
    code, _ = scratch.run()
    found["a refused confirmation deletes nothing"] = code != 0 and not scratch.read()["deleted"] and "Not deleted" in scratch.output
    return found


def no_copy(scratch: Scratch) -> dict[str, bool]:
    scratch.set_repository("airflow", scratch.repository("airflow", digest=scratch.digests["redis"]))
    code, _ = scratch.run()
    return {
        "a built image that ECR does not hold by its recorded digest stops the move before any deletion": code != 0
        and not scratch.read()["deleted"]
        and "airflow" in scratch.output
    }


def last_changed(scratch: Scratch) -> dict[str, bool]:
    """The changed digest is on the last pushed image, so every repository is moved and pushed when the owner runs the script again."""
    other, found = accepted(scratch, "move", SCRIPT)
    for name in UPSTREAM:
        scratch.set_repository(name, scratch.repository(name, world.KEY))
    _, calls = scratch.run()
    order = positions(calls, "docker save", "wrapper --services apply")
    kept = {scratch.digests["model_api"], other} <= set(world.copied(scratch.copies, "model_api"))
    return found | {f"the accepted digest of the last image has a copy before the services name it :: {order}": in_order(order) and kept and moved(scratch)}


def restored(scratch: Scratch, digests: dict[str, str]) -> bool:
    """Every repository is back on AES256 with its digest of ``digests``, and nothing else is left to do."""
    return all(ends(scratch, world.AES256, digests).values())


def on_key(document: dict[str, Any], part: str) -> list[str]:
    return sorted(name for name, row in document[part].items() if row["encryption"] == world.KEY)


def went_back(scratch: Scratch, label: str) -> dict[str, bool]:
    """Run the way back to its end on the first digests and once more: the second run changes nothing."""
    before = scratch.read()
    code, _ = scratch.back()
    found = {f"the way back {label} ends on AES256 with the first digests :: {code}, {scratch.output[-300:]}": code == 0 and restored(scratch, scratch.digests)}
    deleted = sorted(scratch.read()["deleted"][len(before["deleted"]) :])
    found[f"the way back {label} deletes each repository on the key once and no other :: {len(deleted)}"] = deleted == on_key(before, "repositories")
    same, again = once_more(scratch, ROLLBACK)
    return found | {f"a second way back {label} changes nothing :: {again[:3]}": same and "nothing to go back from" in scratch.output}


def full_back(scratch: Scratch) -> dict[str, bool]:
    """The order of a way back from an applied new digest, and its mark for an open refresh."""
    scratch.on_the_key(new=True)
    code, calls = scratch.back()
    order = (
        "services_apply hold",
        "host_session stop",
        "ecr delete-repository",
        "wrapper --platform",
        "docker push",
        "wrapper --jobs apply",
        "set-desired-capacity",
        "wrapper --services apply",
        "host_session refresh",
    )
    pushed = sum(call.startswith("docker push") for call in calls)
    return {
        **registry_reads(scratch, "the way back"),
        **ordered("a way back", calls, order),
        "a way back builds and pulls nothing and pushes each image once": pushed == len(NAMES)
        and not any(call.startswith(("docker build", "docker pull")) for call in calls),
        f"a way back ends on the first digests :: {code}, {scratch.output[-200:]}": code == 0 and restored(scratch, scratch.digests),
    }


def back_finished(scratch: Scratch, label: str, digests: dict[str, str]) -> dict[str, bool]:
    code, _ = scratch.back()
    found = {f"{label} is finished by the same command :: {code}, {scratch.output[-300:]}": code == 0 and restored(scratch, digests)}
    stops = host_stops(scratch)
    found[f"{label} deletes each repository once and stops the host once :: {stops}"] = deleted_once(scratch) and stops == 1
    same, again = once_more(scratch, ROLLBACK)
    return found | {f"{label}: a further run changes nothing :: {again[:3]}": same and restored(scratch, digests)}


def move_after_back(scratch: Scratch) -> dict[str, bool]:
    """A later move starts with the digests recorded then, and the first record of the earlier move stays aside."""
    scratch.on_the_key(new=True)
    scratch.back()
    code, _ = scratch.run()
    first = json.loads((scratch.root / FIRST).read_text(encoding="utf-8"))["image_digests"]
    ended = all(ends(scratch, world.KEY, scratch.digests).values()) and first == scratch.digests
    return {f"a move after a finished way back ends on the key :: {code}, {scratch.output[-200:]}": code == 0 and ended}


def back_changed(scratch: Scratch) -> dict[str, bool]:
    """The push back stores another digest: the way back stops, the owner accepts it and a rerun never puts the first record over it."""
    scratch.on_the_key(new=True)
    other, found = accepted(scratch, "way back", ROLLBACK)
    found |= back_finished(scratch, "a way back with an accepted digest", {**scratch.digests, "model_api": other})
    kept = {scratch.digests["model_api"], other} <= set(world.copied(scratch.copies, "model_api"))
    return found | {"the first digest and the one accepted on the way back both have a copy": kept}


def unlock(scratch: Scratch, label: str) -> dict[str, bool]:
    """A services apply that never got stable keeps the lock: the way back changes nothing and prints both exits. The owner then runs the printed deletion."""
    code, calls = scratch.back()
    printed = re.search(r"aws ssm delete-parameter .*", scratch.output)
    options = f"--name {world.LOCK_NAME} --profile {world.PROFILE} --region {world.REGION}"
    both = printed is not None and printed[0].strip().endswith(options) and "code_checkout_resolve_apply_lock.sh" in scratch.output
    found = {f"the lock of a failed services apply {label} stops the way back, which prints both exits :: {calls}": code != 0 and not calls and both}
    removed = scratch.start(f"{printed[0] if printed else 'false'}\n")
    return found | {f"the printed command removes the lock of the services apply {label}": removed == 0 and scratch.read()["lock"] is None}


def back_after_unstable_move(scratch: Scratch) -> dict[str, bool]:
    _, found = accepted(scratch, "move", SCRIPT)
    scratch.set(unstable=True)
    scratch.run()
    found |= unlock(scratch, "of the move")
    scratch.set(unstable=False, push_changes={})
    return found | went_back(scratch, "after a services apply of the move that never got stable")


def back_unstable(scratch: Scratch) -> dict[str, bool]:
    scratch.on_the_key(new=True)
    scratch.set(unstable=True)
    code, _ = scratch.back()
    found = {"a services apply of the way back that never gets stable stops it": code != 0 and scratch.read()["lock"] is not None} | unlock(
        scratch, "of the way back"
    )
    scratch.set(unstable=False)
    return found | back_finished(scratch, "a way back whose services apply never got stable", scratch.digests)


def unchanged(scratch: Scratch, run: Callable[[], tuple[int, list[str]]], message: str) -> bool:
    """Whether a run fails with the message and leaves the whole recovery state as it is."""
    before = scratch.observed()
    code, calls = run()
    return code != 0 and not calls and message in scratch.output and before == scratch.observed()


def one_address(scratch: Scratch) -> None:
    """A saved address list that names only one image, as an older run can leave it."""
    scratch.write(SAVED, json.dumps({"postgres": scratch.url("postgres")}))


def old_first_record(scratch: Scratch) -> dict[str, bool]:
    """The way back long after the move, when newer images are recorded: it shows them, proves the first copies and asks before anything changes."""
    digests = scratch.on_the_key(new=True)
    first = scratch.copies / f"model_api.{scratch.digests['model_api'][7:19]}.tar"
    one_address(scratch)
    scratch.set(answers="no")
    found = {"a refused restore changes nothing": unchanged(scratch, scratch.back, "Not restored")}
    shown = [line for line in scratch.output.splitlines() if digests["model_api"] in line and scratch.digests["model_api"] in line and "model_api" in line]
    found[f"the way back shows only the image whose digest differs :: {shown}"] = len(shown) == 1 and scratch.digests["redis"] not in scratch.output
    scratch.set(answers="yes")
    whole = first.read_bytes()
    first.unlink()
    found["a missing first copy changes nothing"] = unchanged(scratch, scratch.back, first.name)
    first.write_bytes(whole)
    scratch.record(scratch.digests)
    scratch.set(services=dict(scratch.digests), jobs=dict(scratch.digests), answers="no")
    scratch.back()
    found["without a difference no restore is asked"] = 'Type "restore"' not in scratch.output and "Not deleted" in scratch.output
    return found


def put_aside(scratch: Scratch) -> dict[str, bool]:
    """Run the command that the way back printed for a first record that it cannot use."""
    printed = re.search(r"(?m)^mv .*$", scratch.output)
    code = scratch.start(f"{printed[0] if printed else 'false'}\n")
    return {"the printed command puts the first record aside": code == 0 and not (scratch.root / FIRST).exists()}


def unfit_first_record(scratch: Scratch) -> dict[str, bool]:
    """The first record holds another digest than the image list pins today: the way back changes nothing and prints the command that puts the record aside.
    The owner runs it, and the way back then ends on the digests recorded now."""
    digests = scratch.on_the_key(new=True)
    kept = (scratch.root / FIRST).read_text(encoding="utf-8")
    scratch.write(FIRST, kept.replace(scratch.digests["openmetadata_server"], scratch.digests["redis"]))
    found = {"a first record that differs from a pin of today changes nothing": unchanged(scratch, scratch.back, "openmetadata_server")}
    return found | put_aside(scratch) | back_finished(scratch, "a way back with the first record put aside", digests)


def back_refusals(scratch: Scratch) -> dict[str, bool]:
    code, calls = scratch.back()
    found = {f"without a move there is nothing to go back from :: {calls}": code == 0 and not calls and "nothing to go back from" in scratch.output}
    scratch.on_the_key(new=False)
    plan_hold = world.hold_of("terraform.sh --services apply services.tfplan")
    for label, state, message in (
        ("a held apply lock", {"lock": "example-host:4242:20261112T000000Z:0123abcd"}, "code_checkout_resolve_apply_lock.sh"),
        ("a hold of another change", {"hold": world.hold_of("another change")}, "another change"),
        ("the hold of a services apply without an open refresh", {"hold": plan_hold}, "services.tfplan"),
        ("a sign-in to another account", {"caller": "222222222222"}, "222222222222"),
        ("a registry that cannot be read", {"fails": "describe-repositories"}, "ThrottlingException"),
    ):
        before = scratch.read()
        scratch.set(**state)
        found[f"{label} stops the way back before any change"] = unchanged(scratch, scratch.back, message)
        scratch.save(before)
    scratch.set(answers="no")
    code, _ = scratch.back()
    found["a refused confirmation of the way back deletes nothing"] = code != 0 and not scratch.read()["deleted"] and "Not deleted" in scratch.output
    found["the move refuses to run during a way back"] = unchanged(scratch, scratch.run, "ECR repositories go back to AES256")
    return found


def broken_check(scratch: Scratch) -> dict[str, bool]:
    """A digest check that breaks says nothing about the images: neither script changes anything."""
    scratch.write("scripts/infrastructure/image_digest_check.py", "raise RuntimeError('broken')\n")
    found = {"a digest check that breaks stops the move before any change": unchanged(scratch, scratch.run, "could not be checked")}
    scratch.on_the_key(new=False)
    return found | {"a digest check that breaks stops the way back before any change": unchanged(scratch, scratch.back, "could not be checked")}


def added_image(scratch: Scratch) -> dict[str, bool]:
    """An image joined the list after the move began: neither the first record nor the saved URLs name it. The owner runs the printed command."""
    digests = scratch.on_the_key(new=False)
    urls = json.loads(scratch.urls.read_text(encoding="utf-8"))
    for name, document, part in ((FIRST, {"image_digests": dict(digests)}, "image_digests"), (SAVED, {"value": urls}, "value")):
        del document[part]["model_api"]
        scratch.write(name, json.dumps(document))
    found = {"an image without a first digest changes nothing": unchanged(scratch, scratch.back, "model_api: missing or malformed expected digest")}
    return found | put_aside(scratch) | back_finished(scratch, "a way back with an added image", digests)


def no_repository(name: str, *gone: str) -> Callable[[Scratch], dict[str, bool]]:
    """No output and no saved file gives the URL of the images in ``gone``, because no repository exists. Each has its copy. The owner runs the printed commands
    and the script again."""

    def run(scratch: Scratch) -> dict[str, bool]:
        if name == ROLLBACK:
            scratch.on_the_key(new=False)
        for image in gone:
            scratch.set_repository(image, None)
            scratch.archive(image, scratch.digests[image])
        saved = {image: url for image, url in json.loads(scratch.urls.read_text(encoding="utf-8")).items() if image not in gone}
        scratch.write(SAVED, json.dumps(saved))
        refused = unchanged(scratch, lambda: scratch.run(None, name), f"no repository URL for {', '.join(gone)}:")
        printed = re.findall(r"(?m)^bash scripts/infrastructure/terraform.sh .*$", scratch.output)
        code = scratch.start("".join(f"{line} || exit 1\n" for line in printed))
        rows = scratch.read()["repositories"]
        created = code == 0 and len(printed) == 2 * len(gone) and all(rows.get(world.repository_of(image), {}).get("policy") is True for image in gone)
        found = {"an image without a repository changes nothing": refused, "the printed commands create the repository": created}
        return found | {label: not seen for label, seen in settled(scratch, name).items()}

    return run


def settled(scratch: Scratch, name: str) -> dict[str, str]:
    """Run one script to its end from any state and return each check with what went wrong, empty when it holds. The move must refuse while the way back
    holds the launches. Every other run must finish."""
    before, digests = scratch.observed(), scratch.recorded() if name == SCRIPT else scratch.digests
    if name == SCRIPT and BACK_REASON in before["hold"]:
        held = unchanged(scratch, scratch.run, f"bash {OWNER}/{ROLLBACK}")
        return {"the move refuses during a way back, changes nothing and names the way back": "" if held else scratch.output[-200:]}
    target = world.KEY if name == SCRIPT else world.AES256
    code, calls = scratch.run(None, name)
    made, output, now = scratch.made, scratch.output, scratch.observed()
    wrong = sorted(repository for repository, row in before["repositories"].items() if row["encryption"] != target)
    stops, pushes = (sum(part in call for call in calls) for part in ("host_session stop", "docker push"))
    dropped = {"--drop-data-key-service registry" in call for call in made if call.startswith("wrapper --platform")}
    planned = bool(wrong) or set(before["repositories"]) != set(now["repositories"])
    first = before["files"].get(FIRST)
    found = {
        "the run finishes": code == 0,
        **ends(scratch, target, digests),
        "each repository in the other encryption is deleted once and no other": sorted(now["deleted"][len(before["deleted"]) :]) == wrong,
        "a running host is stopped once before images are missing": bool(before["host"] and (wrong or pushes)) <= stops <= before["host"],
        "every copy stays": all(now["files"].get(path) == value for path, value in before["files"].items() if path.startswith(world.COPIES)),
        "the first record keeps the digests of the start": first is None or first in (now["files"].get(FIRST), now["files"].get(PUT_BACK)),
        "the way back drops the service exactly when the state holds it": name == SCRIPT
        or (dropped == {bool(on_key(before, "state"))} if planned else dropped <= {bool(on_key(before, "state"))}),
        "a halfway state is not reported as a lost image": ADVICE not in output,
    }
    same, again = once_more(scratch, name)
    found["a further run changes nothing"] = same and all(ends(scratch, target, digests).values())
    return {label: "" if ok else f"exit {code}, {again[:2]}, {output[-300:]}" for label, ok in found.items()}


def begin(scratch: Scratch, name: str, new: bool) -> dict[str, bool]:
    """The start of a run: the digests of the start, or another digest that the owner accepted."""
    if name == ROLLBACK:
        scratch.on_the_key(new)
        return {}
    return accepted(scratch, "move", SCRIPT)[1] if new else {}


def stops_of(scratch: Scratch, name: str, new: bool) -> tuple[list[Path], dict[str, bool]]:
    """Run a script whole and return each different recovery state after one of its changes, the start included."""
    folder = scratch.stand / "stops"
    folder.mkdir()
    code, _ = scratch.run(None, name)
    kept = folder.rename(scratch.stand / "kept")
    stops = sorted(kept.iterdir())
    made = {stop.name.partition(" ")[2] for stop in stops}
    different: dict[str, Path] = {}
    for stop in stops:
        scratch.restore(stop)
        different.setdefault(json.dumps(scratch.observed(), sort_keys=True), stop)
    missing = [step for step in STOPS[name, new] if step not in made]
    return list(different.values()), {f"setup: the run finishes and every kind of change is a stop :: {code}, {missing}": code == 0 and not missing}


def after_stops(name: str, new: bool, part: int) -> Callable[[Scratch], dict[str, bool]]:
    """The move and the way back from the state after every single change of one script."""

    def run(scratch: Scratch) -> dict[str, bool]:
        found = begin(scratch, name, new)
        different, whole = stops_of(scratch, name, new)
        seen: dict[str, list[str]] = {}
        for stop in different[part :: STOP_PARTS[name, new]]:
            for script in (SCRIPT, ROLLBACK):
                scratch.restore(stop)
                for label, problem in settled(scratch, script).items():
                    seen.setdefault(f"{script}: {label}", []).extend([f"after {stop.name}: {problem}"] if problem else [])
        return found | whole | {f"{label} :: {problems}": not problems for label, problems in seen.items()}

    return run


def every_stop(name: str, new: bool) -> Callable[[Scratch], dict[str, bool]]:
    """Stop one run after the other at each kind of change, then run the script to its end: over all runs nothing is done twice."""

    def run(scratch: Scratch) -> dict[str, bool]:
        found = begin(scratch, name, new)
        for step in STOPS[name, new]:
            found |= stopped(scratch, step, name)
        found |= {f"{label} :: {problem}": not problem for label, problem in settled(scratch, name).items()}
        stops = host_stops(scratch)
        return found | {f"over all runs the host is stopped once and each repository is deleted once :: {stops}": stops == 1 and deleted_once(scratch)}

    return run


def lost_image(name: str) -> Callable[[Scratch], dict[str, bool]]:
    """ECR loses an image after its push: the last check stops the run before the host starts and says how to publish the image again."""

    def run(scratch: Scratch) -> dict[str, bool]:
        begin(scratch, name, False)
        scratch.set(loses="model_api")
        code, calls = scratch.run(None, name)
        halted = code != 0 and not any("host_session start" in call for call in calls)
        return {
            "an image that ECR lost after its push stops the run and is named": halted
            and "model_api: missing" in scratch.output
            and "recorded digest of model_api" in scratch.output
        }

    return run


def refused_move(scratch: Scratch) -> dict[str, bool]:
    """The way back stopped right after the digests of the start are recorded again, while the jobs and the services still name the other digest."""
    scratch.on_the_key(new=True)
    found = stopped(scratch, "mv rollback_first_digests.json", ROLLBACK)
    found["setup: the record names the first digests and the services another one"] = scratch.recorded() == scratch.digests != scratch.read()["services"]
    return found | {"the move refuses right after the way back replaced the record": unchanged(scratch, scratch.run, f"bash {OWNER}/{ROLLBACK}")}


def one_stop(name: str, new: bool, step: str, then: str) -> Callable[[Scratch], dict[str, bool]]:
    """One state of ``after_stops``, for a planted defect."""

    def run(scratch: Scratch) -> dict[str, bool]:
        found = begin(scratch, name, new)
        if step:
            found |= stopped(scratch, step, name)
        scratch.set(push_changes={})
        return found | {f"{label} :: {problem}": not problem for label, problem in settled(scratch, then).items()}

    return run


def one_read(name: str, new: bool, step: str, then: str, read: str) -> Callable[[Scratch], dict[str, bool]]:
    """One failed read of an image in ``failed_reads``, for a planted defect. Without a step, the saved address list names only one image."""

    def run(scratch: Scratch) -> dict[str, bool]:
        found = begin(scratch, name, new)
        if step:
            found |= stopped(scratch, step, name)
        else:
            one_address(scratch)
        scratch.set(fails=read)
        found["a failed read changes nothing"] = unchanged(scratch, lambda: scratch.run(None, then), "could not be checked")
        found[NAMED] = "delete" not in step or f"{step.removeprefix('delete_')}: missing" in scratch.output
        return found | {"a failed read gives no advice to publish an image again": ADVICE not in scratch.output}

    return run


def failed_reads(name: str, new: bool) -> Callable[[Scratch], dict[str, bool]]:
    """Each read of step 0 fails in every state that step 0 can tell apart: the run stops and nothing is changed. Step 0 opens no copy and branches on no other
    part of the world, so stops that differ only there share one state."""

    def run(scratch: Scratch) -> dict[str, bool]:
        found = begin(scratch, name, new)
        different, whole = stops_of(scratch, name, new)
        states: dict[str, Path] = {}
        for stop in different:
            scratch.restore(stop)
            seen = scratch.observed()
            files = {path: value for path, value in seen["files"].items() if not path.startswith(world.COPIES)}
            missing = bool(world.missing_images({**scratch.read(), "services": scratch.recorded()}))
            whole_list = len(seen["repositories"]) == len(seen["state"]) == len(scratch.names)
            encryptions = sorted({row["encryption"] for row in seen["repositories"].values()})
            states.setdefault(json.dumps([files, seen["hold"], missing, whole_list, encryptions], sort_keys=True), stop)
        problems: dict[str, list[str]] = {}
        for stop in states.values():
            for script in (SCRIPT, ROLLBACK):
                for read in ("output -raw data_key_arn", *READS) if script == SCRIPT else READS:
                    scratch.restore(stop)
                    scratch.set(fails=read)
                    refused = script == SCRIPT and BACK_REASON in scratch.read()["hold"] and "describe" in read
                    message = "could not be checked" if "images" in read else "ThrottlingException"
                    safe = unchanged(scratch, partial(scratch.run, None, script), "Another change" if refused else message)
                    for label, holds in (("changes nothing", safe), ("gives no advice to publish an image again", ADVICE not in scratch.output)):
                        bad = [] if holds else [f"after {stop.name}: {scratch.output[-200:]}"]
                        problems.setdefault(f"{script}: a failed read of {read} {label}", []).extend(bad)
        return found | whole | {f"{label} :: {bad}": not bad for label, bad in problems.items()}

    return run


GROUPS = {f"{'move' if name == SCRIPT else 'way back'} with {'another digest' if new else 'the first digests'}": (name, new) for name, new in STOPS}
Scene = Callable[[Scratch], dict[str, bool]]
WHOLE: dict[str, Scene] = {
    "full": full,
    "stopped inside a copy": half_saved,
    "changed digest": changed,
    "digest that no apply brought to the stacks": unapplied,
    "refusals": refusals,
    "no copy": no_copy,
    "last image changed": last_changed,
    "back after a stop inside a copy": back_half_saved,
    "full way back": full_back,
    "way back with a changed digest": back_changed,
    "move after a way back": move_after_back,
    "back after an unstable services apply": back_after_unstable_move,
    "way back with an unstable services apply": back_unstable,
    "old first record": old_first_record,
    "first record that no longer fits": unfit_first_record,
    "added image": added_image,
    "move of an image without a repository": no_repository(SCRIPT, "redis"),
    "way back of an image without a repository": no_repository(ROLLBACK, "redis"),
    "move without any repository address": no_repository(SCRIPT, *NAMES),
    "way back without any repository address": no_repository(ROLLBACK, *NAMES),
    "refusals of the way back": back_refusals,
    "broken digest check": broken_check,
    "move that loses an image": lost_image(SCRIPT),
    "way back that loses an image": lost_image(ROLLBACK),
    "move after the record went back": refused_move,
}
GROUPED: dict[str, Scene] = {
    **{f"{label} stopped at every kind of change": every_stop(*run) for label, run in GROUPS.items()},
    **{f"{label} stopped after every change, part {part + 1}": after_stops(*run, part) for label, run in GROUPS.items() for part in range(STOP_PARTS[run])},
    **{f"{label} with failed reads": failed_reads(*run) for label, run in GROUPS.items()},
}
SCENES = {**WHOLE, **GROUPED}
# Single states of the groups above, only for the planted defects.
PLANTED: dict[str, Scene] = {
    "move stopped after mv urls.json": one_stop(SCRIPT, False, "mv urls.json", SCRIPT),
    "way back stopped after mv urls.json": one_stop(ROLLBACK, False, "mv urls.json", ROLLBACK),
    "move stopped after stop": one_stop(SCRIPT, False, "stop", SCRIPT),
    "move stopped after delete_postgres": one_stop(SCRIPT, False, "delete_postgres", SCRIPT),
    "move stopped inside an apply": one_stop(SCRIPT, False, "apply_repository_redis", SCRIPT),
    "changed move stopped after apply_services": one_stop(SCRIPT, True, "apply_services", SCRIPT),
    "move after a stopped way back": one_stop(ROLLBACK, True, "apply_services", SCRIPT),
    "back after a full move": one_stop(ROLLBACK, False, "", ROLLBACK),
    "back after delete_postgres": one_stop(SCRIPT, False, "delete_postgres", ROLLBACK),
    "back after a stop inside an apply": one_stop(SCRIPT, False, "apply_repository_redis", ROLLBACK),
    "back after an accepted digest": one_stop(SCRIPT, True, "", ROLLBACK),
    "back after an applied digest": one_stop(SCRIPT, True, "apply_services", ROLLBACK),
    "way back stopped after apply_services": one_stop(ROLLBACK, True, "apply_services", ROLLBACK),
    "failed read of a new move": one_read(SCRIPT, False, "", SCRIPT, READS[-1]),
    "failed read of a halfway move": one_read(SCRIPT, False, "delete_redis", SCRIPT, READS[-1]),
    "failed read of a new way back": one_read(ROLLBACK, True, "", ROLLBACK, READS[-1]),
    "failed read of a halfway way back": one_read(ROLLBACK, False, "delete_redis", ROLLBACK, READS[-1]),
}


def delivered() -> dict[str, str]:
    """The text of both owner scripts by name."""
    return {name: (ROOT / OWNER / name).read_text(encoding="utf-8") for name in (SCRIPT, ROLLBACK)}


def play(name: str, scripts: dict[str, str]) -> tuple[dict[str, bool], set[str]]:
    """The checks of one scene over the given script texts and the distinct commands it ran."""
    with tempfile.TemporaryDirectory(prefix="ecr_recreate_") as folder:
        scratch = Scratch(Path(folder).resolve(), scripts, NAMES if name in WHOLE else GROUP_NAMES)
        return (SCENES | PLANTED)[name](scratch), {call.replace(str(scratch.root), "/work") for call in scratch.calls()}


def kinds_of(*names: str) -> set[tuple[str, str | None]]:
    """The kinds of the real image list that get different commands: of the named images, or of each one that is not blocked."""
    images = push_images.load_config()["images"]
    return {(image["kind"], image.get("read_back")) for name, image in images.items() if (name in names if names else image["kind"] != "blocked")}


def group_kinds() -> dict[str, bool]:
    return {"the six images of the groups cover each kind of the image list": kinds_of(*GROUP_NAMES) == kinds_of()}


def cases(scenes: dict[str, Scene]) -> tuple[dict[str, bool], list[str]]:
    """The named scenes over the committed scripts and the distinct commands they ran."""
    scripts = delivered()
    checks: dict[str, bool] = {}
    calls: set[str] = set()
    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        for name, (found, made) in zip(scenes, pool.map(lambda name: play(name, scripts), scenes), strict=True):
            checks |= {f"{name}: {label}": passed for label, passed in found.items()}
            calls |= made
    return checks, sorted(calls)


Defect = tuple[str, str, str, str, str]
ENDS = "no hold, no lock and no open refresh is left"
FINISHES = "the run finishes"
PREPARED = "the host runs and is prepared"
LOST = "a halfway state is not reported as a lost image"
READ = "a failed read changes nothing"
NAMED = "a failed read of one image hides no missing image"
JOINED = '--saved "$WORK/urls.json" --current "$WORK/output_urls.json"'
SEEN = "if digests_present; then PRESENT=true; fi"
MISSING = """if [ "$status" -eq 1 ] && grep -q ': missing$' "$WORK/digest_check.txt"; then return 1; fi"""
REFUSED = "an image without a repository changes nothing"
STOPPED = "a run stopped after mv urls.json exits with an error, names the rerun and reports no end"
RENDER = ".venv/bin/python -m scripts.infrastructure.render_platform_config --stack platform\n"
PROMOTE = 'cp "$WORK/joined_urls.json" "$WORK/urls.json.part"\nmv "$WORK/urls.json.part" "$WORK/urls.json"\n'
JOIN = ".venv/bin/python -m scripts.infrastructure.push_images urls "
# The planted defects that both scripts share. Each planted defect: its name, the text of the script, the text that replaces it, the scene and the first check
# of that scene that must fail.
SHARED: dict[str, tuple[Defect, ...]] = {
    script: (
        ("the current URLs are not read", JOINED, '--saved "$WORK/urls.json" --current "$WORK/urls.json"', f"{run} of an image without a repository", FINISHES),
        ("the saved URLs are not kept", JOINED, '--saved /dev/null/none --current "$WORK/output_urls.json"', inside, FINISHES),
        ("the platform inputs are not rendered before the join", RENDER, "", f"{run} of an image without a repository", REFUSED),
        (
            "the account is read before the join is checked",
            JOIN,
            f"""ACCOUNT="$(grep -oE '[0-9]{{12}}' "$WORK/output_urls.json" | sort -u)"\n{JOIN}""",
            f"{run} without any repository address",
            REFUSED,
        ),
        (
            "the address list is saved before the last read",
            "read_keyed\nPRESENT=false",
            f"{PROMOTE}read_keyed\nPRESENT=false",
            f"failed read of a new {run}",
            READ,
        ),
        ("the joined list is never saved", PROMOTE, "", f"{run} of an image without a repository", SAVED_LIST),
        (
            "the address list is not replaced in one step",
            PROMOTE,
            'cp "$WORK/joined_urls.json" "$WORK/urls.json"\n',
            f"{run} stopped after mv urls.json",
            STOPPED,
        ),
        ("no advice after a stop", "\ntrap 'echo ", "\n: 'echo ", f"{run} stopped after mv urls.json", STOPPED),
        (
            "the inventory reads the saved list",
            'COMMON+=(--repository-urls "$WORK/joined_urls.json"',
            'COMMON+=(--repository-urls "$WORK/urls.json"',
            f"{run} of an image without a repository",
            FINISHES,
        ),
        (
            "the digest check reads the saved list",
            'image_digest_check --repository-urls "$WORK/joined_urls.json"',
            'image_digest_check --repository-urls "$WORK/urls.json"',
            f"{run} of an image without a repository",
            FINISHES,
        ),
        (
            "the images are read only when no repository is left",
            SEEN,
            SEEN.replace("if ", f'if [ ! -s "$WORK/{left}.txt" ] && '),
            f"failed read of a new {run}",
            READ,
        ),
        (
            "a failed read beside a missing image counts as missing",
            MISSING,
            MISSING.replace('[ "$status" -eq 1 ] && ', ""),
            f"failed read of a halfway {run}",
            READ,
        ),
        (
            "a failed read hides a missing image",
            'cat "$WORK/digest_check.txt" "$WORK/digest_error.txt" >&2\n  echo',
            'cat "$WORK/digest_error.txt" >&2\n  echo',
            f"failed read of a halfway {run}",
            NAMED,
        ),
        ("a halfway state is reported as a lost image", MISSING, MISSING.replace("return 1", 'cat "$WORK/digest_error.txt" >&2; return 1'), halfway, LOST),
        (
            "no last check of the images",
            'digests_present || { cat "$WORK/digest_check.txt" "$WORK/digest_error.txt" >&2; exit 1; }',
            "digests_present || true",
            f"{run} that loses an image",
            "an image that ECR lost after its push stops the run and is named",
        ),
        (
            "another account is accepted",
            'if [ "$CALLER" != "$ACCOUNT" ]; then',
            "if false; then",
            refusal,
            f"a sign-in to another account stops the {run} before any change",
        ),
        ("a held apply lock is ignored", 'if [ "$LOCK" != None ]; then', "if false; then", refusal, f"a held apply lock stops the {run} before any change"),
        ("a repository read without the account", ' --registry-id "$ACCOUNT"', "", whole, f"every registry read of the {run} names the account"),
        ("a repository list without a name", ' --repository-names "$name"', "", whole, f"every repository read of the {run} names its repository"),
        (
            "a digest check that breaks counts as missing",
            MISSING,
            'if [ "$status" -eq 1 ]; then return 1; fi',
            "broken digest check",
            f"a digest check that breaks stops the {run} before any change",
        ),
    )
    for script, run, left, inside, halfway, refusal, whole in (
        (SCRIPT, "move", "left", "move stopped inside an apply", "move stopped after delete_postgres", "refusals", "full"),
        (ROLLBACK, "way back", "keyed", "back after a stop inside an apply", "back after delete_postgres", "refusals of the way back", "full way back"),
    )
}
MUTANTS: tuple[Defect, ...] = (
    *SHARED[SCRIPT],
    (
        "no hold on new launches",
        '.venv/bin/python -m scripts.infrastructure.services_apply hold --reason "$REASON"',
        "true",
        "full",
        "a full move runs services_apply hold before host_session stop",
    ),
    (
        "a running host during the move",
        ".venv/bin/python -m scripts.infrastructure.host_session stop",
        "true",
        "full",
        "a full move runs services_apply hold before host_session stop",
    ),
    (
        "a stop of a host that is off",
        'if [ "$MOVED" = false ] && [[ ! "$HOST" =~ ^0[[:space:]]+None$ ]]; then',
        'if [ "$MOVED" = false ]; then',
        "move stopped after stop",
        "a running host is stopped once before images are missing",
    ),
    (
        "no trial repository",
        '--copy-dir "$COPIES" --only postgres > "$WORK/delete_canary.sh"',
        '--copy-dir "$COPIES" > "$WORK/delete_canary.sh"',
        "full",
        "the canary is pushed and pulled back before another repository is deleted",
    ),
    ("no pull of the trial image", 'sh "$WORK/pull_canary.sh"', "true", "full", "the canary is pushed and pulled back before another repository is deleted"),
    (
        "a wrapper call without bash",
        "bash scripts/infrastructure/terraform.sh --platform --data-key-service registry plan -no-color -out",
        "scripts/infrastructure/terraform.sh --platform --data-key-service registry plan -no-color -out",
        "full",
        "a full move ends on the key",
    ),
    (
        "a trial plan without the key",
        "--platform --data-key-service registry plan -no-color -target",
        "--platform plan -no-color -target",
        "full",
        "every platform plan and apply of a move puts the registry on the key",
    ),
    (
        "a push that does not name the key",
        '--terraform-plan "$WORK/platform.plan.json" --kms-key-arn "$DATA_KEY_ARN"',
        '--terraform-plan "$WORK/platform.plan.json"',
        "full",
        "every push names the key, so that it checks each repository first",
    ),
    ("a deletion without a typed confirmation", '[ "$CONFIRMATION" = "$2" ] ||', "true ||", "refusals", "a refused confirmation deletes nothing"),
    (
        "the hold of another change is ignored",
        'if [ "$OURS" = false ] && [ "$HOLD" != clear ] && [ "$HOLD" != None ]; then',
        "if false; then",
        "refusals",
        "a hold of another change stops the move before any change",
    ),
    (
        "the way back is not named",
        "finish it with: bash scripts/infrastructure/owner/ecr_recreate_rollback.sh",
        "finish it",
        "move after the record went back",
        "the move refuses right after the way back replaced the record",
    ),
    (
        "the first record is written before the last read",
        "read_keyed\nPRESENT=false",
        '[ -s "$WORK/first_digests.json" ] || cp "$WORK/expected_digests.json" "$WORK/first_digests.json"\nread_keyed\nPRESENT=false',
        "failed read of a new move",
        READ,
    ),
    (
        "the digests of the start are written again",
        '[ -s "$WORK/first_digests.json" ] || cp',
        "cp",
        "changed digest",
        "the digests of the start stay in the first record",
    ),
    (
        "no jobs apply for a changed digest",
        'bash scripts/infrastructure/terraform.sh --jobs apply "$WORK/jobs.tfplan"',
        "true",
        "changed digest",
        "a move with a changed digest runs wrapper --jobs apply before set-desired-capacity",
    ),
    (
        "a services apply while the host is off",
        "aws autoscaling set-desired-capacity",
        "true",
        "changed digest",
        "a move with a changed digest runs wrapper --jobs apply before set-desired-capacity",
    ),
    (
        "a host start without the plans",
        'if grep -q \'^No changes\' "$WORK/services_plan.txt" && [ ! -e "$WORK/refresh_pending" ]; then',
        "if true; then",
        "digest that no apply brought to the stacks",
        "a move with digests that no apply brought to the stacks ends on the key",
    ),
    ("no mark for an open refresh", 'touch "$WORK/refresh_pending"', "true", "changed move stopped after apply_services", PREPARED),
    ("the mark of a stopped way back stays", '\nrm -f "$WORK/refresh_pending"', "", "move after a stopped way back", ENDS),
    (
        "a hold that stays",
        '.venv/bin/python -m scripts.infrastructure.services_apply resolve --statement "$RESOLVE_STATEMENT"',
        "true",
        "full",
        "a full move ends on the key",
    ),
    (
        "no copy of a digest of the last image",
        ' || ! cmp -s "$WORK/first_digests.json" "$WORK/expected_digests.json"; then',
        "; then",
        "last image changed",
        "the accepted digest of the last image has a copy before the services name it",
    ),
)
BACK_MUTANTS: tuple[Defect, ...] = (
    *SHARED[ROLLBACK],
    (
        "the record goes back before the hold",
        "# Step 2: save the repository URLs",
        'if [ "$RESTORE" = true ]; then cp "$WORK/first_digests.json" "$RECORD"; RESTORE=false; '
        'mv "$WORK/first_digests.json" "$WORK/rollback_first_digests.json"; fi\n#',
        "move after the record went back",
        "the move refuses right after the way back replaced the record",
    ),
    (
        "the address list is saved before the question",
        "# Step 1: when newer digests",
        f"{PROMOTE}#",
        "old first record",
        "a refused restore changes nothing",
    ),
    (
        "a hold before the question",
        "# Step 1: when newer digests",
        '.venv/bin/python -m scripts.infrastructure.services_apply hold --reason "$REASON"\n#',
        "old first record",
        "a refused restore changes nothing",
    ),
    (
        "no restore of the first digests",
        'mv "$WORK/record.part" "$RECORD"',
        'rm "$WORK/record.part"',
        "back after an accepted digest",
        FINISHES,
    ),
    (
        "a restore on every run",
        'mv "$WORK/first_digests.json" "$WORK/rollback_first_digests.json"',
        'cp "$WORK/first_digests.json" "$WORK/rollback_first_digests.json"',
        "way back with a changed digest",
        "a way back with an accepted digest is finished by the same command",
    ),
    ("a restore without a question", '[ "$CONFIRMATION" = restore ] ||', "true ||", "old first record", "a refused restore changes nothing"),
    (
        "a restore without a check of the first copies",
        '.venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir "$COPIES" --expected-digests "$WORK/first_digests.json"',
        "true",
        "old first record",
        "a missing first copy changes nothing",
    ),
    (
        "no command for a first record that no longer fits",
        'echo "mv plans/ecr_kms/first_digests.json',
        'echo "Move plans/ecr_kms/first_digests.json',
        "first record that no longer fits",
        "the printed command puts the first record aside",
    ),
    ("the option is always given", "if grep -Eq 'kept_from_state=", "if true || grep -Eq 'kept_from_state=", "back after delete_postgres", FINISHES),
    ("the option is never given", "if grep -Eq 'kept_from_state=", "if false && grep -Eq 'kept_from_state=", "back after a full move", FINISHES),
    (
        "a host start without the plans",
        'if grep -q \'^No changes\' "$WORK/rollback_services_plan.txt" && [ ! -e "$WORK/refresh_pending" ]; then',
        "if true; then",
        "back after an applied digest",
        FINISHES,
    ),
    (
        "no jobs apply",
        'bash scripts/infrastructure/terraform.sh --jobs apply "$WORK/rollback_jobs.tfplan"',
        "true",
        "full way back",
        "a way back runs docker push before wrapper --jobs apply",
    ),
    (
        "a services apply while the host is off",
        "aws autoscaling set-desired-capacity",
        "true",
        "full way back",
        "a way back runs wrapper --jobs apply before set-desired-capacity",
    ),
    (
        "no hold",
        '.venv/bin/python -m scripts.infrastructure.services_apply hold --reason "$REASON"',
        "true",
        "full way back",
        "a way back runs services_apply hold before host_session stop",
    ),
    (
        "no host stop",
        ".venv/bin/python -m scripts.infrastructure.host_session stop",
        "true",
        "full way back",
        "a way back runs services_apply hold before host_session stop",
    ),
    (
        "a hold that stays",
        '.venv/bin/python -m scripts.infrastructure.services_apply resolve --statement "$RESOLVE_STATEMENT"',
        "true",
        "back after a full move",
        ENDS,
    ),
    (
        "a deletion without a typed confirmation",
        '[ "$CONFIRMATION" = "$2" ] ||',
        "true ||",
        "refusals of the way back",
        "a refused confirmation of the way back deletes nothing",
    ),
    (
        "a deletion that spares the project key",
        '--phase delete --copy-dir "$COPIES"',
        '--phase delete --kms-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --copy-dir "$COPIES"',
        "back after a full move",
        FINISHES,
    ),
    (
        "the printed deletion names no region",
        '--profile $PROJECT_PROFILE --region $REGION" >&2',
        '--profile $PROJECT_PROFILE" >&2',
        "back after an unstable services apply",
        "the lock of a failed services apply of the move stops the way back, which prints both exits",
    ),
    (
        "the hold of the move's services apply is refused",
        "services apply services.tfplan",
        "services apply other.tfplan",
        "back after an unstable services apply",
        "the way back after a services apply of the move that never got stable ends on AES256 with the first digests",
    ),
    (
        "the hold of its own services apply is refused",
        "apply rollback_services.tfplan",
        "apply other.tfplan",
        "way back with an unstable services apply",
        "a way back whose services apply never got stable is finished by the same command",
    ),
    (
        "every hold of a services apply is accepted",
        '[ -e "$WORK/refresh_pending" ] ;;',
        "true ;;",
        "refusals of the way back",
        "the hold of a services apply without an open refresh stops the way back before any change",
    ),
    ("no mark for an open refresh", 'touch "$WORK/refresh_pending"', "true", "way back stopped after apply_services", PREPARED),
    (
        "a failed repository read counts as absent",
        "elif grep -q RepositoryNotFoundException",
        "elif true || grep -q RepositoryNotFoundException",
        "refusals of the way back",
        "a registry that cannot be read stops the way back before any change",
    ),
)


def mutant_checks() -> dict[str, bool]:
    """The check that a planted defect names must be the first one that fails, while every setup check still passes. The same check must pass on the delivered
    text."""
    scripts = delivered()
    planted = [*((SCRIPT, mutant) for mutant in MUTANTS), *((ROLLBACK, mutant) for mutant in BACK_MUTANTS)]

    def named(scene: str, texts: dict[str, str]) -> dict[str, bool]:
        return {label.partition(" :: ")[0]: passed for label, passed in play(scene, texts)[0].items()}

    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        scenes = sorted({mutant[3] for _, mutant in planted})
        good = dict(zip(scenes, pool.map(lambda scene: named(scene, scripts), scenes), strict=True))

        def caught(item: tuple[str, Defect]) -> tuple[str, bool]:
            name, (label, old, new, scene, check) = item
            if scripts[name].count(old) != 1 or good[scene].get(check) is not True:
                return f"ECR mutant {label}: its text exists once in {name} and its check passes in the scene {scene}: {check}", False
            results = named(scene, {**scripts, name: scripts[name].replace(old, new)})
            failed = [title for title, passed in results.items() if not passed]
            caught_first = failed[:1] == [check] and not any(title.startswith("setup: ") for title in failed)
            return f"ECR mutant {label} in {name} is caught by the scene {scene}: {check} :: first failed: {failed[:1]}", caught_first

        return dict(pool.map(caught, planted))
