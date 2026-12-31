"""Record a training run's exact matrix with DVC and load it back from the run (project decision 20).

``record`` runs ``dvc add`` and ``dvc push`` for the matrix file, logs the ``.dvc`` metafile as an MLflow artifact of the run and sets the metafile's
SHA-256 as a run tag beside the Iceberg snapshot IDs of the source feature tables. The tags are set last, so a run that carries the hash tag always
carries the metafile. ``load`` reads the metafile from the run, checks its hash against the tag, points the project at the remote in ``DVC_REMOTE_URL`` (and
refuses a project with none), fetches the file with ``dvc pull`` and refuses a file whose MD5 differs from the one in the metafile. The drift loop loads its
baseline this way from the Production run.

DVC runs in explicit no-SCM mode (``core.no_scm`` in the tracked ``.dvc/config``): the matrix and its metafile live under the git-ignored ``data/`` and the
metafile is kept in the MLflow run, not in Git, so DVC must not ask Git about either file. The run store is any object with the MLflow client calls used here
(``MlflowClient`` has them). Every DVC process starts through ``run_command`` with a deadline; a failure, a deadline or a mismatch raises ``BaselineError`` that
names the step, never a silent partial result. ``load`` raises its subclass ``BaselineRefused`` only for a recorded baseline that an answered read showed to be
absent or damaged, so a caller can tell a bad baseline from a store that did not answer. The matrix must lie inside the DVC project. Run scripts that import
this module from the repository root as modules.
"""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path, PurePosixPath
from typing import Any, Protocol

from scripts import data_key
from scripts.process import SubprocessError, TimeoutExpired, run_command

ROOT = Path(__file__).resolve().parents[2]
DVC = ROOT / ".tools/dvc/bin/dvc"
# DVC's shared site cache defaults to /var/tmp/dvc, which the training task's read-only root file system cannot hold; keep it in the project's
# git-ignored .dvc/tmp instead.
SITE_CACHE = Path(".dvc/tmp/site_cache")
# DVC names its cache folder after the user and stops when it finds no user name. The job images run as a user ID without a password file entry.
USER_NAME = "hai_job"
ARTIFACT_FOLDER = "dvc"
HASH_TAG = "dvc_metafile_sha256"
PATH_TAG = "dvc_matrix_path"
SNAPSHOT_TAG = "iceberg_snapshot."
# What DVC 3.67.1 prints when its remote answered that it does not hold the object. A denied, throttled or failed read prints another cause.
ABSENT_FROM_REMOTE = "Missing cache files"
# The error code of the MLflow 3.18.0 client for an artifact that does not exist.
ABSENT_FROM_RUN = "RESOURCE_DOES_NOT_EXIST"
BUCKET_IN_URL = re.compile(r"s3://([a-z0-9][a-z0-9.-]+)")
ARN = re.compile(r"arn:aws[^\s'\"<>]*")
MD5_LINE = re.compile(r"^- md5: ([0-9a-f]{32})$", re.MULTILINE)


class BaselineError(RuntimeError):
    """A baseline step failed; the message names the step and the cause."""


class BaselineRefused(BaselineError):
    """The recorded baseline is absent or damaged, as a read that was answered showed. A read that failed is a plain BaselineError."""


def tracking_client_errors() -> tuple[type[Exception], ...]:
    """The error type the MLflow client raises for a failed call, a failed artifact download included (``MlflowException``); none without the library.

    Its message can hold the tracking server's or the artifact store's own text, so a reader that catches it names only its type.
    """
    try:
        error: type[Exception] = import_module("mlflow.exceptions").MlflowException
    except ImportError:
        return ()
    return (error,)


class RunData(Protocol):
    @property
    def tags(self) -> Mapping[str, str]: ...


class RunRecord(Protocol):
    @property
    def data(self) -> RunData: ...


class RunStore(Protocol):
    """The MLflow client calls this module makes."""

    def log_artifact(self, run_id: str, local_path: str, artifact_path: str | None = None) -> None: ...

    def set_tag(self, run_id: str, key: str, value: str) -> None: ...

    def get_run(self, run_id: str) -> RunRecord: ...

    def download_artifacts(self, run_id: str, path: str, dst_path: str | None = None) -> str: ...

    def list_artifacts(self, run_id: str, path: str | None = None) -> Iterable[Any]: ...


@dataclass(frozen=True)
class Run:
    """An MLflow run: the store that holds it and its ID."""

    store: RunStore
    run_id: str


@dataclass(frozen=True)
class Deadlines:
    """Seconds each DVC step may take before it is stopped."""

    add: float = 600
    push: float = 1800
    pull: float = 1800


def without_store_names(text: str, project: Path) -> str:
    """The output of a DVC command without the name of an S3 bucket, of this project's remotes or in an address, and without ARNs."""
    local = project / ".dvc/config.local"
    settings = local.read_text() if local.is_file() else ""
    for bucket in sorted(set(BUCKET_IN_URL.findall(settings + text)), key=len, reverse=True):
        text = text.replace(bucket, "<bucket>")
    return ARN.sub("<arn>", text)


def run_dvc(arguments: list[str], project: Path, deadline: float) -> str:
    """Run one DVC command in the project and return its output; a failure or a deadline is a BaselineError naming the step, not the bucket."""
    step = f"dvc {arguments[0]}"
    try:
        environment = {**os.environ, "LOGNAME": os.environ.get("LOGNAME") or USER_NAME, "DVC_SITE_CACHE_DIR": str(project.resolve() / SITE_CACHE)}
        result = run_command(str(DVC), arguments, cwd=project, env=environment, timeout=deadline)
    except TimeoutExpired:
        raise BaselineError(f"{step} passed its deadline of {deadline} seconds") from None
    except (OSError, SubprocessError) as error:
        raise BaselineError(f"{step} could not start: {error}") from error
    if result.returncode:
        raise BaselineError(f"{step} failed with exit {result.returncode}: {without_store_names(result.stdout + result.stderr, project)[-1500:]}")
    return result.stdout


def file_digest(path: Path, algorithm: str) -> str:
    digest = hashlib.new(algorithm)
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def metafile_md5(metafile: Path) -> str:
    """The MD5 of the tracked file, from a DVC metafile that tracks exactly one file."""
    found = MD5_LINE.findall(metafile.read_text())
    if len(found) != 1:
        raise BaselineRefused(f"the metafile {metafile.name} must track exactly one file with an MD5; it holds {len(found)}")
    return str(found[0])


def add_and_push(matrix_path: Path, *, project: Path = ROOT, deadlines: Deadlines | None = None) -> tuple[Path, Path]:
    """Version the matrix with ``dvc add`` and push it; return its path inside the project and the path of its metafile."""
    limits = deadlines or Deadlines()
    if not matrix_path.is_file():
        raise BaselineError(f"the matrix file does not exist: {matrix_path}")
    try:
        relative = matrix_path.resolve().relative_to(project.resolve())
    except ValueError:
        raise BaselineError(f"the matrix {matrix_path.name} must lie inside the DVC project") from None
    run_dvc(["add", str(relative)], project, limits.add)
    metafile = project / f"{relative}.dvc"
    run_dvc(["push", str(relative) + ".dvc"], project, limits.push)
    return relative, metafile


def record(matrix_path: Path, run: Run, snapshots: Mapping[str, str], *, project: Path = ROOT, deadlines: Deadlines | None = None) -> str:
    """Version the matrix with DVC, push it and record the metafile and its hash in the run; return the metafile hash."""
    if not matrix_path.is_file():
        raise BaselineError(f"the matrix file does not exist: {matrix_path}")
    if not snapshots or not all(snapshots.values()):
        raise BaselineError(
            "record needs the Iceberg snapshot ID of every source feature table; a baseline without them does not say which data trained the model"
        )
    relative, metafile = add_and_push(matrix_path, project=project, deadlines=deadlines)
    return log_baseline(metafile, relative, run, snapshots)


def log_baseline(metafile: Path, relative: Path, run: Run, snapshots: Mapping[str, str]) -> str:
    """Log a recorded metafile as an artifact of the run and set the snapshot, path and hash tags; return the metafile hash.

    The tags are set last, in the order a reader depends on: a run that carries the hash tag always carries the metafile. A repeat with the same inputs
    logs the same artifact and sets the same tags.
    """
    digest = file_digest(metafile, "sha256")
    run.store.log_artifact(run.run_id, str(metafile), ARTIFACT_FOLDER)
    for table, snapshot in sorted(snapshots.items()):
        run.store.set_tag(run.run_id, SNAPSHOT_TAG + table, snapshot)
    run.store.set_tag(run.run_id, PATH_TAG, relative.as_posix())
    run.store.set_tag(run.run_id, HASH_TAG, digest)
    return digest


def configure_remote(project: Path, remote: str) -> None:
    """Make ``remote`` the project's default remote in its local DVC configuration. An S3 remote names the data key for its uploads (``sse`` and
    ``sse_kms_key_id``, which dvc-s3 passes on), because the bucket policy denies a write without it; with no key in ``DATA_KEY_ARN`` it is refused before
    DVC runs. A folder remote needs no key."""
    options: dict[str, str] = {}
    if remote.startswith("s3://"):
        try:
            options = {"sse": data_key.ENCRYPTION, "sse_kms_key_id": data_key.data_key()}
        except data_key.DataKeyError as error:
            raise BaselineError(f"the DVC remote cannot be configured: {error}") from None
    run_dvc(["remote", "add", "--local", "--force", "--default", "store", remote], project, 120)
    for option, value in options.items():
        run_dvc(["remote", "modify", "--local", "store", option, value], project, 120)


def ensure_remote(project: Path) -> None:
    """Make the project's default remote the one in DVC_REMOTE_URL, or confirm that it already has one.

    DVC does not read DVC_REMOTE_URL itself, and the tracked ``.dvc/config`` holds no remote, so a task that starts from the code archive has none. Without one
    ``dvc pull`` prints "Everything is up to date" and then fails its checkout, which hides the cause; this refuses by name before any fetch. A rerun writes the
    same local setting.
    """
    remote = os.environ.get("DVC_REMOTE_URL", "")
    if remote:
        configure_remote(project, remote)
    try:
        run_dvc(["remote", "default"], project, 120)
    except BaselineError:
        raise BaselineError("no DVC remote is configured for the project; set DVC_REMOTE_URL to the remote's URL") from None


def fetch_artifact(store: RunStore, run_id: str, path: str, folder: Path) -> Path:
    """Download one artifact of the run into ``folder``. It is a BaselineRefused only when both answers say that the run does not hold it: the download ended
    with the store's not-found answer (``ABSENT_FROM_RUN``, or FileNotFoundError from a store that is a folder), and a listing shows other artifacts of the
    run and not this one. The MLflow 3.18.0 client gives the not-found answer for every failed download, an outage included, so that answer alone proves
    nothing, and neither does an empty listing. Every other failure is a BaselineError."""
    unreadable: tuple[type[Exception], ...] = (OSError, ValueError, KeyError, *tracking_client_errors())
    try:
        return Path(store.download_artifacts(run_id, path, str(folder)))
    except unreadable as error:
        cause = type(error).__name__
        if not isinstance(error, FileNotFoundError) and getattr(error, "error_code", "") != ABSENT_FROM_RUN:
            raise BaselineError(f"{path} of run {run_id} cannot be read ({cause})") from None
    parent = str(PurePosixPath(path).parent)
    try:
        held = {str(item.path) for item in store.list_artifacts(run_id, parent)}
        top = set() if held else {str(item.path) for item in store.list_artifacts(run_id)}
    except unreadable as error:
        raise BaselineError(f"{path} of run {run_id} cannot be read ({cause}) and the run cannot be listed ({type(error).__name__})") from None
    if path in held:
        raise BaselineError(f"{path} is in run {run_id} and cannot be read ({cause})")
    if not held and (not top or PurePosixPath(path).parts[0] in top):
        raise BaselineError(f"{path} of run {run_id} cannot be read ({cause}) and no listing of the run shows that it is absent")
    raise BaselineRefused(f"{path} is not in run {run_id} ({cause})")


def load(run: Run, *, project: Path = ROOT, deadlines: Deadlines | None = None) -> Path:
    """Fetch the exact matrix a run recorded and return its path; any mismatch raises and leaves no unverified file at the matrix path. A baseline that
    is absent or damaged is a BaselineRefused, and any other failure a BaselineError."""
    limits = deadlines or Deadlines()
    tags = run.store.get_run(run.run_id).data.tags
    if HASH_TAG not in tags or PATH_TAG not in tags:
        raise BaselineRefused(f"run {run.run_id} has no recorded baseline: the tags {HASH_TAG} and {PATH_TAG} are not both set")
    relative = Path(tags[PATH_TAG])
    if relative.is_absolute() or ".." in relative.parts:
        raise BaselineRefused(f"the recorded matrix path {relative} is not a path inside the DVC project")
    scratch = Path(tempfile.mkdtemp(prefix="dvc_baseline_"))
    try:
        try:
            downloaded = fetch_artifact(run.store, run.run_id, f"{ARTIFACT_FOLDER}/{relative.name}.dvc", scratch)
        except BaselineError as error:
            raise type(error)(f"the metafile artifact {error}") from None
        if file_digest(downloaded, "sha256") != tags[HASH_TAG]:
            raise BaselineRefused(f"the metafile of run {run.run_id} does not match the recorded hash tag {HASH_TAG}; nothing was fetched")
        expected = metafile_md5(downloaded)
        metafile = project / f"{relative}.dvc"
        metafile.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(downloaded, metafile)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    matrix = project / relative
    ensure_remote(project)
    try:
        run_dvc(["pull", "--force", f"{relative}.dvc"], project, limits.pull)
    except BaselineError as error:
        failure = BaselineRefused if f"{ABSENT_FROM_REMOTE}:\nmd5: {expected}" in str(error) else BaselineError
        raise failure(f"dvc pull could not fetch the matrix of run {run.run_id}: {error}") from error
    if not matrix.is_file():
        raise BaselineError(f"dvc pull ended without an error and left no matrix of run {run.run_id}")
    if file_digest(matrix, "md5") != expected:
        matrix.unlink()
        raise BaselineRefused(f"the fetched matrix of run {run.run_id} does not match the MD5 in its metafile; it was removed")
    return matrix
