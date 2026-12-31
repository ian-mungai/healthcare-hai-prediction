"""E2E for the DVC training baseline (decision 20): record a training matrix and load the exact file back from a run.

Run from the repository root after ``python -m scripts.quality.install_dvc``: ``python -m scripts.training.run_dvc_baseline_e2e``. Every case uses the real
pinned DVC in a throwaway Git checkout in a temporary folder (the tracked ``.dvc/config`` and ``.dvcignore`` copied in, a ``.gitignore`` that ignores
``data/`` and the matrix under ``data/``, as in the repository), a local folder as the DVC remote and a local stand-in for the MLflow run store that keeps the
MLflow file store layout (``<run>/artifacts/<path>`` and ``<run>/tags/<key>``) and the call shapes the helper uses. The matrix is a real Parquet file written
by DuckDB. Planted defects must fail visibly: a missing matrix, empty snapshot IDs, a wrong hash tag, a missing metafile, a missing baseline, an unwritable
remote, a store that denies the write or does not answer, a deadline, a replaced remote object, a site cache folder that cannot be written, a project with no
remote (the loader takes it from DVC_REMOTE_URL or refuses by name) and a rerun that must change nothing.
Results go to ``data/e2e/dvc_baseline/<UTC>/report.json``.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import duckdb

from scripts.process import SubprocessError, run_command
from scripts.training import dvc_baseline
from scripts.training.dvc_baseline import BaselineError, Deadlines, Run

ROOT = Path(__file__).resolve().parents[2]
DVC = str(ROOT / ".tools/dvc/bin/dvc")
SNAPSHOTS = {"gold.hai_features": "4021883701233", "silver.claims": "88120045511"}
Problems = list[str]
BUCKET, ACCOUNT = "bucket-for-tests", "111122223333"
DENIED_MESSAGE = (
    f"User: arn:aws:sts::{ACCOUNT}:assumed-role/trainer/run is not authorized to perform: kms:GenerateDataKey "
    f"on resource: arn:aws:kms:us-west-2:{ACCOUNT}:key/synthetic because no policy allows it"
)


class LocalRunStore:
    """A stand-in for the MLflow client on a file store: the same calls the helper makes, the same folder layout."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def run_folder(self, run_id: str) -> Path:
        return self.root / "0" / run_id

    def log_artifact(self, run_id: str, local_path: str, artifact_path: str | None = None) -> None:
        target = self.run_folder(run_id) / "artifacts" / (artifact_path or "")
        target.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, target / Path(local_path).name)

    def set_tag(self, run_id: str, key: str, value: str) -> None:
        tags = self.run_folder(run_id) / "tags"
        tags.mkdir(parents=True, exist_ok=True)
        (tags / key).write_text(value)

    def get_tags(self, run_id: str) -> Mapping[str, str]:
        tags = self.run_folder(run_id) / "tags"
        return {path.name: path.read_text() for path in tags.iterdir()} if tags.is_dir() else {}

    def get_run(self, run_id: str) -> SimpleNamespace:
        return SimpleNamespace(data=SimpleNamespace(tags=self.get_tags(run_id)))

    def download_artifacts(self, run_id: str, path: str, dst_path: str | None = None) -> str:
        source = self.run_folder(run_id) / "artifacts" / path
        if not source.is_file():
            raise FileNotFoundError(f"no artifact {path} in run {run_id}")
        target = Path(dst_path or tempfile.mkdtemp()) / Path(path).name
        shutil.copyfile(source, target)
        return str(target)

    def list_artifacts(self, run_id: str, path: str | None = None) -> list[SimpleNamespace]:
        artifacts = self.run_folder(run_id) / "artifacts"
        folder = artifacts / (path or "")
        return [SimpleNamespace(path=item.relative_to(artifacts).as_posix()) for item in sorted(folder.iterdir())] if folder.is_dir() else []


class Workspace:
    """A DVC project with a local remote, a run store and one Parquet matrix."""

    def __init__(self, top: Path) -> None:
        self.project = top / "project"
        self.remote = top / "remote"
        self.project.mkdir()
        self.remote.mkdir()
        self.store = LocalRunStore(top / "mlruns")
        self.run = Run(self.store, "run1")
        (self.project / ".dvc").mkdir()
        for name in (".dvc/config", ".dvc/.gitignore", ".dvcignore"):
            shutil.copyfile(ROOT / name, self.project / name)
        (self.project / ".gitignore").write_text("data/\n")
        for command, args in (("git", ["init", "--quiet"]), (DVC, ["remote", "add", "--local", "--default", "store", str(self.remote)])):
            if run_command(command, args, cwd=self.project, timeout=120).returncode:
                raise SubprocessError(f"{Path(command).name} {args[0]} failed in the temporary project")
        self.folder = self.project / "data" / "training" / "run1"
        self.folder.mkdir(parents=True)
        self.matrix = self.folder / "matrix.parquet"
        duckdb.sql("SELECT range AS id, range % 2 AS label FROM range(500)").write_parquet(str(self.matrix))
        self.original = hashlib.sha256(self.matrix.read_bytes()).hexdigest()

    def record(self, **options: Any) -> None:
        dvc_baseline.record(self.matrix, self.run, SNAPSHOTS, project=self.project, **options)

    def wipe_local_copies(self) -> None:
        """Remove the workspace file, its metafile and the DVC cache so that only the remote and the run keep the data."""
        self.matrix.unlink(missing_ok=True)
        (self.folder / "matrix.parquet.dvc").unlink(missing_ok=True)
        shutil.rmtree(self.project / ".dvc" / "cache", ignore_errors=True)

    def load(self) -> Path:
        return dvc_baseline.load(self.run, project=self.project)


def expect_error(action: Callable[[], object], needle: str) -> Problems:
    try:
        action()
    except BaselineError as error:
        return [] if needle in str(error) else [f"the error does not say {needle!r}: {str(error)[:300]}"]
    return [f"no BaselineError; expected one naming {needle!r}"]


def round_trip(top: Path) -> Problems:
    work = Workspace(top)
    problems: Problems = []
    for ignored in (work.matrix, work.folder / "matrix.parquet.dvc"):
        if run_command("git", ["check-ignore", "--quiet", str(ignored)], cwd=work.project, timeout=60).returncode:
            problems.append(f"{ignored.name} is not ignored by Git in the test checkout, so the case does not cover the repository layout")
    work.record()
    tags = work.store.get_tags("run1")
    for key, value in SNAPSHOTS.items():
        if tags.get(f"iceberg_snapshot.{key}") != value:
            problems.append(f"snapshot tag for {key} missing or wrong")
    metafile = work.folder / "matrix.parquet.dvc"
    if tags.get("dvc_metafile_sha256") != hashlib.sha256(metafile.read_bytes()).hexdigest():
        problems.append("the metafile hash tag does not match the metafile")
    if not (work.store.run_folder("run1") / "artifacts" / "dvc" / "matrix.parquet.dvc").is_file():
        problems.append("the metafile is not an artifact of the run")
    work.wipe_local_copies()
    loaded = work.load()
    if hashlib.sha256(loaded.read_bytes()).hexdigest() != work.original:
        problems.append("the loaded file differs from the recorded matrix")
    return problems


def idempotent_record(top: Path) -> Problems:
    work = Workspace(top)
    work.record()
    first = (dict(work.store.get_tags("run1")), (work.folder / "matrix.parquet.dvc").read_bytes())
    work.record()
    second = (dict(work.store.get_tags("run1")), (work.folder / "matrix.parquet.dvc").read_bytes())
    return [] if first == second else ["a second record changed the tags or the metafile"]


def wrong_hash_tag(top: Path) -> Problems:
    work = Workspace(top)
    work.record()
    work.store.set_tag("run1", "dvc_metafile_sha256", "0" * 64)
    work.wipe_local_copies()
    problems = expect_error(work.load, "hash")
    if work.matrix.exists():
        problems.append("a file was fetched although the hash tag did not match")
    return problems


def missing_metafile(top: Path) -> Problems:
    work = Workspace(top)
    work.record()
    shutil.rmtree(work.store.run_folder("run1") / "artifacts")
    work.wipe_local_copies()
    return expect_error(work.load, "metafile")


def missing_baseline(top: Path) -> Problems:
    work = Workspace(top)
    return expect_error(work.load, "no recorded baseline")


def missing_matrix(top: Path) -> Problems:
    work = Workspace(top)
    work.matrix.unlink()
    problems = expect_error(work.record, "matrix")
    if work.store.get_tags("run1") or (work.folder / "matrix.parquet.dvc").exists():
        problems.append("a failed record left tags or a metafile behind")
    return problems


def empty_snapshots(top: Path) -> Problems:
    work = Workspace(top)
    problems = expect_error(lambda: dvc_baseline.record(work.matrix, work.run, {}, project=work.project), "snapshot")
    if (work.folder / "matrix.parquet.dvc").exists():
        problems.append("dvc add ran although no snapshot IDs were given")
    return problems


def push_failure(top: Path) -> Problems:
    work = Workspace(top)
    work.remote.chmod(0o500)
    try:
        problems = expect_error(work.record, "dvc push")
    finally:
        work.remote.chmod(0o755)
    if work.store.get_tags("run1"):
        problems.append("tags were set although the push failed")
    return problems


@contextmanager
def denying_store() -> Iterator[str]:
    """The address of a stand-in for S3 that holds no object and denies every write. Its message names the caller and the key by ARN, as S3 does."""

    class Denied(BaseHTTPRequestHandler):
        def answer(self) -> None:
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            body = f"<Error><Code>AccessDenied</Code><Message>{DENIED_MESSAGE}</Message></Error>".encode()
            self.send_response(404 if self.command == "HEAD" else 403)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def log_message(self, *_: Any) -> None:
            return

    for command in ("GET", "HEAD", "PUT", "POST"):
        setattr(Denied, f"do_{command}", Denied.answer)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Denied)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def failed_store_names_no_bucket_and_no_account(top: Path) -> Problems:
    """DVC prints the address of an object and the text of the store when a call fails. The error keeps the cause without the bucket or an ARN."""
    work = Workspace(top)
    (top / "aws").write_text("")
    environment = {"AWS_CONFIG_FILE": str(top / "aws"), "AWS_SHARED_CREDENTIALS_FILE": str(top / "aws"), "AWS_ACCESS_KEY_ID": "synthetic"}
    environment |= {"AWS_SECRET_ACCESS_KEY": "synthetic", "AWS_DEFAULT_REGION": "us-west-2", "AWS_MAX_ATTEMPTS": "1", "AWS_EC2_METADATA_DISABLED": "true"}
    problems: Problems = []
    with mock.patch.dict(os.environ, environment), denying_store() as denying:
        dvc_baseline.run_dvc(["remote", "add", "--local", "--force", "--default", "store", f"s3://{BUCKET}/dvc/"], work.project, 120)
        for name, address, cause in (("denied", denying, "not authorized"), ("nothing listens", "http://127.0.0.1:9", "Could not connect")):
            dvc_baseline.run_dvc(["remote", "modify", "--local", "store", "endpointurl", address], work.project, 120)
            try:
                work.record()
            except BaselineError as error:
                text = str(error)
            else:
                problems.append(f"{name}: no BaselineError")
                continue
            problems += [f"{name}: the error does not say {need!r}: {text[-300:]}" for need in ("dvc push failed", cause) if need not in text]
            problems += [f"{name}: the error names the {label}" for label, value in (("bucket", BUCKET), ("account", ACCOUNT)) if value in text]
    return problems


def deadline(top: Path) -> Problems:
    work = Workspace(top)
    problems = expect_error(lambda: work.record(deadlines=Deadlines(add=0.05)), "deadline")
    if work.store.get_tags("run1"):
        problems.append("tags were set although the add ran out of time")
    return problems


def replaced_remote_object(top: Path) -> Problems:
    work = Workspace(top)
    work.record()
    for stored in work.remote.rglob("*"):
        if stored.is_file():
            stored.chmod(0o644)
            stored.write_bytes(b"not the matrix")
    work.wipe_local_copies()
    problems = expect_error(work.load, "matrix")
    if work.matrix.exists():
        problems.append("a file that does not match the recorded hash was left at the matrix path")
    return problems


def unwritable_site_cache(top: Path) -> Problems:
    """The training task's root file system is read-only, so DVC's default site cache (/var/tmp/dvc) cannot be created there; an inherited site cache
    folder that cannot be written stands in for it, and the record and load must keep their site cache inside the project."""
    work = Workspace(top)
    locked = top / "locked"
    locked.mkdir()
    locked.chmod(0o555)
    try:
        with mock.patch.dict(os.environ, {"DVC_SITE_CACHE_DIR": str(locked / "dvc")}):
            work.record()
            work.wipe_local_copies()
            loaded = work.load()
    finally:
        locked.chmod(0o755)
    problems: Problems = []
    if hashlib.sha256(loaded.read_bytes()).hexdigest() != work.original:
        problems.append("the loaded matrix differs from the recorded one")
    if not (work.project / ".dvc/tmp/site_cache").is_dir():
        problems.append("DVC did not keep its site cache at .dvc/tmp/site_cache inside the project")
    return problems


def remote_from_environment(top: Path) -> Problems:
    """The drift container holds the tracked ``.dvc/config`` without a remote, so the loader must take it from DVC_REMOTE_URL as the training task does."""
    work = Workspace(top)
    work.record()
    work.wipe_local_copies()
    (work.project / ".dvc/config.local").unlink()
    with mock.patch.dict(os.environ, {"DVC_REMOTE_URL": str(work.remote)}):
        loaded = work.load()
        repeated = work.load()
    problems: Problems = []
    if hashlib.sha256(loaded.read_bytes()).hexdigest() != work.original:
        problems.append("the loaded matrix differs from the recorded one")
    if repeated != loaded:
        problems.append("a second load did not return the same path")
    return problems


def user_without_a_name(top: Path) -> Problems:
    """A job container runs as a user ID that its password file does not hold and sets no user name. DVC asks for the name in every command, so a matrix must
    be recorded without one and loaded with an empty one. Python itself imports the stand-in for that password file in the DVC process."""
    work = Workspace(top)
    startup = top / "startup"
    startup.mkdir()
    marker = top / "asked"
    (startup / "sitecustomize.py").write_text(
        "import pwd\n"
        "def absent(uid):\n"
        f"    open({str(marker)!r}, 'a').close()\n"
        "    raise KeyError(f'getpwuid(): uid not found: {uid}')\n"
        "pwd.getpwuid = absent\n"
    )
    with mock.patch.dict(os.environ, {"PYTHONPATH": str(startup)}):
        for name in ("LOGNAME", "USER", "LNAME", "USERNAME"):
            os.environ.pop(name, None)
        bare = run_command(DVC, ["status"], cwd=work.project, env={**os.environ, "DVC_SITE_CACHE_DIR": str(top / "site")}, timeout=120)
        if not bare.returncode or not marker.is_file() or "No username set in the environment" not in bare.stdout + bare.stderr:
            return [f"DVC did not stop for the missing user name, so the case does not cover the container: {(bare.stdout + bare.stderr)[-300:]}"]
        work.record()
        work.wipe_local_copies()
        os.environ["LOGNAME"] = ""
        loaded = work.load()
    problems: Problems = []
    if hashlib.sha256(loaded.read_bytes()).hexdigest() != work.original:
        problems.append("the loaded matrix differs from the recorded one")
    return problems


def missing_remote(top: Path) -> Problems:
    """A project with no remote and no DVC_REMOTE_URL is refused by name before DVC runs, not with DVC's 'Checkout failed' that hides the cause."""
    work = Workspace(top)
    work.record()
    work.wipe_local_copies()
    (work.project / ".dvc/config.local").unlink()
    with mock.patch.dict(os.environ):
        os.environ.pop("DVC_REMOTE_URL", None)
        problems = expect_error(work.load, "no DVC remote")
    if work.matrix.exists():
        problems.append("a file was left at the matrix path although no remote was set")
    return problems


def main() -> int:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out = ROOT / "data" / "e2e" / "dvc_baseline" / stamp
    out.mkdir(parents=True)
    top = Path(tempfile.mkdtemp(prefix="dvc_baseline_e2e_"))
    results: list[dict[str, Any]] = []
    cases = (
        round_trip,
        idempotent_record,
        wrong_hash_tag,
        missing_metafile,
        missing_baseline,
        missing_matrix,
        empty_snapshots,
        push_failure,
        failed_store_names_no_bucket_and_no_account,
        deadline,
        replaced_remote_object,
        unwritable_site_cache,
        remote_from_environment,
        user_without_a_name,
        missing_remote,
    )
    try:
        for check in cases:
            folder = top / check.__name__
            folder.mkdir()
            try:
                problems = check(folder)
            except (SubprocessError, OSError, ValueError, BaselineError) as error:
                problems = [f"{type(error).__name__}: {error}"]
            results.append({"case": check.__name__, "passed": not problems, "problems": problems})
    finally:
        shutil.rmtree(top, ignore_errors=True)
    passed = sum(result["passed"] for result in results)
    report = out / "report.json"
    report.write_text(json.dumps({"pass": passed == len(results), "cases": results}, indent=2) + "\n")
    for result in results:
        sys.stdout.write(f"{'PASS' if result['passed'] else 'FAIL'} {result['case']}\n")
        for problem in result["problems"]:
            sys.stdout.write(f"  {problem}\n")
    sys.stdout.write(f"{passed}/{len(results)} passed; report {report}\n")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    os.umask(0o022)
    raise SystemExit(main())
