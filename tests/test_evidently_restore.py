"""``services/hai/evidently_restore.py`` is the whole command of the Evidently UI restore container, whose image has no shell.

The shell command ran ``monitoring.live_restore`` from the reviewed checkout and, only when that succeeded, handed the rebuilt workspace to the job user.
Every case runs the real script with ``python -I -B`` as the container does, on temporary folders, with a stand-in ``monitoring.live_restore`` package in a
stand-in checkout. Only the folder and user constants of the script are replaced. The S3 read, the image and the job user 10001 are not exercised here.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from scripts.process import CompletedProcess, run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "services" / "hai" / "evidently_restore.py"
STAND_IN = """
import argparse, json, os, sys
from pathlib import Path
parser = argparse.ArgumentParser()
parser.add_argument("--bucket", required=True)
parser.add_argument("--workspace", required=True)
arguments = parser.parse_args()
workspace = Path(arguments.workspace)
(workspace / "project" / "snapshots").mkdir(parents=True)
(workspace / "project" / "snapshots" / "run.json").write_text(json.dumps({"bucket": arguments.bucket, "cwd": os.getcwd(), "name": __name__}))
sys.exit(int(Path("status").read_text()))
"""


def prepared(folder: Path, status: int = 0) -> tuple[Path, int]:
    """The script with its constants pointed at the folder and at another group of the user, a stand-in checkout and a workspace with a link out of it."""
    repository = folder / "repo"
    (repository / "monitoring").mkdir(parents=True)
    (repository / "monitoring" / "__init__.py").write_text("")
    (repository / "monitoring" / "live_restore.py").write_text(STAND_IN)
    (repository / "status").write_text(str(status))
    workspace = folder / "workspace"
    workspace.mkdir()
    (folder / "outside").write_text("kept")
    (workspace / "link").symlink_to(folder / "outside")
    other = [group for group in os.getgroups() if group != workspace.stat().st_gid]
    check(bool(other), "the user needs a second group, so that a change of group can be seen")
    constants = {
        'REPOSITORY = "/opt/hai/repo"': f"REPOSITORY = {str(repository)!r}",
        'WORKSPACE = "/workspace"': f"WORKSPACE = {str(workspace)!r}",
        "USER = 10001": f"USER = {os.getuid()}",
        "GROUP = 10001": f"GROUP = {other[0]}",
    }
    text = SCRIPT.read_text()
    for old, new in constants.items():
        check(old in text, f"the script no longer holds {old}")
        text = text.replace(old, new)
    (folder / "evidently_restore.py").write_text(text)
    return workspace, other[0]


def restore(folder: Path, **variables: str) -> CompletedProcess[str]:
    """Run the script that ``prepared`` wrote in the folder, as the container does."""
    environment = {name: value for name, value in os.environ.items() if name != "DATA_BUCKET_NAME"}
    return run_command(sys.executable, ["-I", "-B", "evidently_restore.py"], cwd=folder, env={**environment, **variables}, timeout=60)


def test_the_restore_hands_the_rebuilt_workspace_to_the_job_user(tmp_path: Path) -> None:
    workspace, group = prepared(tmp_path)
    outside = (tmp_path / "outside").stat().st_gid
    result = restore(tmp_path, DATA_BUCKET_NAME="example-bucket")
    check(result.returncode == 0, f"{result.returncode} {result.stderr}")
    snapshot = workspace / "project" / "snapshots" / "run.json"
    record = json.loads(snapshot.read_text())
    check(record["bucket"] == "example-bucket" and Path(record["cwd"]).resolve() == (tmp_path / "repo").resolve(), f"the restore ran as {record}")
    check(record["name"] == "__main__", "the module must run as the main module")
    check(
        all(path.stat().st_gid == group for path in (workspace, snapshot.parent.parent, snapshot.parent, snapshot)), "the workspace must belong to the job user"
    )
    check((tmp_path / "outside").stat().st_gid == outside, "a link out of the workspace was followed")


def test_a_failed_restore_hands_nothing_over_and_fails(tmp_path: Path) -> None:
    workspace, group = prepared(tmp_path, status=3)
    result = restore(tmp_path, DATA_BUCKET_NAME="example-bucket")
    check(result.returncode == 3, f"{result.returncode} {result.stderr}")
    check(workspace.stat().st_gid != group, "a failed restore must leave the workspace as it was")


def test_a_missing_bucket_name_stops_the_restore(tmp_path: Path) -> None:
    workspace, _group = prepared(tmp_path)
    result = restore(tmp_path)
    check(result.returncode != 0 and "DATA_BUCKET_NAME" in result.stderr, f"{result.returncode} {result.stderr}")
    check(not (workspace / "project").exists(), "nothing may be restored without the bucket")
