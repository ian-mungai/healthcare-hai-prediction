"""Download the staged code archive of a run, check it against ``CODE_SHA256`` and unpack it. The first container of a job task runs this file.

Every image that runs such a container holds it at /opt/hai/stage_fetch.py, so a task never reads its first program from the archive it is about to fetch. The
command line writes to /workspace and nowhere else, whatever its working folder is: the archive is kept there as ``code.tar.gz`` (the pin phase checks it again)
and unpacked into ``code``. A symbolic link at ``code`` is refused before the download and again before the unpacking, so nothing is written through it.
The run is named by ``CODE_RUN_ID``, the bucket by ``DATA_BUCKET_NAME`` and the expected SHA-256 of the archive by ``CODE_SHA256``. A refusal ends the program
with a message and a non-zero status, and a refused archive is never unpacked.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
import tarfile
from pathlib import Path

import boto3

CODE_RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}|[a-z]+(?:_[a-z]+)*_[a-f0-9]{8}(?:_[0-9]{1,2}){0,2}")
WORKSPACE = Path("/workspace")


def main(workspace: Path = WORKSPACE) -> int:
    """Fetch, check and unpack the archive of the run into ``workspace``. Only a test passes another folder; the command line uses /workspace."""
    run = os.environ["CODE_RUN_ID"]
    if not CODE_RUN_ID.fullmatch(run):
        sys.stderr.write("stage_fetch: CODE_RUN_ID is not a code run ID\n")
        return 1
    if not workspace.is_dir():
        sys.stderr.write(f"stage_fetch: {workspace} is not a folder\n")
        return 1
    destination = workspace / "code"
    if destination.is_symlink():
        sys.stderr.write(f"stage_fetch: {destination} is a symbolic link\n")
        return 1
    archive_path = workspace / "code.tar.gz"
    boto3.client("s3").download_file(os.environ["DATA_BUCKET_NAME"], f"lakehouse/run_stage/{run}/inputs/code.tar.gz", str(archive_path))
    if hashlib.sha256(archive_path.read_bytes()).hexdigest() != os.environ["CODE_SHA256"]:
        sys.stderr.write("stage_fetch: code.tar.gz differs from CODE_SHA256\n")
        return 1
    if destination.is_symlink():
        sys.stderr.write(f"stage_fetch: {destination} is a symbolic link (made during the download)\n")
        return 1
    with tarfile.open(archive_path) as archive:
        archive.extractall(destination, filter="data")
    return 0


if __name__ == "__main__":
    sys.exit(main())
