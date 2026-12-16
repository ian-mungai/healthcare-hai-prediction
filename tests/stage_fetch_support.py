"""A loopback bucket for the cases of ``services/hai/stage_fetch.py``, which is the one program that downloads the staged code archive of a run.

The real program runs with the real boto3 against it through ``AWS_ENDPOINT_URL_S3``, as the AWS task does against S3. Only the bucket is a stand-in: it answers
path-style GET and HEAD requests from a folder, so the credentials, the IAM grant and the network of the task are not exercised here.
"""

from __future__ import annotations

import hashlib
import io
import os
import socket
import tarfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BUCKET = "example-bucket"
RUN_ID = "20261209T000000Z-0a1b2c3d"
KEY_FOLDER = f"lakehouse/run_stage/{RUN_ID}/inputs"


def archive(members: dict[str, bytes]) -> bytes:
    """A gzip tar archive of the named files."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, content in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


def environment(endpoint: str, archive_bytes: bytes | None, run_id: str = RUN_ID) -> dict[str, str]:
    """The variables of a fetch container, pointing the program at ``endpoint``. The digest is the archive's own unless ``archive_bytes`` is None."""
    digest = "" if archive_bytes is None else hashlib.sha256(archive_bytes).hexdigest()
    base = {name: value for name, value in os.environ.items() if not name.startswith(("AWS_", "CODE_", "DATA_BUCKET"))}
    return {
        **base,
        "DATA_BUCKET_NAME": BUCKET,
        "CODE_RUN_ID": run_id,
        "CODE_SHA256": digest,
        "AWS_ENDPOINT_URL_S3": endpoint,
        "AWS_ACCESS_KEY_ID": "example_key",
        "AWS_SECRET_ACCESS_KEY": "example_secret",
        "AWS_REGION": "us-west-2",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_MAX_ATTEMPTS": "1",
    }


@contextmanager
def bucket(root: Path, archive_bytes: bytes | None) -> Iterator[str]:
    """Serve ``archive_bytes`` at the key of the run's code archive (nothing when None) and yield the endpoint URL."""
    folder = root / "served" / BUCKET / KEY_FOLDER
    folder.mkdir(parents=True)
    if archive_bytes is not None:
        (folder / "code.tar.gz").write_bytes(archive_bytes)
    handler = partial(SimpleHTTPRequestHandler, directory=str(root / "served"))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@contextmanager
def silent_endpoint() -> Iterator[str]:
    """An endpoint that takes every connection and never answers, so a download waits until the caller stops it."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    try:
        yield f"http://127.0.0.1:{listener.getsockname()[1]}"
    finally:
        listener.close()
