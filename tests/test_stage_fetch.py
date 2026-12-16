"""``services/hai/stage_fetch.py`` is the one program that downloads the staged code archive of a run into a job container, so it must check what it unpacks.

The real program runs with ``python -I``, against the loopback bucket of
``tests/stage_fetch_support.py``. It must unpack the archive whose SHA-256 is ``CODE_SHA256`` and nothing else, refuse a run ID that names no code run before
it sends a request, and refuse an archive member that leaves the folder. Its command line writes to /workspace and nowhere else, whatever the working folder
is. A case passes a temporary folder to ``main`` through a driver, as the program has no other way to be pointed at one.
The AWS credentials, the IAM grant and the network of the task are not exercised here.
"""

from __future__ import annotations

import sys
from pathlib import Path

from scripts.process import CompletedProcess, run_command
from tests.stage_fetch_support import RUN_ID, archive, bucket, environment
from tests.support import check

PROGRAM = Path(__file__).resolve().parents[1] / "services" / "hai" / "stage_fetch.py"
DRIVER = "import sys; from pathlib import Path; sys.path.insert(0, sys.argv[1]); import stage_fetch; sys.exit(stage_fetch.main(Path(sys.argv[2])))"


def fetch(folder: Path, env: dict[str, str]) -> CompletedProcess[str]:
    """Run ``main`` once with ``folder`` as the destination, which stands for /workspace."""
    folder.mkdir(exist_ok=True)
    return run_command(sys.executable, ["-I", "-c", DRIVER, str(PROGRAM.parent), str(folder)], cwd=folder.parent, env=env, timeout=90)


def test_the_command_line_writes_to_workspace_and_never_to_the_working_folder(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    folder = tmp_path / "elsewhere"
    folder.mkdir()
    with bucket(tmp_path, content) as endpoint:
        result = run_command(sys.executable, ["-I", str(PROGRAM)], cwd=folder, env=environment(endpoint, content), timeout=90)
    check(sorted(folder.iterdir()) == [], f"the program wrote into its working folder: {sorted(folder.iterdir())}")
    if not Path("/workspace").is_dir():
        check(result.returncode == 1 and "/workspace is not a folder" in result.stderr, f"{result.returncode} {result.stderr}")


def test_the_archive_that_matches_its_digest_is_unpacked_into_the_code_folder(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    with bucket(tmp_path, content) as endpoint:
        result = fetch(tmp_path / "workspace", environment(endpoint, content))
    check(result.returncode == 0, result.stderr)
    check((tmp_path / "workspace" / "code" / "scripts" / "hello.py").read_text() == "VALUE = 1\n", "the archive was not unpacked")
    check((tmp_path / "workspace" / "code.tar.gz").read_bytes() == content, "the archive is kept beside the code folder, as the pin phase checks it again")


def test_an_archive_that_differs_from_its_digest_is_refused_and_not_unpacked(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    with bucket(tmp_path, content) as endpoint:
        env = environment(endpoint, archive({"scripts/hello.py": b"VALUE = 2\n"}))
        result = fetch(tmp_path / "workspace", env)
    check(result.returncode != 0 and "differs from CODE_SHA256" in result.stderr, f"{result.returncode} {result.stderr}")
    check(not (tmp_path / "workspace" / "code").exists(), "a refused archive was unpacked")


def test_a_missing_digest_refuses_the_archive(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    with bucket(tmp_path, content) as endpoint:
        result = fetch(tmp_path / "workspace", environment(endpoint, None))
    check(result.returncode != 0 and "differs from CODE_SHA256" in result.stderr, f"{result.returncode} {result.stderr}")
    check(not (tmp_path / "workspace" / "code").exists(), "an archive without a digest was unpacked")


def test_a_run_id_that_names_no_code_run_is_refused_before_any_request(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    for bad in ("", "../other/run", f"{RUN_ID}/extra", "Run One"):
        env = environment("http://127.0.0.1:9", content, run_id=bad)
        result = fetch(tmp_path / "workspace", env)
        check(result.returncode != 0 and "CODE_RUN_ID is not a code run ID" in result.stderr, f"{bad!r}: {result.returncode} {result.stderr}")
        check(not (tmp_path / "workspace" / "code.tar.gz").exists(), f"{bad!r}: a download was started")


def test_a_member_that_leaves_the_code_folder_is_refused(tmp_path: Path) -> None:
    content = archive({"../escaped.txt": b"outside\n"})
    with bucket(tmp_path, content) as endpoint:
        result = fetch(tmp_path / "workspace", environment(endpoint, content))
    check(result.returncode != 0 and "outside the destination" in result.stderr, f"{result.returncode} {result.stderr}")
    check(not (tmp_path / "workspace" / "escaped.txt").exists(), "a member was written outside the code folder")


def test_a_symlink_at_the_code_folder_is_refused_and_the_folder_it_points_to_stays_empty(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    sibling = tmp_path / "sibling"
    sibling.mkdir()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "code").symlink_to(sibling, target_is_directory=True)
    with bucket(tmp_path, content) as endpoint:
        result = fetch(workspace, environment(endpoint, content))
    check(result.returncode != 0 and "is a symbolic link" in result.stderr, f"{result.returncode} {result.stderr}")
    check(sorted(sibling.iterdir()) == [], f"the archive was unpacked through the link: {sorted(sibling.iterdir())}")
    check(not (workspace / "code.tar.gz").exists(), "an archive was downloaded for a destination that is refused")


# The link appears while the archive downloads, after the program looked at the code folder: the driver makes it when the download ends.
LINK_DRIVER = """
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import stage_fetch
workspace, sibling = Path(sys.argv[2]), sys.argv[3]
client = stage_fetch.boto3.client
class Linking:
    def __init__(self, inner):
        self.inner = inner
    def download_file(self, *arguments):
        self.inner.download_file(*arguments)
        os.symlink(sibling, workspace / "code", target_is_directory=True)
stage_fetch.boto3.client = lambda *arguments, **options: Linking(client(*arguments, **options))
sys.exit(stage_fetch.main(workspace))
"""


def test_a_symlink_made_at_the_code_folder_during_the_download_is_refused_before_the_unpacking(tmp_path: Path) -> None:
    content = archive({"scripts/hello.py": b"VALUE = 1\n"})
    sibling = tmp_path / "sibling"
    sibling.mkdir()
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with bucket(tmp_path, content) as endpoint:
        arguments = ["-I", "-c", LINK_DRIVER, str(PROGRAM.parent), str(workspace), str(sibling)]
        result = run_command(sys.executable, arguments, cwd=tmp_path, env=environment(endpoint, content), timeout=90)
    check(result.returncode != 0 and "is a symbolic link" in result.stderr, f"{result.returncode} {result.stderr}")
    check(sorted(sibling.iterdir()) == [], f"the archive was unpacked through the link: {sorted(sibling.iterdir())}")
