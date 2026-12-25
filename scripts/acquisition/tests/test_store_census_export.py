"""The Census export command, from a browser download to the checks before storage, with the publisher and the download record replaced."""

import io
import plistlib
import sys
import zipfile
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.acquisition import store_census_export as export
from scripts.acquisition.archive_review import PageMember
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests.test_capture import Opener, Response
from tests.support import check

URL = "https://data.census.gov/api/access/table/download?download_id=synthetic"
DATA = "ACSST5Y2020.S1701-Data.csv"


@pytest.mark.parametrize(
    "page",
    [b"<!-- maintenance --><p>Unavailable</p>", b"\xef\xbb\xbf<html>\n<body>\nUnavailable\n</body>\n</html>\n"],
    ids=["one_line", "several_lines"],
)
def test_an_export_whose_data_member_is_a_page_is_refused_as_a_page_before_it_is_parsed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, page: bytes) -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(DATA, page)
        archive.writestr(DATA.replace("Data.csv", "Column-Metadata.csv"), b"Column Name,Label\n")
        archive.writestr(DATA.replace("Data.csv", "Table-Notes.txt"), b"<notes> of the publisher\n")
    download = tmp_path / "export.zip"
    download.write_bytes(buffer.getvalue())
    (tmp_path / "config").symlink_to(REPO_ROOT / "config")
    commands: list[str] = []

    def origins(argv: list[str], **_options: Any) -> SimpleNamespace:
        commands.append(argv[0])
        return SimpleNamespace(stdout=plistlib.dumps([URL], fmt=plistlib.FMT_BINARY).hex())

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(export, "executable", lambda name: name)
    monkeypatch.setattr(export, "run_argv", origins)
    monkeypatch.setattr(export, "capture", partial(export.capture, opener=Opener(Response(buffer.getvalue()))))
    monkeypatch.setattr(sys, "argv", ["store_census_export", "--download", str(download), "--table", "S1701", "--years", "2020"])
    with pytest.raises(PageMember, match=f"html_instead_of_data: {DATA}"):
        export.main()
    check(commands == ["xattr"], f"the command stops before it reads the storage settings: {commands}")
