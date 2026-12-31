"""The capture of a release file is what bronze loads for its table in a set that has only this capture."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import test_manual_host_run
from scripts.acquisition.tests.test_release_file_units import COLLECTION, FileHost
from scripts.lakehouse import bronze
from tests.support import check
from tests.test_bronze_completion_records import list_raw
from tests.test_census_tables_bronze import ManifestStorage

isolated_environment = test_manual_host_run.isolated_environment


def test_bronze_selects_the_file_of_a_set_that_has_only_this_capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    host = FileHost(tmp_path)
    host.run(monkeypatch)
    [done] = host.completions()
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    folder = tmp_path / "bronze"
    folder.mkdir()
    shutil.copyfile(REPO_ROOT / bronze.TABLE_MAP, folder / "tables.json")
    list_raw(folder, COLLECTION)
    storage = ManifestStorage({key: value for key, value in host.world.bucket.objects.items() if key.endswith("/manifest.json") or key.startswith("raw/")})
    inputs, _ = bronze.discover(storage, "bucket", bronze.load_table_map(folder / "tables.json"), ["hhs_capacity_csv"])
    found = [(item["table"], item["key"]) for item in inputs]
    check(found == [("hhs_capacity_csv", done["data_objects"][0]["key"])], f"one object, this capture: {found}")
