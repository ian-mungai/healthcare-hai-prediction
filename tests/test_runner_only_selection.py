"""A runner never passes without a run: a ``--only`` value that selects nothing is refused, alone or beside a valid one, so a mistyped name is no pass, and a
case that ends with an exit of status 0 is a failed case."""

import sys
import types
from collections.abc import Callable
from pathlib import Path

import pytest

from scripts import data_key
from scripts.infrastructure import run_openmetadata_e2e, run_secret_metadata_e2e
from scripts.lakehouse import run_bronze_run_e2e, run_code_archive_e2e, run_feature_columns_e2e, run_feature_sources_e2e, run_layer_run_e2e
from tests.support import check

UNKNOWN = "no_such_case_7c1e"
RUNNERS = {
    "bronze_alone": (run_bronze_run_e2e.main, ["--only", UNKNOWN]),
    "bronze_beside": (run_bronze_run_e2e.main, ["--only", "the check phase refuses missing table checks", "--only", UNKNOWN]),
    "code_archive": (run_code_archive_e2e.main, ["--only", "the check accepts an empty file", "--only", UNKNOWN]),
    "layer_run": (run_layer_run_e2e.main, ["--only", "reload: only the features task takes a reload launch", "--only", UNKNOWN]),
    "feature_sources": (run_feature_sources_e2e.main, ["--list-cases", "--only", "committed_files_admitted", "--only", UNKNOWN]),
    "feature_columns": (run_feature_columns_e2e.main, ["--list-cases", "--only", "committed_files", "--only", UNKNOWN]),
    "openmetadata": (run_openmetadata_e2e.main, ["--only", UNKNOWN]),
    "openmetadata_before": (run_openmetadata_e2e.main, ["--only", UNKNOWN, "--only", "dag_runs_one_broker_step_with_bounds_and_no_schedule"]),
    "openmetadata_after": (run_openmetadata_e2e.main, ["--only", "dag_runs_one_broker_step_with_bounds_and_no_schedule", "--only", UNKNOWN]),
}


def refused(main: Callable[[], int], arguments: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Run a command's ``main`` with the given command line and require argparse's refusal, naming the unknown value."""
    monkeypatch.setattr(sys, "argv", ["runner", *arguments])
    try:
        code: object = main()
    except SystemExit as stopped:
        code = stopped.code
    printed = capsys.readouterr()
    check(code == 2, f"exit {code}: {printed.out}{printed.err}")
    check(UNKNOWN in printed.err, printed.err)


@pytest.mark.parametrize("runner", sorted(RUNNERS))
def test_a_runner_refuses_an_only_value_that_selects_nothing(runner: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    main, arguments = RUNNERS[runner]
    refused(main, arguments, monkeypatch, capsys)


def leaves(*arguments: object, **options: object) -> None:
    raise SystemExit(0)


@pytest.mark.parametrize("runner", [run_bronze_run_e2e, run_code_archive_e2e, run_layer_run_e2e])
def test_a_case_that_exits_with_status_0_is_a_failed_case(
    runner: types.ModuleType, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(runner, "CASES", {"it leaves": leaves})
    monkeypatch.setattr(sys, "argv", ["runner"])
    failed_run(runner.main, capsys)


def test_an_openmetadata_case_that_exits_with_status_0_is_a_failed_case(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(run_openmetadata_e2e, "CASES", [leaves])
    monkeypatch.setattr(sys, "argv", ["runner"])
    failed_run(run_openmetadata_e2e.main, capsys)


@pytest.mark.parametrize("runner", [run_feature_columns_e2e, run_feature_sources_e2e])
def test_a_feature_run_that_exits_with_status_0_is_a_failed_run(
    runner: types.ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(runner, "run", leaves)
    monkeypatch.setattr(sys, "argv", ["runner", "--output-directory", str(tmp_path / "output")])
    failed_run(runner.main, capsys)


def failed_run(main: Callable[[], int], capsys: pytest.CaptureFixture[str]) -> None:
    """Run a command's ``main`` and require status 1 and a line that names the failure."""
    try:
        code: object = main()
    except SystemExit as stopped:
        code = stopped.code
    printed = capsys.readouterr()
    check(code == 1, f"exit {code}: {printed.out}{printed.err}")
    check("SystemExit" in printed.out + printed.err, printed.out + printed.err)


def test_the_secret_metadata_runner_refuses_an_unknown_name_and_makes_no_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv(data_key.VARIABLE, data_key.MANAGED_KEY)  # the runner sets it for its own process
    output = tmp_path / "output"
    refused(run_secret_metadata_e2e.main, ["--out", str(output), "--only", "naive_direct_apply", "--only", UNKNOWN], monkeypatch, capsys)
    check(not output.exists(), "no output folder is made for a refused run")
