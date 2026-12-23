"""The parts of the owner scripts end-to-end run: a run, a part or a group that checked nothing fails and is named."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from scripts.infrastructure import run_owner_scripts_e2e as owner
from tests.support import check

GOOD = {"checks": {"one check": True}}


@pytest.mark.parametrize("part", ["quiet", "all"])
@pytest.mark.parametrize(("results", "named"), [({}, "quiet"), ({"empty": {}}, "empty"), ({"full": {"one": True}, "empty": {}}, "empty")])
def test_a_part_or_group_without_a_check_fails_the_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, part: str, results: dict[str, dict[str, bool]], named: str
) -> None:
    monkeypatch.setattr(owner, "PARTS", {"good": lambda _folder: GOOD, "quiet": lambda _folder: results})
    monkeypatch.setattr(sys, "argv", ["run", "--part", part, "--out", str(tmp_path / "out")])
    check(owner.main() == 1, "the run passed")
    failures = [line for line in capsys.readouterr().out.splitlines() if line.startswith("FAIL ")]
    check(failures == [f"FAIL {named}: ran no check"], f"the failures are {failures}")


def test_a_run_without_a_part_fails(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    monkeypatch.setattr(owner, "PARTS", {})
    monkeypatch.setattr(sys, "argv", ["run", "--out", str(tmp_path / "out")])
    check(owner.main() == 1, "the run passed")
    check("FAIL all: ran no check" in capsys.readouterr().out, "the run is not named")


def test_a_part_with_passing_checks_passes(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path) -> None:
    monkeypatch.setattr(owner, "PARTS", {"good": lambda _folder: GOOD})
    monkeypatch.setattr(sys, "argv", ["run", "--part", "good", "--out", str(tmp_path / "out")])
    check(owner.main() == 0, "the run failed")
    check("1 of 1 checks passed" in capsys.readouterr().out, "the count changed")
