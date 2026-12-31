"""The parts of the owner scripts end-to-end run: a run, a part or a group that checked nothing fails and is named."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

import pytest

from scripts.infrastructure import run_owner_scripts_e2e as owner
from scripts.process import CompletedProcess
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


@pytest.mark.parametrize(
    ("line", "named"),
    [
        (":", ""),
        ("echo x > stray.txt", "the path 'stray.txt' is"),
        ("echo x > calls/900", "the path 'calls/900' is"),
        ("/bin/mkdir -p plans", "the path 'plans/' is"),
        ("/bin/rm -f typed", "the path 'typed' is ('gone', b'')"),
        ("/bin/chmod 600 typed", "the path 'typed' is ('-rw-------', "),
        ("/bin/ln -sf ../recorder bin/git", "b'../recorder') and not None"),
        ('/bin/ln -sf "$OWNER_ROOT/./recorder" bin/git', "/./recorder') and not None"),
        ("printf '\\r' >&2", "the error text is '\\r"),
        ("printf '\\377' >&2", "the error text is '\\\\xff"),
    ],
)
def test_a_scene_names_whatever_else_its_run_leaves(tmp_path: Path, line: str, named: str) -> None:
    recorder = owner.RECORDER.replace("call=0\n", f"{line}\ncall=0\n", 1)
    sheet = owner.Sheet(owner.RESOLVE, owner.script_text(owner.RESOLVE), ("resolved",), recorder)
    scene = owner.SCENES[owner.RESOLVE]["resolved"]
    mask = os.umask(0o077)
    try:
        run = owner.scene_run(tmp_path.resolve(), sheet, scene, owner.TRANSCRIPTS[owner.RESOLVE])
    finally:
        os.umask(mask)
    found = owner.differences(run, owner.RESOLVE, scene)
    check(named in found[0] if named else not found, f"the differences are {found}")


@pytest.mark.parametrize(("code", "end", "errors", "good"), [(0, "", "", True), (7, "", "", False), (0, "\r", "", False), (0, "", "failed", False)])
def test_a_command_is_judged_by_all_that_it_leaves(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, code: int, end: str, errors: str, good: bool) -> None:
    settings = {"aws_profile": owner.PROFILE, "aws_region": owner.REGION, "project_name": owner.PROJECT}

    def answer(_program: str, arguments: list[str], **options: Any) -> CompletedProcess[str]:
        value = settings.get(arguments[-1], "")
        printed = f"{value}{end}\n" if value else end
        return CompletedProcess(arguments, code, printed if options.get("keep_newlines") else printed.replace("\r\n", "\n"), errors)

    monkeypatch.setattr(owner, "run_command", answer)
    for name, checks in (("settings", owner.dotenv_checks(tmp_path)), ("syntax", owner.pasteable_checks("a script", "true\n", tmp_path))):
        judged = {label: passed for label, passed in checks.items() if "the real command" in label or label.endswith(" -n as delivered")}
        check(bool(judged) and set(judged.values()) == {good}, f"{name}: the checks are {judged}")


@pytest.mark.parametrize(("code", "printed", "hint"), [(0, "", "the hint"), (1, "", ""), (0, "more", "")])
def test_the_hint_of_a_failed_apply_needs_a_good_end(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, code: int, printed: str, hint: str) -> None:
    monkeypatch.setattr(owner, "run_command", lambda *_arguments, **_options: CompletedProcess([], code, printed, "the hint"))
    check(owner.printed_resolve_hint(tmp_path) == hint, "the hint is not judged by the whole end of its run")


@pytest.mark.parametrize(("line", "named"), [(":", ""), ("echo x > stray.txt", ": stray.txt"), ("trap 'exit 3' EXIT", ": the exit status 3")])
def test_a_refused_call_leaves_nothing(tmp_path: Path, line: str, named: str) -> None:
    checks = owner.refused_checks(tmp_path / "refused", "a call", [(f"{line}; tee proof", "may not run")], [])
    label, passed = next(iter(checks.items()))
    check(passed != bool(named) and label.endswith(f"write nothing{named}"), f"the check is {label}: {passed}")


def test_a_script_with_other_line_ends_fits_no_form(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    (tmp_path / owner.RESOLVE).write_bytes((owner.OWNER_FOLDER / owner.RESOLVE).read_bytes().replace(b"\n", b"\r\n"))
    monkeypatch.setattr(owner, "OWNER_FOLDER", tmp_path)
    check(bool(owner.form_problems(owner.script_text(owner.RESOLVE))), "the line ends are lost")
