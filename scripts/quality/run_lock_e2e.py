"""E2E for the single dependency lock: the exports of every group, the lock checks on the real lock and on planted defects, and hash-checked installs.

Run from the repository root after ``python scripts/quality/install_tools.py --tool uv``: ``.venv/bin/python -m scripts.quality.run_lock_e2e``.
Every group of pyproject.toml is exported from uv.lock: each requirement must be an exact pin with hashes, an export must repeat byte for byte, and
the Feast release must be the upgraded one in every group that pins it. The lock check must pass on the real lock. Planted defects use a scratch copy
of pyproject.toml and uv.lock: a declared dependency the lock does not hold, a package with no wheel in an image group, a model library that differs
between the training and the model API groups and a lock limited to three platforms, which must be reported for the hosts it leaves out. The image
requirement files are generated into a scratch tree, then a stale one is reported.
The import-linter group is then installed into a temporary environment with ``pip --require-hashes``: the good export installs at the pinned version, an
export with one wrong hash fails, and an export with no hash fails.
Results go to ``data/e2e/lock/<UTC>/report.json``.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.process import SubprocessError, TimeoutExpired, run_command
from scripts.quality import lock_env, python_version
from scripts.quality.repo_checks import load_yaml

ROOT = Path(__file__).resolve().parents[2]
EXPECTED_GROUPS = {
    "analytics",
    "check_jsonschema",
    "checkov",
    "drift",
    "dvc",
    "feature_store",
    "host",
    "import_linter",
    "mlflow",
    "model_api",
    "orchestration",
    "quality",
    "review",
    "spark",
    "sqlfluff",
    "streamlit",
    "training",
}
PIP_DEADLINE = 900
WRONG_HASH_DIAGNOSTIC = (
    "THESE PACKAGES DO NOT MATCH THE HASHES FROM THE REQUIREMENTS FILE"  # What pip prints when a downloaded file matches none of the listed hashes.
)
MISSING_HASH_DIAGNOSTIC = (
    "Hashes are required in --require-hashes mode, but they are missing from some requirements"  # What pip prints for a pin that lists no hash.
)
Problems = list[str]


def report_case(name: str, check: Callable[[], Problems]) -> dict[str, Any]:
    """Run one case; any exception is a failed case with its text, never a crash of the runner."""
    try:
        problems = check()
    except (SubprocessError, OSError, ValueError, SystemExit, TimeoutExpired) as error:
        problems = [f"{type(error).__name__}: {error}"]
    return {"case": name, "passed": not problems, "problems": problems}


def declared_groups() -> Problems:
    """pyproject.toml declares exactly the seventeen image and tool groups."""
    found = set(lock_env.groups())
    return [] if found == EXPECTED_GROUPS else [f"groups differ: missing {sorted(EXPECTED_GROUPS - found)}, unexpected {sorted(found - EXPECTED_GROUPS)}"]


def exports_are_pinned() -> Problems:
    """Every requirement of every group is an exact pin with at least one hash, in the shape pip --require-hashes reads."""
    problems: Problems = []
    for group in lock_env.groups():
        text = lock_env.export(group)
        entries = lock_env.blocks(text)
        if not entries:
            problems.append(f"{group}: the export is empty")
        for name, block in entries:
            if not re.search(r"^\s+--hash=sha256:[0-9a-f]{64}", block, re.MULTILINE):
                problems.append(f"{group}: {name} has no hash")
        if any(line.startswith("-e ") or " @ " in line for line in text.splitlines()):
            problems.append(f"{group}: the export holds a URL or editable requirement")
    return problems


def exports_repeat() -> Problems:
    """An export gives the same bytes twice and a rewrite leaves an unchanged file untouched (the dvc group also splits its build tools)."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        for group in ("import_linter", "dvc"):
            first = {path.name: path.read_bytes() for path in lock_env.write_files(group, Path(folder) / group)}
            stamps = {path.name: path.stat().st_mtime_ns for path in (Path(folder) / group).iterdir()}
            second = {path.name: path.read_bytes() for path in lock_env.write_files(group, Path(folder) / group)}
            if first != second:
                problems.append(f"{group}: two exports differ")
            if stamps != {path.name: path.stat().st_mtime_ns for path in (Path(folder) / group).iterdir()}:
                problems.append(f"{group}: an unchanged export was rewritten")
        dvc = Path(folder) / "dvc"
        if sorted(path.name for path in dvc.iterdir()) != ["build_requirements.txt", "requirements.txt"]:
            problems.append("dvc: expected a build requirements file and a requirements file")
        elif [name for name, _ in lock_env.blocks((dvc / "build_requirements.txt").read_text())] != ["setuptools"]:
            problems.append("dvc: the build requirements file must hold setuptools only")
        elif "setuptools" in {name for name, _ in lock_env.blocks((dvc / "requirements.txt").read_text())}:
            problems.append("dvc: setuptools must not repeat in the requirements file")
    return problems


def feast_is_upgraded() -> Problems:
    """Feast 0.67.0 or later (GHSA-gg2p-37pv-v7fq) in every group that pins it, and no 0.66.0 anywhere in the lock."""
    problems: Problems = []
    for group in ("feature_store", "model_api"):
        found = lock_env.versions(lock_env.export(group)).get("feast", set())
        if not found or any(tuple(int(part) for part in version.split(".")) < (0, 67, 0) for version in found):
            problems.append(f"{group}: feast is {sorted(found)}; 0.67.0 or later is required")
    if re.search(r'name = "feast"\nversion = "0\.66\.0"', (ROOT / "uv.lock").read_text(encoding="utf-8")):
        problems.append("uv.lock still holds feast 0.66.0")
    return problems


def soupsieve_problems(exports: dict[str, str]) -> Problems:
    """Soupsieve 4.0 (GHSA-4j63-6c4x-wfg4, GHSA-mmhr-3c5m-f64f) in the training image group."""
    problems: Problems = []
    found = lock_env.versions(exports["training"]).get("soupsieve", set())
    if found != {"4.0"}:
        problems.append(f"training: soupsieve is {sorted(found)}; 4.0 is required")
    return problems


def training_soupsieve_is_fixed() -> Problems:
    """The real exports of every group satisfy ``soupsieve_problems``."""
    return soupsieve_problems({group: lock_env.export(group) for group in lock_env.groups()})


def orchestration_pins_airflow() -> Problems:
    """The orchestration group pins the Airflow release and its two release packages exactly as config/orchestration/platform.json records them."""
    platform = json.loads((ROOT / "config/orchestration/platform.json").read_text(encoding="utf-8"))["airflow"]
    found = lock_env.versions(lock_env.export("orchestration"))
    wanted = {"apache-airflow": platform["version"], **{lock_env.normalize(name): version for name, version in platform["release_packages"].items()}}
    return [
        f"orchestration: {name} is {sorted(found.get(name, set()))}, expected {version}" for name, version in wanted.items() if found.get(name) != {version}
    ]


def real_lock_passes() -> Problems:
    """The lock checks pass on the committed lock (current, wheels only apart from one package, equal model libraries)."""
    return lock_env.check()


def scratch_copy(top: Path) -> Path:
    """A scratch repository root with the lock files, the tool pins and a link to the real pinned uv."""
    root = top / "scratch"
    (root / "config/orchestration").mkdir(parents=True)
    for name in ("pyproject.toml", "uv.lock", "config/quality_tools.json", "config/orchestration/platform.json"):
        shutil.copyfile(ROOT / name, root / name)
    (root / ".tools").symlink_to(ROOT / ".tools")
    return root


def planted_defects() -> Problems:
    """A stale lock, an image group with a source-only package, a model library mismatch and soupsieve 3.0.4 in the training group are each reported by name."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        root = scratch_copy(Path(folder))
        text = (root / "pyproject.toml").read_text(encoding="utf-8")
        (root / "pyproject.toml").write_text(text.replace("import_linter = [\n", 'import_linter = [\n  "idna==3.20",\n', 1), encoding="utf-8")
        stale = lock_env.check(root)
        if not stale or "does not match pyproject.toml" not in stale[0]:
            problems.append(f"a dependency missing from the lock was not reported: {stale}")
        (root / "pyproject.toml").write_text(text, encoding="utf-8")
        lock = (root / "uv.lock").read_text(encoding="utf-8")
        planted, count = re.subn(
            r'(name = "click"\nversion = "[^"]+"\n(?:(?!\[\[package\]\]).)*?)wheels = \[\n.*?\n\]\n', r"\1", lock, count=1, flags=re.DOTALL
        )
        (root / "uv.lock").write_text(planted, encoding="utf-8")
        reported = lock_env.source_build_problems(root)
        if count != 1 or not any("group import_linter pins click" in line for line in reported):
            problems.append(f"a package with no wheel in an image group was not reported ({count} edits): {reported[:2]}")
        training = lock_env.export("training")
        serving = lock_env.export("model_api")
        changed = re.sub(r"^scikit-learn==[^ ]+", "scikit-learn==0.0.1", serving, count=1, flags=re.MULTILINE)
        mismatch = lock_env.model_library_problems(training, changed)
        if len(mismatch) != 1 or "scikit-learn" not in mismatch[0]:
            problems.append(f"a model library mismatch was not reported once: {mismatch}")
        if lock_env.model_library_problems(training, serving):
            problems.append("the real training and model API exports were reported as different")
        exports = {group: lock_env.export(group) for group in lock_env.groups()}
        if soupsieve_problems(exports):
            problems.append(f"the real exports were reported for soupsieve: {soupsieve_problems(exports)}")
        unfixed_training = soupsieve_problems({**exports, "training": "soupsieve==3.0.4\n"})
        if len(unfixed_training) != 1 or "training: soupsieve" not in unfixed_training[0]:
            problems.append(f"soupsieve 3.0.4 in the training group was not reported once: {unfixed_training}")
        pins = json.loads((root / "config/quality_tools.json").read_text(encoding="utf-8"))
        pins["tools"]["uv"]["version"] = "0.0.1"
        (root / "config/quality_tools.json").write_text(json.dumps(pins), encoding="utf-8")
        try:
            lock_env.export("import_linter", root)
            problems.append("a uv of another version than the pin was accepted")
        except lock_env.LockError as error:
            if "must be version 0.0.1" not in str(error):
                problems.append(f"the wrong-version message does not name the pin: {error}")
    return problems


def platform_limit_is_reported() -> Problems:
    """A lock that supports three platforms only, as ``[tool.uv] environments`` writes it, is reported for each platform it leaves out and for no other."""
    problems: Problems = []
    pairs = (("darwin", "arm64"), ("linux", "aarch64"), ("linux", "x86_64"))
    limit = ",\n".join(f"    \"platform_machine == '{machine}' and sys_platform == '{system}'\"" for system, machine in pairs)
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        root = scratch_copy(Path(folder))
        if lock_env.platform_problems(root):
            problems.append(f"the real lock was reported for a platform: {lock_env.platform_problems(root)}")
        lock = (root / "uv.lock").read_text(encoding="utf-8")
        header = f'requires-python = "=={python_version.version()}.*"\n'
        (root / "uv.lock").write_text(lock.replace(header, f"{header}supported-markers = [\n{limit},\n]\n", 1), encoding="utf-8")
        reported = lock_env.platform_problems(root)
        named = [platform for platform in lock_env.PLATFORMS if any(line.startswith(f"uv.lock:1: {platform} cannot install") for line in reported)]
        if named != ["macOS x86_64", "Windows x86_64"] or not all("not compatible with the lockfile's supported environments" in line for line in reported):
            problems.append(f"a lock limited to three platforms was not reported for the two it leaves out: {reported}")
        if (root / ".venv_dry_run").exists():
            problems.append("the platform check created an environment")
    return problems


def platform_wheel_gap_is_reported() -> Problems:
    """A package that keeps its source archive and the wheels of other platforms but loses its wheel for one platform is reported for that platform only.

    The tool installs take wheels only, so a source archive must not count as installable (cryptography 49.0.0 and later have no macOS x86_64 wheel)."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        root = scratch_copy(Path(folder))
        lock = (root / "uv.lock").read_text(encoding="utf-8")
        planted, count = re.subn(r"    \{ url = \"[^\"]*/cryptography-48\.0\.1-[^\"]*-macosx_[^\"]*\.whl\"[^\n]*\n", "", lock)
        (root / "uv.lock").write_text(planted, encoding="utf-8")
        reported = lock_env.platform_problems(root)
        named = [platform for platform in lock_env.PLATFORMS if any(line.startswith(f"uv.lock:1: {platform} cannot install") for line in reported)]
        if count != 2 or named != ["macOS x86_64"] or not all("cryptography" in line for line in reported):
            problems.append(f"a package without a macOS x86_64 wheel was not reported for that platform only ({count} edits): {reported}")
    return problems


def image_files_written() -> Problems:
    """``images`` writes each image's requirement files from its group, a second run writes nothing, and a stale or missing file is reported."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        root = scratch_copy(Path(folder))
        before = lock_env.image_problems(root)
        if len(before) != sum(len(files) for files in lock_env.IMAGE_FILES.values()) + len(lock_env.PIN_FILES) + len(lock_env.UPGRADE_FILES):
            problems.append(f"an empty tree must report every image file as missing: {len(before)} problems")
        written = lock_env.write_images(root)
        if len(written) != len(before) or lock_env.image_problems(root) or lock_env.write_images(root):
            problems.append("the first run must write every file, and a second run none")
        for group, files in lock_env.IMAGE_FILES.items():
            for name, path in files.items():
                if (root / path).read_text(encoding="utf-8") != lock_env.export_files(group)[name]:
                    problems.append(f"{path} does not equal the {group} export")
        pins = (root / lock_env.PIN_FILES["orchestration"]).read_text(encoding="utf-8").splitlines()
        if not pins or any(not re.fullmatch(r"[a-z0-9][a-z0-9-]*==\S+", line) for line in pins) or any(name.startswith("apache-airflow==") for name in pins):
            problems.append("the Airflow pin list must hold canonical name==version lines and no release package")
        upgrades = (root / lock_env.UPGRADE_FILES["orchestration"]).read_text(encoding="utf-8")
        recorded = json.loads((root / lock_env.PLATFORM_FILE).read_text(encoding="utf-8"))["airflow"]["upgrades"]
        exported = dict(lock_env.blocks(lock_env.export("orchestration")))
        if not recorded or upgrades != "".join(exported[name] for name in sorted(recorded)) or upgrades.count("--hash=sha256:") < len(recorded):
            problems.append("the Airflow upgrade file must hold exactly the recorded packages, as the orchestration group pins them with hashes")
        stale = root / "services/mlflow/requirements.txt"
        stale.write_text(stale.read_text(encoding="utf-8").replace("--hash=sha256:", "--hash=sha256:0", 1), encoding="utf-8")
        found = lock_env.image_problems(root)
        if len(found) != 1 or "services/mlflow/requirements.txt:1: differs from the lock" not in found[0]:
            problems.append(f"a stale image file was not reported once: {found}")
    return problems


def upgrade_records_checked() -> Problems:
    """A recorded Airflow upgrade that the orchestration group does not pin, or pins at another version, writes no file and names the package."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        root = scratch_copy(Path(folder))
        record = root / lock_env.PLATFORM_FILE
        platform = json.loads(record.read_text(encoding="utf-8"))
        for label, package, version in (("another version", "pyarrow", "1.0.0"), ("a package outside the group", "not-in-the-group", "1.0.0")):
            record.write_text(json.dumps({**platform, "airflow": {**platform["airflow"], "upgrades": {package: version}}}), encoding="utf-8")
            try:
                lock_env.write_pins(root)
                problems.append(f"{label}: the upgrade file was written")
            except lock_env.LockError as error:
                if f"{package} {version}" not in str(error) or not str(error).startswith(f"{lock_env.PLATFORM_FILE}:1: "):
                    problems.append(f"{label}: refused with another message: {error}")
            if (root / lock_env.UPGRADE_FILES["orchestration"]).exists():
                problems.append(f"{label}: a refused record left an upgrade file")
    return problems


def pip_install(environment: Path, requirements: Path) -> tuple[int, str]:
    """Install a requirements file into a virtual environment with the running interpreter's pip, which checks every hash."""
    arguments = [
        "-m",
        "pip",
        "--python",
        str(environment / "bin/python"),
        "install",
        "--quiet",
        "--require-hashes",
        "--only-binary=:all:",
        "-r",
        str(requirements),
    ]
    result = run_command(sys.executable, arguments, timeout=PIP_DEADLINE)
    return result.returncode, result.stderr


def hashed_install() -> Problems:
    """The import-linter group installs under --require-hashes and runs; one wrong hash and no hash each fail the install with pip's own hash diagnostic."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        top = Path(folder)
        text = lock_env.export_files("import_linter")["requirements.txt"]
        lines = text.splitlines()
        wrong_lines = [line.replace("--hash=sha256:", "--hash=sha256:0") if index < 3 else line for index, line in enumerate(lines)]
        wrong = "\n".join(wrong_lines) + "\n"
        bare = "".join(line.rstrip(" \\") + "\n" for line in text.splitlines() if not line.startswith("    --hash="))
        target = re.match(r"[A-Za-z0-9._-]+==[^\s;]+", lines[0])
        if not target:
            return [f"the first line of the import_linter export is not a pinned requirement: {lines[0][:80]!r}"]
        for label, content, diagnostic in (("wrong_hash", wrong, WRONG_HASH_DIAGNOSTIC), ("no_hash", bare, MISSING_HASH_DIAGNOSTIC)):
            python_version.create_environment(top / label, 300)
            (top / f"{label}.txt").write_text(content, encoding="utf-8")
            code, error = pip_install(top / label, top / f"{label}.txt")
            if code == 0:
                problems.append(f"{label}: the install did not fail")
            elif diagnostic not in error or target.group(0) not in error:
                problems.append(f"{label}: pip failed, but not with its hash diagnostic {diagnostic!r} for {target.group(0)}: {error.strip()[-300:]}")
        python_version.create_environment(top / "good", 300)
        (top / "good.txt").write_text(text, encoding="utf-8")
        code, error = pip_install(top / "good", top / "good.txt")
        if code:
            return [*problems, f"good export did not install: {error[-300:]}"]
        shown = run_command(sys.executable, ["-m", "pip", "--python", str(top / "good/bin/python"), "show", "import-linter"], timeout=60)
        pinned = json.loads((ROOT / "config/quality_tools.json").read_text(encoding="utf-8"))["tools"]["import-linter"]["version"]
        if shown.returncode or f"Version: {pinned}" not in shown.stdout:
            problems.append(f"the installed import-linter is not {pinned}: {shown.stdout.strip()[:100]}")
    return problems


FORMAT_PROBE = (
    "import json, sys\n"
    "sys.path[:0] = [sys.argv[1], sys.argv[2]]\n"
    "from scripts.acquisition import capture\n"
    "checker = capture.receipt_validator().format_checker\n"
    "cases = [['not-a-date', 'date'], ['not-a-date', 'date-time'], ['not a URI', 'uri']]\n"
    "cases += [['2026-11-03', 'date'], ['2026-11-03T10:00:00Z', 'date-time'], ['https://example.org/a', 'uri']]\n"
    "print(json.dumps([checker.conforms(value, name) for value, name in cases]))\n"
)


def acquisition_formats_enforced() -> Problems:
    """The locked host environment rejects a bad date, date-time and URI in a receipt and accepts good ones (the jsonschema format extra is locked)."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_e2e_") as folder:
        top = Path(folder)
        requirements = lock_env.write_files("host", top / "export")[0]
        arguments = [
            "-m",
            "pip",
            "install",
            "--quiet",
            "--require-hashes",
            "--only-binary=:all:",
            "--no-deps",
            "--target",
            str(top / "site"),
            "-r",
            str(requirements),
        ]
        installed = run_command(sys.executable, arguments, timeout=PIP_DEADLINE)
        if installed.returncode:
            return [f"the host group did not install with its hashes: {installed.stderr[-300:]}"]
        probe = run_command(sys.executable, ["-S", "-c", FORMAT_PROBE, str(top / "site"), str(ROOT)], cwd=ROOT, timeout=120)
        if probe.returncode:
            return [f"the format probe failed: {probe.stderr[-300:]}"]
        found = json.loads(probe.stdout)
        if found != [False, False, False, True, True, True]:
            problems.append(f"expected bad date, date-time and URI rejected and good ones accepted, got {found}")
    return problems


HOSTED_ENV_SCRIPT = "scripts/quality/hosted_python_env.sh"
# A stand-in for python: it logs its arguments, makes a folder for ``-m venv <folder>``, reports SHIM_VERSION for ``--version``, runs the real version
# check with the real interpreter and can fail the first offline install (SHIM_FAIL_OFFLINE).
SHIM = """#!/bin/bash
echo "$(basename "$0")|$*" >> "$SHIM_LOG"
if [[ "$1" == "--version" ]]; then echo "$SHIM_VERSION"; exit 0; fi
if [[ "$1 $2 $3" == "-m scripts.quality.python_version --environment" ]]; then
  target="$(cd "$4" && pwd)"
  cd "$SHIM_ROOT" && exec "$SHIM_REAL" -m scripts.quality.python_version --environment "$target"
fi
if [[ "$1 $2" == "-m venv" ]]; then
  mkdir -p "$3/bin"
  cp "$0" "$3/bin/python"
fi
if [[ "$*" == *"--no-index"* && "${SHIM_FAIL_OFFLINE:-0}" == 1 && ! -f "$SHIM_LOG.failed" ]]; then
  touch "$SHIM_LOG.failed"
  exit 1
fi
exit 0
"""


def hosted_env_run(
    top: Path, name: str, hit: str, wheels: bool, planted_venv: bool = False, fail_offline: bool = False, reports: str = ""
) -> tuple[list[str], Path]:
    """Run the hosted environment script against stand-ins for python; return the commands it started and the work folder."""
    work = top / name
    (work / "bin").mkdir(parents=True)
    shim = work / "bin/python"
    shim.write_text(SHIM, encoding="utf-8")
    shim.chmod(0o755)
    wheelhouse = work / "wheelhouse"
    if wheels:
        wheelhouse.mkdir()
        (wheelhouse / "pkg-1.0-py3-none-any.whl").write_text("wheel", encoding="utf-8")
    if planted_venv:
        (work / ".venv/lib").mkdir(parents=True)
        (work / ".venv/lib/planted.pth").write_text("import os\n", encoding="utf-8")
    log = work / "calls.log"
    environment = {
        "PATH": f"{work / 'bin'}:/usr/bin:/bin",
        "SHIM_LOG": str(log),
        "SHIM_FAIL_OFFLINE": str(int(fail_offline)),
        "SHIM_VERSION": reports or f"Python {python_version.version()}.1",
        "SHIM_ROOT": str(ROOT),
        "SHIM_REAL": sys.executable,
        "RUNNER_TEMP": str(work / "temp"),
        "HOSTED_ENV_WHEELS": str(wheelhouse),
    }
    result = run_command("/bin/bash", [str(ROOT / HOSTED_ENV_SCRIPT), hit], cwd=work, env=environment, timeout=60)
    calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    return [f"exit {result.returncode}", *calls], work


def pip_downloads(calls: list[str]) -> list[str]:
    return [call for call in calls if "-m pip download" in call]


def pip_offline_installs(calls: list[str]) -> list[str]:
    return [call for call in calls if "-m pip" in call and " install " in call and "--no-index" in call and "--find-links" in call]


def hosted_environment_script() -> Problems:
    """The script builds a fresh environment with the job's interpreter and installs with pip's own hash check: offline from the cached wheels on a hit, after
    a hash-checked download on a miss. It keeps nothing of a restored or earlier environment."""
    problems: Problems = []
    with tempfile.TemporaryDirectory(prefix="lock_hosted_env_") as folder:
        top = Path(folder)
        miss, _ = hosted_env_run(top, "miss", "false", wheels=False)
        hit, _ = hosted_env_run(top, "hit", "true", wheels=True)
        planted, work = hosted_env_run(top, "planted", "true", wheels=True, planted_venv=True)
        tampered, _ = hosted_env_run(top, "tampered", "true", wheels=True, fail_offline=True)
        folderless, _ = hosted_env_run(top, "folderless", "true", wheels=False)
        older = f"Python 3.{int(python_version.version().split('.')[1]) - 1}.9"
        for label, reports in (("older", older), ("silent", "not a version")):
            calls, _ = hosted_env_run(top, label, "true", wheels=True, reports=reports)
            if calls[0] == "exit 0" or any("-m pip" in call for call in calls):
                problems.append(f"{label}: an environment whose python reports {reports!r} must stop the script before any install: {calls}")
        for label, calls in (("miss", miss), ("hit", hit), ("planted", planted), ("tampered", tampered), ("folderless", folderless)):
            if calls[0] != "exit 0":
                problems.append(f"{label}: the script failed: {calls}")
            if not any("-m venv" in call for call in calls):
                problems.append(f"{label}: the environment was not built fresh with python -m venv: {calls}")
            if any("lock_env verify" in call for call in calls):
                problems.append(f"{label}: nothing is verified in place of pip's own hash check: {calls}")
        every_check = ("--require-hashes", "--only-binary=:all:")
        if len(pip_downloads(miss)) != 1 or not all(flag in pip_downloads(miss)[0] for flag in every_check) or len(pip_offline_installs(miss)) != 1:
            problems.append(f"a miss downloads once with hash checking and then installs from the downloaded wheels: {miss}")
        if pip_downloads(hit) or len(pip_offline_installs(hit)) != 1 or not all(flag in pip_offline_installs(hit)[0] for flag in every_check):
            problems.append(f"a hit installs offline from the cached wheels with hash checking and downloads nothing: {hit}")
        if (work / ".venv/lib/planted.pth").exists():
            problems.append("a planted .pth of an earlier .venv survived the build")
        if len(pip_downloads(tampered)) != 1 or len(pip_offline_installs(tampered)) != 2:
            problems.append(f"a cache hit whose offline install fails must download the wheels again and install them offline: {tampered}")
        if len(pip_downloads(folderless)) != 1:
            problems.append(f"a hit with no wheel folder must download: {folderless}")
    return problems


def wheelhouse_script_run(top: Path, name: str, hit: str, wheelhouse: Path, offline_guard: bool) -> tuple[int, str]:
    """Run the real script for the import_linter group in a scratch environment folder; with ``offline_guard`` the package index is unreachable."""
    work = top / name
    (work / "bin").mkdir(parents=True)
    (work / "bin/python").symlink_to(sys.executable)
    environment = {
        "PATH": f"{work / 'bin'}:{ROOT / '.tools/bin'}:/usr/bin:/bin",
        "HOSTED_ENV_GROUP": "import_linter",
        "HOSTED_ENV_VENV": str(work / "venv"),
        "RUNNER_TEMP": str(work / "temp"),
        "HOME": str(work),
        "HOSTED_ENV_WHEELS": str(wheelhouse),
    }
    if offline_guard:
        environment |= {"PIP_INDEX_URL": "http://127.0.0.1:9/simple", "PIP_RETRIES": "0", "PIP_TIMEOUT": "2"}
    result = run_command("/bin/bash", [str(ROOT / HOSTED_ENV_SCRIPT), hit], cwd=ROOT, env=environment, timeout=PIP_DEADLINE)
    return result.returncode, result.stdout + result.stderr


def wheelhouse_install() -> Problems:
    """With real pip: a miss downloads the pinned wheels and installs them, a hit installs offline from them, a tampered cached wheel fails the hash check."""
    problems: Problems = []
    pinned = json.loads((ROOT / "config/quality_tools.json").read_text(encoding="utf-8"))["tools"]["import-linter"]["version"]
    with tempfile.TemporaryDirectory(prefix="lock_wheelhouse_") as folder:
        top = Path(folder)
        wheelhouse = top / "wheelhouse"
        code, text = wheelhouse_script_run(top, "miss", "false", wheelhouse, offline_guard=False)
        wheels = sorted(wheelhouse.glob("*.whl"))
        if code or len(wheels) < 2:
            return [f"the miss did not download and install the wheels (exit {code}, {len(wheels)} wheels): {text[-300:]}"]
        shown = run_command(str(top / "miss/venv/bin/python"), ["-m", "pip", "show", "import-linter"], timeout=60)
        if f"Version: {pinned}" not in shown.stdout:
            problems.append(f"the miss installed the wrong import-linter: {shown.stdout.strip()[:100]}")
        code, text = wheelhouse_script_run(top, "hit", "true", wheelhouse, offline_guard=True)
        shown = run_command(str(top / "hit/venv/bin/python"), ["-m", "pip", "show", "import-linter"], timeout=60)
        if code or f"Version: {pinned}" not in shown.stdout or "Downloading" in text:
            problems.append(f"the hit did not install offline from the cached wheels (exit {code}): {text[-300:]}")
        victim = wheels[0]
        victim.write_bytes(victim.read_bytes() + b"tampered")
        requirements = lock_env.write_files("import_linter", top / "export")[0]
        direct = run_command(
            sys.executable,
            [
                "-m",
                "pip",
                "--python",
                str(top / "hit/venv/bin/python"),
                "install",
                "--no-index",
                "--find-links",
                str(wheelhouse),
                "--require-hashes",
                "--only-binary=:all:",
                "--force-reinstall",
                "-r",
                str(requirements),
            ],
            timeout=PIP_DEADLINE,
        )
        if direct.returncode == 0 or WRONG_HASH_DIAGNOSTIC not in direct.stderr:
            problems.append(f"a tampered cached wheel must fail pip's hash check: exit {direct.returncode}, {direct.stderr.strip()[-200:]}")
        code, text = wheelhouse_script_run(top, "tampered", "true", wheelhouse, offline_guard=False)
        shown = run_command(str(top / "tampered/venv/bin/python"), ["-m", "pip", "show", "import-linter"], timeout=60)
        if code or WRONG_HASH_DIAGNOSTIC not in text or f"Version: {pinned}" not in shown.stdout:
            problems.append(f"the script must report pip's hash failure and then rebuild from fresh downloads (exit {code}): {text[-300:]}")
    return problems


# The one save predicate: a cache miss of the restore step, on a push or on the nightly run on main.
SAVE_CONDITION = "${{ steps.python_env.outputs.cache-hit != 'true' && (github.event_name == 'push' || github.event_name == 'schedule') }}"


def workflow_cache_problems(text: str, least: int = 20) -> Problems:
    """The Python caches of the workflow hold only the wheel folder and are saved only on a push or the nightly run on main; no pull request trigger.

    Trusted means a push by someone who can write to this repository, or the scheduled run on main: a pull request from a fork never runs this workflow,
    and a workflow that ran on pull requests would need a same-repository condition on every save.
    """
    document = load_yaml(text)
    if not isinstance(document, dict):
        return ["the workflow is not a mapping"]
    problems: Problems = []
    triggers = document.get("on", document.get(True)) or {}
    pulls = sorted(str(name) for name in triggers if str(name).startswith("pull"))
    if pulls:
        problems.append(
            f"the workflow runs on {', '.join(pulls)}: a cache save on those events must be limited to pull requests from this repository, and none is"
        )
    steps = [(name, step) for name, job in document["jobs"].items() for step in job.get("steps", []) if str(step.get("uses", "")).startswith("actions/cache")]
    # A wheelhouse cache is found by its id, its key or its path, so renaming the key cannot take a save out of the checks.
    python_steps = [
        (name, step)
        for name, step in steps
        if step.get("id") == "python_env"
        or "python-env" in str(step.get("with", {}).get("key", ""))
        or "hai_wheelhouse" in str(step.get("with", {}).get("path", ""))
    ]
    if len(python_steps) < least:
        problems.append(f"expected a restore and a save step in each of the jobs that install the shared dependencies, found {len(python_steps)}")
    for name, step in python_steps:
        if step["with"].get("path") != "~/hai_wheelhouse":
            problems.append(f"{name}: a Python cache must hold only ~/hai_wheelhouse, not {step['with'].get('path')!r}")
        if str(step["uses"]).startswith("actions/cache/save"):
            condition = str(step.get("if", ""))
            if condition != SAVE_CONDITION:
                problems.append(f"{name}: the save must be limited to a push or the nightly run on main and to a cache miss: {condition!r}")
        elif str(step["uses"]).startswith("actions/cache@"):
            problems.append(f"{name}: a cache that is restored and saved in one step cannot be limited to trusted events")
    return problems


def workflow_caches_only_wheels() -> Problems:
    """The workflow and the image workflow it calls pass the cache checks, and the workflow of the commit before this design (a restored .venv, saved on every
    run) fails them."""
    current = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    problems = workflow_cache_problems(current)
    image = (ROOT / ".github/workflows/image_checks.yml").read_text(encoding="utf-8")
    problems += [f"image_checks.yml: {problem}" for problem in workflow_cache_problems(image, least=2)]
    if not workflow_cache_problems(current.replace("  workflow_dispatch:\n", "  workflow_dispatch:\n  pull_" + "request:\n", 1)):
        problems.append("the checks accept a workflow with a pull request trigger")
    earlier = run_command("git", ["show", "913917f:.github/workflows/ci.yml"], cwd=ROOT, timeout=60)
    if earlier.returncode == 0 and not workflow_cache_problems(earlier.stdout):
        problems.append("the checks accept the earlier workflow that cached .venv")
    return problems


CASES: tuple[tuple[str, Callable[[], Problems]], ...] = (
    ("declared groups", declared_groups),
    ("every export is pinned with hashes", exports_are_pinned),
    ("exports repeat and split the dvc build tools", exports_repeat),
    ("feast is upgraded", feast_is_upgraded),
    ("the training image group pins soupsieve 4.0", training_soupsieve_is_fixed),
    ("orchestration pins the Airflow release", orchestration_pins_airflow),
    ("the real lock passes its checks", real_lock_passes),
    ("planted defects are reported", planted_defects),
    ("a lock limited to some platforms is reported", platform_limit_is_reported),
    ("a package without the wheel of one platform is reported", platform_wheel_gap_is_reported),
    ("image requirement files", image_files_written),
    ("Airflow upgrade records", upgrade_records_checked),
    ("acquisition formats are enforced in the locked host environment", acquisition_formats_enforced),
    ("hash-checked install", hashed_install),
    ("the hosted environment script builds fresh and installs from the cached wheels", hosted_environment_script),
    ("cached wheels: a miss downloads, a hit installs offline, a tampered wheel fails the hash check", wheelhouse_install),
    ("the workflow caches only wheels and saves only on trusted events", workflow_caches_only_wheels),
)


def main() -> int:
    """Run every case, write the report and return 1 when any case failed."""
    results = [report_case(name, check) for name, check in CASES]
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = ROOT / "data/e2e/lock" / stamp
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "report.json").write_text(json.dumps({"cases": results, "uv": lock_env.verify_uv(), "generated": stamp}, indent=2) + "\n", encoding="utf-8")
    for result in results:
        sys.stdout.write(f"{'ok  ' if result['passed'] else 'FAIL'} {result['case']}\n")
        for problem in result["problems"]:
            sys.stdout.write(f"     {problem}\n")
    sys.stdout.write(f"report: {folder / 'report.json'}\n")
    return 0 if all(result["passed"] for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
