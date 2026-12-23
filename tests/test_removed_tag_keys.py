"""Only this guard may name retired AWS tag keys in tracked text."""

from pathlib import Path

from scripts.process import run_command
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
GUARD = Path(__file__).resolve().relative_to(ROOT).as_posix()
# Stand-ins for the two tags that the applied configuration set and the current one does not. A test that starts from that configuration takes them from here.
RETIRED_TAGS = {"OldProviderTag": "one", "OldResourceTag": "two"}
PATTERN = "(^|[^A-Za-z0-9])(managed[_-]?by|data[_-]?classification)([^A-Za-z0-9]|$)"


def matches(root: Path) -> list[str]:
    result = run_command("git", ["grep", "-I", "-i", "-n", "-E", PATTERN, "--", ".", f":(exclude){GUARD}"], cwd=root, timeout=60)
    check(result.returncode in (0, 1), result.stderr)
    return sorted({":".join(line.split(":", 2)[:2]) for line in result.stdout.splitlines()})


def test_tracked_text_omits_retired_keys() -> None:
    hits = matches(ROOT)
    check(not hits, "\n".join(hits))


def test_only_the_guard_is_exempt(tmp_path: Path) -> None:
    run_command("git", ["init", "-q"], cwd=tmp_path, timeout=60, check=True)
    (tmp_path / "tests").mkdir()
    (tmp_path / GUARD).write_text("managed-by")
    (tmp_path / "tests/example.txt").write_text("DataClassification\nmanaged_by\nDATA-CLASSIFICATION\nMANAGEDBY: Terraform\nfoo:DataClassification")
    run_command("git", ["add", "--", GUARD, "tests/example.txt"], cwd=tmp_path, timeout=60, check=True)
    check(matches(tmp_path) == [f"tests/example.txt:{line}" for line in range(1, 6)], "Only the guard file may be exempt.")


def test_provider_default_tags() -> None:
    """Mock plans omit provider defaults. Check the provider declarations and their local map references."""
    for stack in ("", "iam", "secrets", "platform", "jobs", "services", "alerts"):
        source = ROOT / "infra" / stack / "main.tf"
        compact = "".join(source.read_text().split())
        expected = "{Project=var.project_nameEnvironment=var.environment}" if stack in ("", "iam", "secrets") else "local.tags"
        check("default_tags{tags=" + expected + "}" in compact, f"Unexpected provider defaults in {source}")
