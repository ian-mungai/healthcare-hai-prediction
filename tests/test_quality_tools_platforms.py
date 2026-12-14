"""Every pinned native tool has a release for each supported host, and the installer refuses a wrong hash for the Intel macOS pin.

The selection cases patch ``platform`` to an Intel Mac and run the real installer against the real manifest with an empty archive folder: a missing
release stops at the manifest lookup (``KeyError``), a present one stops at the missing archive file (``FileNotFoundError``). Nothing is downloaded.
"""

from __future__ import annotations

import copy
import io
import json
import platform
import re
import tarfile
from pathlib import Path
from typing import Any

import pytest

from scripts.quality import install_tools
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "config/quality_tools.json"
TOOLS: dict[str, Any] = json.loads(MANIFEST.read_text(encoding="utf-8"))["tools"]
INTEL_ASSETS = {
    "actionlint": "actionlint_{version}_darwin_amd64.tar.gz",
    "duckdb": "duckdb_cli-osx-amd64.zip",
    "gitleaks": "gitleaks_{version}_darwin_x64.tar.gz",
    "hadolint": "hadolint-macos-x86_64",
    "osv-scanner": "osv-scanner_darwin_amd64",
    "shellcheck": "shellcheck-v{version}.darwin.x86_64.tar.gz",
    "tflint": "tflint_darwin_amd64.zip",
    "trivy": "trivy_{version}_macOS-64bit.tar.gz",
    "typos": "typos-v{version}-x86_64-apple-darwin.tar.gz",
    "uv": "uv-x86_64-apple-darwin.tar.gz",
    "zizmor": "zizmor-x86_64-apple-darwin.tar.gz",
}
NATIVE = sorted(INTEL_ASSETS)
RELEASED = [*NATIVE, "yamllint"]
SUPPORTED = ("darwin_arm64", "darwin_amd64", "linux_amd64")


def as_intel_mac(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    monkeypatch.setattr(platform, "machine", lambda: "x86_64")


@pytest.mark.parametrize("name", NATIVE)
def test_intel_mac_finds_a_release_for_each_native_tool(name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    as_intel_mac(monkeypatch)
    archives = tmp_path / "archives"
    archives.mkdir()
    with pytest.raises(FileNotFoundError) as missing:
        install_tools.install(MANIFEST, tmp_path / "installed", archives, [name])
    expected = INTEL_ASSETS[name].format(version=TOOLS[name]["version"])
    check(missing.value.filename == str(archives / expected), f"{name} did not select the Intel archive {expected}")


@pytest.mark.parametrize("name", RELEASED)
def test_every_released_tool_names_each_supported_platform(name: str) -> None:
    releases = TOOLS[name]["releases"]
    check(set(SUPPORTED) <= set(releases), f"{name} lacks {sorted(set(SUPPORTED) - set(releases))}")
    for key in releases:
        check(set(releases[key]) >= {"url", "sha256", "format"}, f"{name} {key} entry has no url, sha256 and format")
        check(re.fullmatch(r"[0-9a-f]{64}", releases[key]["sha256"]) is not None, f"{name} {key} hash is not 64 hex digits")
    check(
        releases["darwin_amd64"]["url"] != releases["darwin_arm64"]["url"] or name == "yamllint",
        f"{name} Intel URL equals the Apple URL",
    )


def test_intel_mac_pin_with_a_wrong_hash_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    as_intel_mac(monkeypatch)
    manifest = copy.deepcopy(json.loads(MANIFEST.read_text(encoding="utf-8")))
    release = manifest["tools"]["gitleaks"]["releases"]["darwin_amd64"]
    archives = tmp_path / "archives"
    archives.mkdir()
    content = b"synthetic executable fixture; never executed\n"
    with tarfile.open(archives / Path(release["url"]).name, "w:gz") as archive:
        member = tarfile.TarInfo("gitleaks")
        member.size = len(content)
        archive.addfile(member, io.BytesIO(content))
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="Archive size or SHA-256 mismatch"):
        install_tools.install(path, tmp_path / "refused", archives, ["gitleaks"])
    check(not (tmp_path / "refused/bin/gitleaks").exists(), "a refused archive left an executable")
    release["sha256"] = install_tools.sha256((archives / Path(release["url"]).name).read_bytes())
    path.write_text(json.dumps(manifest), encoding="utf-8")
    install_tools.install(path, tmp_path / "accepted", archives, ["gitleaks"])
    check((tmp_path / "accepted/bin/gitleaks").read_bytes() == content, "the matching archive was not installed")
    receipt = json.loads((tmp_path / "accepted/receipts/gitleaks.json").read_text(encoding="utf-8"))
    check(receipt["platform"] == "darwin_amd64", "the receipt names another platform")
