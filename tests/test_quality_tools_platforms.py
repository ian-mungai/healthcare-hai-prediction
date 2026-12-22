"""Every pinned native tool has a release for each supported host, and the installer refuses a wrong hash for a pin.

The supported hosts are macOS on Apple silicon and on Intel and Linux on x86_64 and on arm64 (Windows runs the Linux ones through WSL 2). The selection
cases patch ``platform`` to each host and run the real installer against the real manifest with an empty archive folder: a missing release stops at the
manifest lookup (``KeyError``), a present one stops at the missing archive file (``FileNotFoundError``). Nothing is downloaded.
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
# What ``platform.system()`` and ``platform.machine()`` report on each supported host, by the release key the installer computes from them.
HOSTS = {
    "darwin_arm64": ("Darwin", "arm64"),
    "darwin_amd64": ("Darwin", "x86_64"),
    "linux_amd64": ("Linux", "x86_64"),
    "linux_aarch64": ("Linux", "aarch64"),
}
# The asset the publisher names for each host, in the order of HOSTS.
ASSETS = {
    "actionlint": tuple(f"actionlint_{{version}}_{host}.tar.gz" for host in ("darwin_arm64", "darwin_amd64", "linux_amd64", "linux_arm64")),
    "duckdb": tuple(f"duckdb_cli-{host}.zip" for host in ("osx-arm64", "osx-amd64", "linux-amd64", "linux-arm64")),
    "gitleaks": tuple(f"gitleaks_{{version}}_{host}.tar.gz" for host in ("darwin_arm64", "darwin_x64", "linux_x64", "linux_arm64")),
    "hadolint": tuple(f"hadolint-{host}" for host in ("macos-arm64", "macos-x86_64", "linux-x86_64", "linux-arm64")),
    "osv-scanner": tuple(f"osv-scanner_{host}" for host in ("darwin_arm64", "darwin_amd64", "linux_amd64", "linux_arm64")),
    "shellcheck": tuple(f"shellcheck-v{{version}}.{host}.tar.gz" for host in ("darwin.aarch64", "darwin.x86_64", "linux.x86_64", "linux.aarch64")),
    "tflint": tuple(f"tflint_{host}.zip" for host in ("darwin_arm64", "darwin_amd64", "linux_amd64", "linux_arm64")),
    "trivy": tuple(f"trivy_{{version}}_{host}.tar.gz" for host in ("macOS-ARM64", "macOS-64bit", "Linux-64bit", "Linux-ARM64")),
    "typos": tuple(
        f"typos-v{{version}}-{host}.tar.gz"
        for host in ("aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl")
    ),
    "uv": tuple(f"uv-{host}.tar.gz" for host in ("aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")),
    "zizmor": tuple(
        f"zizmor-{host}.tar.gz" for host in ("aarch64-apple-darwin", "x86_64-apple-darwin", "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")
    ),
}
NATIVE = sorted(ASSETS)
RELEASED = [*NATIVE, "yamllint"]


def as_host(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    system, machine = HOSTS[host]
    monkeypatch.setattr(platform, "system", lambda: system)
    monkeypatch.setattr(platform, "machine", lambda: machine)


@pytest.mark.parametrize("host", HOSTS)
@pytest.mark.parametrize("name", NATIVE)
def test_each_supported_host_finds_a_release_for_each_native_tool(name: str, host: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    as_host(monkeypatch, host)
    archives = tmp_path / "archives"
    archives.mkdir()
    with pytest.raises(FileNotFoundError) as missing:
        install_tools.install(MANIFEST, tmp_path / "installed", archives, [name])
    expected = ASSETS[name][list(HOSTS).index(host)].format(version=TOOLS[name]["version"])
    check(missing.value.filename == str(archives / expected), f"{name} did not select the {host} archive {expected}: {missing.value.filename}")


def test_the_tools_with_releases_are_the_listed_ones() -> None:
    found = {name for name, tool in TOOLS.items() if "releases" in tool}
    check(found == set(RELEASED), f"a tool with releases is in no case of this file, or a listed one has none: {sorted(found ^ set(RELEASED))}")


@pytest.mark.parametrize("name", RELEASED)
def test_every_released_tool_names_exactly_the_supported_hosts(name: str) -> None:
    releases = TOOLS[name]["releases"]
    check(set(releases) == set(HOSTS), f"{name} lacks {sorted(set(HOSTS) - set(releases))} and has the unknown keys {sorted(set(releases) - set(HOSTS))}")
    for key in releases:
        check(set(releases[key]) >= {"url", "sha256", "format"}, f"{name} {key} entry has no url, sha256 and format")
        check(re.fullmatch(r"[0-9a-f]{64}", releases[key]["sha256"]) is not None, f"{name} {key} hash is not 64 hex digits")
    distinct = 1 if name == "yamllint" else len(HOSTS)  # yamllint is one pure Python wheel for every host
    for field in ("url", "sha256"):
        check(len({release[field] for release in releases.values()}) == distinct, f"{name}: two hosts share one {field}")


@pytest.mark.parametrize("host", HOSTS)
def test_a_pin_with_a_wrong_hash_is_refused(host: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    as_host(monkeypatch, host)
    manifest = copy.deepcopy(json.loads(MANIFEST.read_text(encoding="utf-8")))
    release = manifest["tools"]["gitleaks"]["releases"][host]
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
    check(receipt["platform"] == host, "the receipt names another platform")
