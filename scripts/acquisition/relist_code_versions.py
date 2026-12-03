"""Append one reviewed version to each committed collector code-version list that does not hold the closure of its entry module on disk.

    .venv/bin/python -m scripts.acquisition.relist_code_versions            # rewrite the stale lists under config/acquisition
    .venv/bin/python -m scripts.acquisition.relist_code_versions --check    # write nothing; exit 1 when a list is stale

Run it after a change to a collector closure file, then review the new versions in the diff. A list that already holds its closure stays byte for byte, so
a rerun changes nothing. Each new version takes the next number and holds the closure as ``closure_hashes`` computes it, as typed records sorted by path.
``--code-root`` reads the closures from another tree and ``--lists-root`` rewrites the lists of another tree, such as a staging copy.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from scripts.acquisition.code_closure import closure_hashes
from scripts.acquisition.code_versions import read_code_versions
from scripts.acquisition.source_registry import REPO_ROOT

LISTS = "config/acquisition"
# Each committed list and the entry modules whose closures it holds, in the order their versions are appended.
ENTRIES: tuple[tuple[str, str], ...] = (
    ("bls_api", "scripts.acquisition.collect_bls_api"),
    ("census_acs_api", "scripts.acquisition.collect_census_acs_api"),
    ("census_acs_detailed", "scripts.acquisition.collect_census_acs_detailed"),
    ("census_acs_tables", "scripts.acquisition.collect_census_acs_tables"),
    ("cms_owners", "scripts.acquisition.store_cms_owners"),
    ("hcai_util", "scripts.acquisition.store_hcai_util"),
    ("hud_api", "scripts.acquisition.collect_hud_api"),
    ("hud_api", "scripts.acquisition.store_hud_xlsx"),
    ("mmd_api", "scripts.acquisition.collect_mmd_api"),
    ("nber_hc", "scripts.acquisition.store_nber_hc"),
    ("onc_mu", "scripts.acquisition.store_onc_mu"),
    ("reference_download", "scripts.acquisition.store_reference_download"),
    ("wonder_export", "scripts.acquisition.store_wonder_export"),
)


def relist(code_root: Path, lists_root: Path, write: bool) -> list[str]:
    """Append the missing closures to the lists under LISTS_ROOT (only when WRITE) and return one line per version that was or would be added."""
    added: list[str] = []
    pending: dict[str, dict] = {}
    for stem, entry in ENTRIES:
        path = lists_root / LISTS / f"{stem}_code_versions.json"
        document = pending.get(stem) or json.loads(path.read_text(encoding="utf-8"))
        listed = [version["code_sha256"] for version in read_code_versions(path)["versions"]]
        listed += [{row["file"]: row["sha256"] for row in version["code_sha256"]} for version in document["versions"][len(listed) :]]
        hashes = closure_hashes(entry, code_root)
        if hashes in listed:
            continue
        number = max(version["version"] for version in document["versions"]) + 1
        document["versions"].append({"version": number, "code_sha256": [{"file": name, "sha256": hashes[name]} for name in sorted(hashes)]})
        pending[stem] = document
        added.append(f"{stem} {entry}: version {number}, {len(hashes)} files")
        if write:
            path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return added


def main() -> None:
    """Relist the stale lists, or with --check only report them."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--code-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--lists-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--check", action="store_true", help="write nothing; exit 1 when a list is stale")
    args = parser.parse_args()
    added = relist(args.code_root.resolve(), args.lists_root.resolve(), not args.check)
    for line in added or ["every list holds its closures"]:
        sys.stdout.write(line + "\n")
    if args.check and added:
        sys.exit(1)


if __name__ == "__main__":
    main()
