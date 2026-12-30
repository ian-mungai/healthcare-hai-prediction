"""Exercise registry version selection and rejection using disposable real configuration copies."""

import argparse
import copy
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

from scripts.acquisition import source_registry as registry
from scripts.acquisition.s3_store import encoded_json, fingerprint, write_once

# Revision 3 of the registry, replaced by revision 4 on Nov 17 2026: receipts that recorded it must keep verifying through the catalog.
REVISION_3 = "60b89b7ac6d1913e8f8ba0d305d02ba7ab023d0165ef78927631cb3c10303a25"
# The tracked copy of the legacy registry that the current plans name. A publisher run installs it into the data folder of its code root.
SHIPPED = registry.REPO_ROOT / "config/acquisition/baseline_run/plan_inputs"


def refused(message: str, selected: Path, selected_lock: Path, expected: str) -> bool:
    """True when the version is refused for the named reason."""
    try:
        registry.load_registry(selected, selected_lock, expected_sha256=expected)
    except registry.RegistryError as error:
        return message in str(error)
    return False


def exercise() -> list[dict]:
    """Read exact current and legacy versions, rejecting unknown hashes and modified legacy bytes."""
    results = []
    with tempfile.TemporaryDirectory(prefix="registry_replay_") as directory:
        root = Path(directory)
        current = registry.read_json(registry.REGISTRY_PATH)
        lock = registry.read_json(registry.LOCK_PATH)
        catalog = registry.read_json(registry.VERSION_CATALOG_PATH)
        legacy = catalog["legacy_versions"][0]
        revision_3 = next(item for item in catalog["legacy_versions"] if item["registry_sha256"] == REVISION_3)
        paths = [registry.REGISTRY_PATH, registry.LOCK_PATH, registry.VERSION_CATALOG_PATH, registry.VERSION_CATALOG_LOCK_PATH]
        sources = {path.relative_to(registry.REPO_ROOT).as_posix(): path for path in paths}
        sources |= {item["path"]: SHIPPED / item["path"] for item in legacy["files"].values()}
        # Revision 3 lies only in the private archive, so a clean checkout has none of its files.
        archived = {item["path"]: registry.REPO_ROOT / item["path"] for item in revision_3["files"].values()}
        sources |= {name: path for name, path in archived.items() if path.is_file()}
        outside = [name for name in sources if not (root / name).resolve().is_relative_to(root.resolve())]
        if outside:
            raise ValueError(f"The catalog names a file outside the repository: {outside[0]}")
        for name, path in sources.items():
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(path.read_bytes())
        selected = root / registry.REGISTRY_PATH.relative_to(registry.REPO_ROOT)
        selected_lock = root / registry.LOCK_PATH.relative_to(registry.REPO_ROOT)
        catalog_path = root / registry.VERSION_CATALOG_PATH.relative_to(registry.REPO_ROOT)
        catalog_lock_path = root / registry.VERSION_CATALOG_LOCK_PATH.relative_to(registry.REPO_ROOT)
        with (
            patch.object(registry, "REPO_ROOT", root),
            patch.object(registry, "VERSION_CATALOG_PATH", catalog_path),
            patch.object(registry, "VERSION_CATALOG_LOCK_PATH", catalog_lock_path),
        ):
            loaded = registry.load_registry(selected, selected_lock)
            results.append({"name": "current_exact_lock", "passed": loaded == current and registry.canonical_hash(loaded) == lock["registry_sha256"]})
            historic = registry.load_registry(selected, selected_lock, expected_sha256=legacy["registry_sha256"])
            results.append({"name": "legacy_exact_hash", "passed": registry.canonical_hash(historic) == legacy["registry_sha256"]})
            if archived.keys() <= sources.keys():
                earlier = registry.load_registry(selected, selected_lock, expected_sha256=REVISION_3)
                passed = registry.canonical_hash(earlier) == REVISION_3 != registry.canonical_hash(loaded)
                results.append({"name": "revision_3_resolves_through_the_catalog_and_is_not_current", "passed": passed})
            else:
                passed = refused("missing or symlinked", selected, selected_lock, REVISION_3)
                results.append({"name": "revision_3_without_its_private_archive_is_refused", "passed": passed})
            results.append({"name": "unknown_hash", "passed": refused("Unknown or ambiguous", selected, selected_lock, "0" * 64)})
            path = root / legacy["registry_path"]
            changed = copy.deepcopy(historic)
            changed["execution_status"] = "substituted"
            path.write_bytes(encoded_json(changed))
            passed = refused("differs from its catalogued bytes", selected, selected_lock, legacy["registry_sha256"])
            results.append({"name": "modified_legacy", "passed": passed})
            path.unlink()
            results.append({"name": "missing_legacy", "passed": refused("missing or symlinked", selected, selected_lock, legacy["registry_sha256"])})
    return results


def main() -> None:
    """Write repeatable verification evidence; never download, upload or change real inputs."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    cases = exercise()
    report = {"cases": cases, "passed": all(case["passed"] for case in cases), "runner_sha256": fingerprint(Path(__file__))[0], "network": False}
    write_once(args.output, encoded_json(report))
    if not report["passed"]:
        raise ValueError("Registry migration E2E failed")
    json.dump({"passed": len(cases), "artifact": str(args.output)}, __import__("sys").stdout)


if __name__ == "__main__":
    main()
