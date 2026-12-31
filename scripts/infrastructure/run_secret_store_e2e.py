"""Run the secret store cases against the loopback stand-in and keep the report under data/e2e/secret_store/.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.run_secret_store_e2e``. No AWS service is contacted and no container starts.
A case that raises is recorded as failed with the type of its exception, and the report is still saved.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime

from scripts import data_key
from scripts.infrastructure import project_secret_names_cases, project_secrets_cases, secret_store_cases
from scripts.infrastructure.secret_store_cases import REPO_ROOT
from scripts.quality import project_secret_commands_cases

CASES = {**secret_store_cases.CASES, **project_secrets_cases.CASES, **project_secret_names_cases.CASES, **project_secret_commands_cases.CASES}
OUTPUT = REPO_ROOT / "data" / "e2e" / "secret_store"


def run_cases() -> dict[str, dict[str, bool]]:
    """The outcome of every case; a case that raises is one failed check named after the type of its exception, never its message. A write names its key, so the
    cases run with the setting for the AWS managed key; the cases of the key set their own. The cases use no profile and no credential file of the caller."""
    for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
        os.environ.pop(name, None)
    os.environ |= {"AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull, "AWS_EC2_METADATA_DISABLED": "true"}
    os.environ[data_key.VARIABLE] = data_key.MANAGED_KEY
    results: dict[str, dict[str, bool]] = {}
    for name, function in CASES.items():
        try:
            results[name] = function(REPO_ROOT)
        except Exception as error:
            results[name] = {f"the case ended with {type(error).__name__}": False}
    return results


def main() -> int:
    """Run every case, write the outcomes (names only) and return 1 when any check failed or the report cannot be written."""
    results = run_cases()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    passed = all(all(checks.values()) for checks in results.values())
    try:
        OUTPUT.mkdir(parents=True, exist_ok=True)
        (OUTPUT / f"report_{stamp}.json").write_text(json.dumps({"run_at_utc": stamp, "results": results, "passed": passed}, indent=2, sort_keys=True) + "\n")
    except OSError as error:
        sys.stderr.write(f"The report could not be saved under {OUTPUT}: {type(error).__name__}\n")
        passed = False
    for name, checks in results.items():
        for check, ok in checks.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
    sys.stdout.write(f"{sum(sum(c.values()) for c in results.values())} of {sum(len(c) for c in results.values())} checks passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
