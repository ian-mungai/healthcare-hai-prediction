"""Create the Airflow administrator password in Parameter Store when it is missing (owner request of Dec 15 2026).

The value is generated in memory, written once as a SecureString and never printed, logged or kept in a file. A rerun reads the parameter and changes
nothing. The tool always creates without overwrite. No service receives this password. The project profile can overwrite the parameter because Terraform
rewrites the existing value once when it adopts the metadata.

Run from the repository root with the project profile: ``.venv/bin/python -m scripts.infrastructure.create_airflow_admin_password``
"""

from __future__ import annotations

import sys
from pathlib import Path

from scripts.infrastructure import secret_store

REPO_ROOT = Path(__file__).resolve().parents[2]
NAME = secret_store.AIRFLOW_ADMIN


def run(root: Path, endpoint: str | None = None) -> int:
    """Create the parameter when it is missing and say which. Return 0, or 1 with an error that names the secret. ``endpoint`` is for tests."""
    name = NAME.removeprefix(secret_store.PREFIX)
    try:
        # The name is outside the managed names, so the default store refuses to write it: this one tool opens the store for it.
        store = secret_store.open_store(root, endpoint, writable=(NAME,))
        name = store.named(NAME)
        _, created = store.ensure(name, secret_store.new_password)
    except secret_store.SecretStoreError as error:
        sys.stderr.write(f"{name}: {error}\n")
        return 1
    sys.stdout.write(f"{name}: {'created' if created else 'already exists, left unchanged'}\n")
    return 0


def main() -> int:
    return run(REPO_ROOT)


if __name__ == "__main__":
    sys.exit(main())
