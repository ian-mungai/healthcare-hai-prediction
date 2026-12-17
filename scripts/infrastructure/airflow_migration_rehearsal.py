"""Write the Airflow dump of one named, completed Postgres backup set to a folder, for the rehearsal of an Airflow metadata migration.

Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.airflow_migration_rehearsal --run <UTC run ID> --bucket <data bucket> --output <folder>

The set is read by ``infra/services/scripts/pg_restore_fetch.py``, so its marker, size and SHA-256 are checked as at a host start. A host start takes the newest
set, which can already hold the migrated database. This takes only the named set and never falls back to another one. It reads S3 with the caller's AWS
credentials and writes nothing there. The dump is a copy of Airflow's metadata, so the folder must be a new, empty, private one that the caller removes, as the
commands in docs/airflow_metadata_migration.md do.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import sys
import time
from pathlib import Path
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

FETCHER = Path(__file__).resolve().parents[2] / "infra" / "services" / "scripts" / "pg_restore_fetch.py"


def load_fetcher() -> Any:
    """The fetch script of the services stack as a module, loaded from the file the postgres task runs."""
    spec = importlib.util.spec_from_file_location("pg_restore_fetch", FETCHER)
    if spec is None or spec.loader is None:
        raise FileNotFoundError(FETCHER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def refuse(reason: str) -> int:
    sys.stderr.write(f"airflow_migration_rehearsal: {reason}\n")
    return 1


def run(run_id: str, bucket: str, output: Path, client: Any) -> int:
    """Write ``airflow.dump`` of the completed set ``run_id`` into ``output``; returns 0, or 1 with the reason on standard error and no dump written."""
    fetcher = load_fetcher()
    if not fetcher.RUN.fullmatch(run_id):
        return refuse("--run is not a UTC run ID such as 20261216T120000Z")
    if not output.is_dir() or any(output.iterdir()):
        return refuse(f"{output} is not an empty folder")
    key = f"{fetcher.PREFIX}/complete/{run_id}.json"
    try:
        fetcher.read_set(client, bucket, key, ["airflow"], output, time.monotonic, time.monotonic() + fetcher.FETCH_SECONDS)
    except fetcher.Refused as refusal:
        return refuse(str(refusal))
    except ClientError as error:
        code = error.response.get("Error", {}).get("Code", "error")
        return refuse(f"no completed backup set {run_id}" if code == "NoSuchKey" else f"the backup set {run_id} cannot be read ({code})")
    except BotoCoreError as error:
        return refuse(f"the backup set {run_id} cannot be read ({type(error).__name__})")
    staging = output / f"{run_id}.partial"
    target = (staging / "airflow.dump").rename(output / "airflow.dump")
    staging.rmdir()
    with target.open("rb") as dump:
        digest = hashlib.file_digest(dump, "sha256").hexdigest()
    sys.stdout.write(f"wrote {target} from the completed backup set {run_id}, sha256 {digest}\n")
    return 0


def main() -> int:
    """Read the arguments, make an S3 client with timeouts and fetch the named set."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--run", required=True, help="run ID of the completed set, the name of its marker under pg_backups/complete/")
    parser.add_argument("--bucket", required=True, help="name of the data bucket")
    parser.add_argument("--output", required=True, type=Path, help="folder that receives airflow.dump")
    arguments = parser.parse_args()
    import boto3
    from botocore.config import Config

    client = boto3.client("s3", config=Config(connect_timeout=10, read_timeout=120, retries={"max_attempts": 3, "mode": "standard"}))
    return run(arguments.run, arguments.bucket, arguments.output, client)


if __name__ == "__main__":
    raise SystemExit(main())
