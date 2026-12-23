"""Build a Spark session wired to the project's Iceberg catalog; runs inside the hai-lakehouse Spark container."""

from __future__ import annotations

import contextlib
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

from scripts import data_key
from scripts.lakehouse.ecs_engine import validate_task_credentials

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

CATALOG = "hai_lakehouse"
HEAP = re.compile(r"[1-9][0-9]*g")


def job_memory() -> str:
    """Return the heap the host computed for this job from the running containers; there is no default.

    ``scripts/lakehouse/catalog.py`` computes it with ``scripts/lakehouse/memory_budget.py`` before the container starts
    (memory is shared by every project's containers and never hardcoded).
    """
    value = os.environ.get("SPARK_JOB_MEMORY", "")
    if not HEAP.fullmatch(value):
        raise RuntimeError(
            f"SPARK_JOB_MEMORY is {value!r}, not a whole number of GiB such as 20g; start jobs with "
            ".venv/bin/python -m scripts.lakehouse.catalog job <name>, which computes it"
        )
    return value


def task_settings(warehouse: Path | None = None) -> dict[str, str]:
    """Require native task credentials and explicit scratch storage inside an ECS task."""
    if warehouse is not None and any(os.environ.get(name) for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")):
        raise RuntimeError("fixture_role_session_refused")
    if not validate_task_credentials(require_catalog=warehouse is None):
        return {}
    directory = Path(os.environ.get("HAI_SPARK_LOCAL_DIRECTORY", ""))
    if not directory.is_absolute() or ".." in directory.parts:
        raise RuntimeError("task_scratch_directory_missing")
    settings = {
        "spark.local.dir": str(directory),
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential",
        "spark.sql.redaction.options.regex": "(?i)url|secret|password|token|credential",
    }
    if warehouse is None:
        settings[f"spark.sql.catalog.{CATALOG}.client.credentials-provider"] = "software.amazon.awssdk.auth.credentials.ContainerCredentialsProvider"
        settings[f"spark.sql.catalog.{CATALOG}.oauth2-server-uri"] = os.environ["POLARIS_URI"] + "/v1/oauth/tokens"
    return settings


def spark_session(app_name: str, warehouse: Path | None = None, memory: str | None = None) -> SparkSession:
    """Return a local Spark session whose default catalog is ``hai_lakehouse``.

    Without ``warehouse`` the catalog uses ``POLARIS_URI``. A task uses the native container credential provider.
    Local jobs retain their existing AWS role-session or profile provider. Catalog credentials stay in engine
    configuration. With ``warehouse`` the catalog is a throwaway file-based Iceberg catalog in that folder,
    used by the synthetic end-to-end tests and refusing AWS role-session values. ``memory`` sets the
    local driver's memory, which also holds the executors in local mode. If omitted, use the computed launch heap.
    """
    settings = task_settings(warehouse)
    from pyspark.sql import SparkSession

    prefix = f"spark.sql.catalog.{CATALOG}"
    task_catalog = f"{prefix}.client.credentials-provider" in settings
    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{job_threads()}]")
        .config("spark.driver.memory", job_memory() if memory is None else memory)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.defaultCatalog", CATALOG)
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if warehouse is not None:
        builder = builder.config(f"{prefix}.type", "hadoop").config(f"{prefix}.warehouse", warehouse.as_uri())
    else:
        builder = builder.config(f"{prefix}.type", "rest").config(f"{prefix}.uri", os.environ["POLARIS_URI"]).config(f"{prefix}.warehouse", CATALOG)
        if not task_catalog:
            builder = builder.config(f"{prefix}.credential", f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}")
        builder = (
            builder.config(f"{prefix}.scope", "PRINCIPAL_ROLE:ALL")
            .config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"{prefix}.client.region", os.environ["AWS_REGION"])
        )
        # Every write to the data bucket names the data key (the bucket default stays SSE-S3 and the bucket policy denies a write that does not), and a session
        # without the key refuses to start. A file catalog (the fixture runs) writes no object to S3 and names none.
        for name, value in data_key.iceberg_spark_properties().items():
            builder = builder.config(f"{prefix}.{name}", value)
    for name, value in settings.items():
        builder = builder.config(name, value)
    configured = builder.getOrCreate()
    if warehouse is None and task_catalog:
        configured.conf.set(f"{prefix}.credential", f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}")
    # The bronze job pushes the progress of its Spark session; nothing here may fail the job (scripts/lakehouse/spark_progress.py).
    with contextlib.suppress(Exception):
        from scripts.lakehouse import spark_progress

        spark_progress.maybe_start(configured)
    return configured


def job_threads() -> int:
    """Require the positive CPU count that the host computed before launch."""
    value = os.environ.get("JOB_THREADS", "")
    if not value.isdecimal() or int(value) < 1:
        raise RuntimeError("JOB_THREADS must be a positive integer; start jobs through scripts.lakehouse.catalog")
    return int(value)
