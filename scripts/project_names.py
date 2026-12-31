"""The project name rules: the name that the committed files hold, the names that work, and how a committed name moves to another project.

The committed Terraform defaults and name constants hold ``DEFAULT_PROJECT``. ``for_project`` moves such a name to the project of the settings, so no second
list of names exists. The project comes from ``PROJECT_NAME`` in ``.env``: on the owner's computer from the inputs that were rendered from it
(``rendered_project``), in an ECS task from the family that the stack gave its task definition (``family_project``) or from the beginning of the job
families that it passes to the catalog setup (``prefix_project``). A missing or unusable name is refused.

This module imports only the standard library, because jobs and light commands load it.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

DEFAULT_PROJECT = "healthcare_hai_prediction"
FOLDER = f"/{DEFAULT_PROJECT}/"
SETTINGS_FILE = "infra/deployment.auto.tfvars.json"
# An IAM role name has at most 64 characters. The longest one adds 29 to the project name: _host_catalog_setup_task_prod.
MAX_LENGTH = 35
NAME = re.compile(rf"(?=.{{3,{MAX_LENGTH}}}\Z)[a-z][a-z0-9]*(?:_[a-z0-9]+)*")
# Parameter Store refuses a name that starts with aws or ssm, and Systems Manager a document that starts with amazon or amzn.
RESERVED = ("amazon", "amzn", "aws", "ssm")
RULE = (
    f"3 to {MAX_LENGTH} characters: lowercase words of letters and digits, joined by single underscores, starting with a letter and not with "
    f"{', '.join(RESERVED[:-1])} or {RESERVED[-1]}. AWS refuses a longer role name"
)


# IAM counts at most 10,240 characters for the inline policies of one role. Those of the Airflow launch role, its data key grant included, hold the project
# name 45 times, the bucket 16, the region 38 and the environment 41 times, beside 7,778 characters of their own (the quota check of infra/iam/data_key.tf).
POLICY_ROOM = 10_240 - 7_778

ENVIRONMENTS = ("dev", "prod")
# The jobs of config/orchestration/host_jobs.json. Not every job container holds that file.
JOB_FAMILIES = frozenset(
    {
        *("bronze", "bronze_stage", "silver", "gold", "features", *(f"features_m{number}" for number in range(1, 7))),
        *("train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6", "drift", "promote", "serve"),
        *("metadata", "publisher", "source_objects"),
    }
)
JOB_SUFFIXES = frozenset(f"{job}_host_{environment}" for job in JOB_FAMILIES for environment in ENVIRONMENTS)


class ProjectNameError(ValueError):
    """There is no usable project name. The message says where one was expected."""


def usable(name: object) -> bool:
    """Whether every AWS resource of the project can carry the name."""
    return isinstance(name, str) and NAME.fullmatch(name) is not None and not name.startswith(RESERVED)


def longest_bucket(project: str, region: str, environment: str) -> int:
    """The longest data bucket name whose policies fit IAM beside the other names. S3 itself allows 63 characters."""
    return (POLICY_ROOM - 45 * len(project) - 38 * len(region) - 41 * len(environment)) // 16


def committed(value: str) -> bool:
    """Whether a value is a name under the committed project: a Parameter Store path of its folder, or a name that starts with it."""
    return value.startswith((FOLDER, f"{DEFAULT_PROJECT}_")) or value == FOLDER.removesuffix("/")


def for_project(value: str, project: str) -> str:
    """A name of the committed project, moved to ``project``. Any other value stays."""
    return value.replace(DEFAULT_PROJECT, project, 1) if committed(value) else value


def rendered_project(root: Path) -> str:
    """The project of the Terraform inputs that were rendered from ``.env``."""
    try:
        name = json.loads((root / SETTINGS_FILE).read_text(encoding="utf-8"))["project_name"]
    except (OSError, KeyError, TypeError, ValueError):
        name = None
    if not usable(name):
        raise ProjectNameError(f"{SETTINGS_FILE} holds no usable project_name; render the configuration first")
    return str(name)


def family_project(family: object) -> str:
    """The project of a job's task definition family, ``<project>_job_<job>_host_<environment>``. Only a registered job and a known environment count."""
    name, _, rest = family.rpartition("_job_") if isinstance(family, str) else ("", "", "")
    if not usable(name) or rest not in JOB_SUFFIXES:
        raise ProjectNameError("the task definition family names no project")
    return name


def prefix_project(prefix: str) -> str:
    """The project of the beginning that all its job families share, ``<project>_job_``."""
    name, _, rest = prefix.rpartition("_job_")
    if not usable(name) or rest:
        raise ProjectNameError("the prefix of the task definition families names no project")
    return name


def confirmation(project: str, what: str, action: str = "apply") -> str:
    """The word that an owner types to run ``action`` on ``what``: it names the project, so a word copied from another project is refused."""
    return f"{action}-{project.replace('_', '-')}-{what}"
