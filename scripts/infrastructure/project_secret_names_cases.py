"""Offline cases that the list of ``create_project_secrets`` agrees with the names in the code. The case for the read grants of the IAM policies is in
``role_boundary_checks``, and the command itself compares the list with Parameter Store."""

from __future__ import annotations

from pathlib import Path

from scripts.acquisition import api_keys
from scripts.infrastructure import create_project_secrets, secret_store
from scripts.infrastructure.render_jobs_config import WRITER_LAYERS
from scripts.infrastructure.secret_store import secret_name
from scripts.infrastructure.secret_store_cases import Case


def the_list_agrees_with_the_code(root: Path) -> dict[str, bool]:
    listed = create_project_secrets.LISTED
    defaults = secret_store.terraform_variables(root / secret_store.VARIABLES)
    shared = {defaults.get(variable) for variable in create_project_secrets.BROUGHT}
    return {
        "no secret is listed twice": len(listed) == len(set(listed)),
        "the managed names of the store are all listed": {*secret_store.MANAGED, *secret_store.READ_ONLY} <= {secret_name(name) for name in listed},
        "the shared names that the code may ask for are the brought ones": set(secret_store.SHARED_VARIABLES) == set(create_project_secrets.BROUGHT)
        and {*api_keys.SHARED_KEYS, *api_keys.SECRET_NAME_SETTING} <= set(secret_store.SHARED) == shared,
        "the pairs of the layer jobs are listed": {f"aws_polaris_{layer}_client_{part}" for layer in WRITER_LAYERS for part in ("id", "secret")} <= {*listed},
    }


CASES: dict[str, Case] = {"the_list_agrees_with_the_code": the_list_agrees_with_the_code}
