"""Defects planted in copies of the owner's IAM policy scripts and the script tests that must catch each one.

``run_script_defects`` copies the scripts, the policy templates and ``tests/test_iam_policy_scripts.py`` into a scratch workspace, checks that the full
script test file passes there, then plants each defect in its own copy. Its named test must fail and pytest must exit 1. Defects
run in a bounded pool (``--workers``), each under a deadline; the report keeps the order of ``DEFECTS``. Hosted CI splits them into ``SHARDS`` jobs with
``scripts/quality/case_shards.py`` (suite ``policy_script_defects``, costs in ``config/quality/shard_costs.json``). Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.policy_script_defects run --directory <NEW_FOLDER> [--shard K/N] [--workers W] [--deadline SECONDS]
    .venv/bin/python -m scripts.infrastructure.policy_script_defects combine --count N --directory <FOLDER_OF_SHARD_FOLDERS>

``combine`` writes ``combined.json``: the rows of the shards in inventory order, each with its defect row and its shard, and ``report``, the report of the
serial run (the baseline and the defect rows). Every shard runs the whole script test file as its baseline, as the serial run does, and ``combine`` refuses
shards whose baselines differ, failed or did not run exactly the tests that pytest collects from that file.

Tests: ``tests/test_policy_script_defects.py``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.command_flags import Once
from scripts.infrastructure.policy_workspace import require_confirmed_stop, stop_record, temporary_workspace, until_unconfirmed
from scripts.infrastructure.terraform_eval import FILES_READ_ABOVE_STACKS, SKIPPED_FOLDERS
from scripts.process import LaunchPool, ProcessGroupSurvived, TimeoutExpired, run_command
from scripts.quality import case_shards

REPO_ROOT = Path(__file__).resolve().parents[2]
TESTS = "tests/test_iam_policy_scripts.py"
SUITE = "policy_script_defects"
# The shard jobs of .github/workflows/ci.yml (policy_script_defects) and the count of their combine step.
SHARDS = 2
# The longest defect took 23 s on the Mac (eight at once), about 46 s hosted; a test that hangs is stopped here and its defect counts as not caught.
DEFECT_SECONDS = 180
# The whole script test file runs once on the unchanged copy first, in the serial run and in each shard alike: about 3 minutes on the Mac.
BASELINE_SECONDS = 1200
COLLECT_SECONDS = 120
# Every selected test must run and pass: a skipped, deselected or expected failure makes the baseline a partial one.
PASSING_SUMMARY = re.compile(r"([1-9][0-9]*) passed(, [0-9]+ warnings?)?")
PASSED_LINE = re.compile(rf"^PASSED ({re.escape(TESTS)}::.+)$", re.MULTILINE)
COPIED = (
    "infra/iam/scripts/render_policy.py",
    "infra/iam/scripts/manage_policies.py",
    "scripts/process.py",
    "orchestration/__init__.py",
    "orchestration/interface.py",
    "scripts/project_names.py",
    "scripts/infrastructure/render_project_config.py",
    "scripts/infrastructure/aws_answers.py",
    "scripts/infrastructure/secret_store.py",
    "infra/iam/variables.tf",
    "scripts/sdk_logs.py",
    "infra/iam/openmetadata.tf",
    "infra/iam/openmetadata_persistent.tf",
    "infra/iam/job_writer_variables.tf",
    "infra/iam/bronze_writer_variables.tf",
    "infra/iam/airflow_launch.tf",
    "tests/test_iam_policy_scripts.py",
    "tests/support.py",
    "pyproject.toml",
    "scripts/infrastructure/policy_evaluator.py",
    "scripts/infrastructure/policy_cases.py",
    "scripts/infrastructure/alert_email.py",
    "scripts/infrastructure/render_platform_config.py",
    "scripts/infrastructure/capture_reader.py",
    "scripts/infrastructure/stack_settings.py",
    "config/aws/iam_preparation.json",
    "config/lakehouse/athena_mirror.json",
    "config/lakehouse/bronze_tables.json",
    "tests/fixtures/iam_boundary_names.json",
    "tests/fixtures/healthcare_hai_prediction_s3_policy_53c9b7a.json",
    "tests/fixtures/healthcare_hai_prediction_s3content_policy_53c9b7a.json",
    "tests/fixtures/healthcare_hai_prediction_ssm_policy_53c9b7a.json",
    "tests/fixtures/healthcare_hai_prediction_ssmcap_policy_53c9b7a.json",
    "tests/fixtures/healthcare_hai_prediction_ssmforward_policy_53c9b7a.json",
    "scripts/infrastructure/terraform_eval.py",
    "scripts/infrastructure/policy_workspace.py",
    "scripts/infrastructure/role_boundary_checks.py",
    "scripts/infrastructure/role_boundary_matrix.py",
    "scripts/infrastructure/secret_read_grants.py",
    "scripts/infrastructure/access_logging.py",
    "scripts/infrastructure/create_airflow_admin_password.py",
    "scripts/infrastructure/create_model_api_redis_password.py",
    "scripts/infrastructure/create_polaris_db_password.py",
    "scripts/infrastructure/create_postgres_exporter_password.py",
    "scripts/infrastructure/create_project_secrets.py",
    "scripts/infrastructure/create_redis_exporter_password.py",
    "scripts/infrastructure/create_serving_secrets.py",
    "scripts/infrastructure/external_secrets.py",
    "scripts/infrastructure/github_code_staging_bootstrap.py",
    "scripts/infrastructure/openmetadata_secrets.py",
    "scripts/infrastructure/project_infra_cases.py",
    "scripts/infrastructure/secret_metadata_apply.py",
    "scripts/infrastructure/secret_metadata_structure.py",
    "scripts/pseudonym_core.py",
    "scripts/serving/keys.py",
    "scripts/command_flags.py",
    "scripts/data_key.py",
    "scripts/infrastructure/data_key_cutover.py",
    "scripts/infrastructure/data_key_policy.py",
    "scripts/infrastructure/policy_form.py",
    "scripts/infrastructure/render_jobs_config.py",
    "scripts/infrastructure/state_migration.py",
    "scripts/infrastructure/state_protection.py",
)
MANAGE, RENDER = "infra/iam/scripts/manage_policies.py", "infra/iam/scripts/render_policy.py"
SECRET_STORE, VARIABLES = "scripts/infrastructure/secret_store.py", "infra/iam/variables.tf"
CONFIRMATION_CHECK = 'if arguments.action == "apply" and environment.get(CONFIRMATION_VARIABLE) != confirm_word(storage["project_name"]):'
CONFIRMATION_REFUSAL = (
    """raise ConfigurationError(f"Set {CONFIRMATION_VARIABLE}={confirm_word(storage['project_name'])} to apply; nothing was read or changed.")"""
)
REFUSE_UNCONFIRMED = "test_apply_refuses_without_the_confirmation_word_before_any_aws_call"
REFUSE_PROJECT_USER = "test_the_wrong_account_or_the_project_user_is_refused_before_any_read"
PLAN_CHANGES_NOTHING = "test_plan_in_an_empty_account_lists_every_creation_and_changes_nothing"
RENDERER_REFUSALS = "test_renderer_refuses_unresolved_unknown_malformed_and_oversized_templates"
NAME_SOURCE = "test_the_names_come_from_the_terraform_variable_defaults_and_nowhere_else"
EVERY_REFUSAL = "test_every_refusal_of_the_earlier_rounds_is_the_same_in_a_full_and_a_scoped_plan"
DIGEST_COVERS = "test_a_change_between_the_plan_and_the_apply_in_any_object_the_digest_covers_stales_the_digest"
NON_ROOT_PATH = "test_policies_under_a_non_root_iam_path_are_read_and_written_by_the_arn_iam_lists"
STALE_LIVE = "test_apply_refuses_a_digest_made_stale_by_a_live_policy_change"
EXTRA_MANAGED = "test_a_group_with_an_extra_managed_policy_is_refused_before_any_change"
DISK_TEMPLATE = "test_apply_refuses_a_digest_made_stale_by_a_template_change"
RETIRED_STALE = "test_apply_refuses_a_digest_made_stale_by_a_retired_policy_holder_or_version"
RETIRED_DENY = "test_a_retired_deny_is_not_kept_by_an_allow_of_the_same_action_and_resource"

MERGE_ORDER = "test_the_merge_publishes_both_final_policies_and_only_then_detaches_and_deletes_the_retired_ones"
MERGE_START = "test_the_merge_is_refused_before_any_write_from_any_state_but_the_recorded_start"
MERGE_FAILED_WRITE = "test_a_write_of_the_merge_that_fails_is_the_last_write"
MERGE_SKIPPED_STEP = "test_a_step_of_the_merge_that_is_skipped_stops_every_later_step"
MERGE_DIRECT = "test_a_direct_s3_attachment_beside_s3content_on_the_group_refuses_the_merge_before_any_write"
MERGE_LISTINGS = "test_the_merge_is_refused_before_any_write_while_two_iam_listings_disagree"
MERGE_WILDCARD = "test_a_live_wildcard_read_that_overlaps_a_template_read_refuses_the_merge_before_any_write"
GROUP_OR_BOUNDARY = "test_a_write_that_gives_a_principal_an_allow_that_neither_end_has_is_refused_through_its_group_or_boundary"
SID_LOOKUP = "test_a_finding_names_the_statement_of_every_version_of_a_policy_that_the_states_hold"
DEFAULT_READ = "test_a_default_version_that_switches_while_the_state_is_read_refuses_the_plan"
POLICY_APPEARS = "test_a_project_policy_that_appears_while_the_state_is_read_refuses_the_plan"
RETIRED_OTHER_SID = "test_a_retired_policy_effect_that_the_groups_keep_under_another_sid_does_not_stop_its_retirement"
STALE_DENY = "test_a_scoped_run_refuses_while_a_stale_deny_in_an_unselected_policy_keeps_a_holders_selected_read_denied"
POLICY_FORM = "test_a_scoped_refusal_names_a_stale_boundary_in_the_form_that_policy_accepts"
TIED_PRUNE = "test_the_versions_a_plan_deletes_are_the_lowest_numbered_when_every_version_has_the_same_creation_time"
CONTAINED_WRAPPER = "test_the_alert_email_wrapper_saves_and_applies_every_contained_sns_plan"
WHOLE_READBACK = "test_the_final_read_of_a_scoped_apply_compares_the_whole_end_state"
DIGEST_SCOPE = "test_a_digest_of_a_full_plan_does_not_apply_a_scoped_plan_and_the_other_way"
LAYERS = "test_the_final_read_of_a_scoped_apply_compares_each_layer_of_every_principal"
FINAL_READ = "test_a_scoped_apply_that_finds_the_user_out_of_the_group_after_a_keep_only_plan_does_not_report_success"
EXPORT_CHECKED = "test_export_reads_each_default_version_with_the_checked_reader"
READ_AFTER_WRITE = "test_a_failed_read_after_a_write_stops_the_run_and_a_failed_read_before_a_write_skips_the_step"
ANY_CHANGE = "test_a_change_after_the_new_plan_in_any_object_of_the_snapshot_stops_the_first_write"
ONE_SNAPSHOT = "test_a_write_is_preceded_by_one_complete_snapshot_and_followed_by_one"
READ_FAILS_ONCE = "test_a_read_that_fails_once_after_a_write_stops_every_later_step"
SNAPSHOT_LIMIT = "test_a_snapshot_that_reaches_more_objects_than_the_limit_stops_the_plan"
READ_BEFORE_EACH_WRITE = "test_a_membership_that_ends_during_the_read_after_a_write_stops_the_next_write"
NO_RESOURCE_SHOWN = "test_a_refusal_names_the_statement_and_never_the_resource_it_was_judged_on"
NO_ACCOUNT_SHOWN = "test_a_change_after_the_plan_is_named_by_its_field_without_the_arns_it_holds"
AWS_ERROR_CODE = "test_an_aws_error_is_named_by_its_code_without_the_arns_of_its_message"
FIRST_READ_ERROR = "test_a_read_that_fails_before_the_first_write_is_named_by_its_code_without_the_account"
INTERMEDIATE_PROPERTY = "test_every_intermediate_state_of_a_plan_allows_nothing_that_both_ends_refuse"
READBACK = "test_a_write_whose_readback_differs_stops_the_run_before_the_final_version"
# The line of principal_view that reads the held policies; held_by has the same line without the NO_VIEW return before it.
VIEW_HELD = 'entry = state[USERS if kind == "user" else ROLES].get(name)\n    if entry is None:\n        return NO_VIEW\n    held = held_policies(state, '
BOUNDARY_INPUTS = "test_the_boundaries_follow_the_inputs_of_the_grants"
ONE_COMPONENT = "test_a_name_of_one_component_is_its_own_parameter_in_every_boundary"


@dataclass(frozen=True)
class ScriptDefect:
    """A text change to one script and the test that must fail because of it."""

    name: str
    path: str
    old: str
    new: str
    test: str


DEFECTS = (
    ScriptDefect("apply runs without the confirmation word", MANAGE, CONFIRMATION_CHECK, "if False:", REFUSE_UNCONFIRMED),
    ScriptDefect(
        "a near miss of the confirmation word is accepted",
        MANAGE,
        'environment.get(CONFIRMATION_VARIABLE) != confirm_word(storage["project_name"])',
        'confirm_word(storage["project_name"]) not in (environment.get(CONFIRMATION_VARIABLE) or "")',
        REFUSE_UNCONFIRMED,
    ),
    ScriptDefect(
        "apply connects before it checks the confirmation word",
        MANAGE,
        f"    {CONFIRMATION_CHECK}\n        {CONFIRMATION_REFUSAL}\n",
        '    session_factory(profile_name=arguments.admin_profile, region_name=storage["aws_region"])\n',
        REFUSE_UNCONFIRMED,
    ),
    ScriptDefect(
        "apply runs without a digest",
        MANAGE,
        'not DIGEST_PATTERN.fullmatch(arguments.digest or "")',
        "False",
        "test_apply_refuses_a_missing_or_malformed_digest_before_any_aws_call",
    ),
    ScriptDefect(
        "apply goes on when the digest does not match",
        MANAGE,
        "    if digest != arguments.digest:\n",
        "    if False:\n",
        "test_apply_refuses_a_wrong_digest_before_any_change",
    ),
    ScriptDefect(
        "the plan prints no digest",
        MANAGE,
        '    sys.stdout.write(f"Plan digest: {digest}\\n")\n',
        "",
        "test_plan_prints_one_digest_and_apply_with_it_applies_the_plan",
    ),
    ScriptDefect(
        "the digest leaves out the rendered documents",
        MANAGE,
        '"documents": {name: sent_document(documents[name]) for name in sorted(documents)},',
        '"documents": {},',
        DISK_TEMPLATE,
    ),
    ScriptDefect("the digest leaves out the live state", MANAGE, '"state": state,', '"state": {},', STALE_LIVE),
    ScriptDefect(
        "the digest leaves out the selected services",
        MANAGE,
        '"policies": sorted(selected) if selected is not None else None,',
        '"policies": None,',
        DIGEST_SCOPE,
    ),
    ScriptDefect("the reader leaves out the live default version", MANAGE, '"version": policy["DefaultVersionId"],', '"version": "",', STALE_LIVE),
    ScriptDefect(
        "the project profile may act as the administrator",
        MANAGE,
        'if arguments.admin_profile == storage["aws_profile"] or not arguments.admin_profile.strip():',
        "if False:",
        "test_the_administrator_profile_is_required_and_is_not_the_project_profile",
    ),
    ScriptDefect("a profile in another account is accepted", MANAGE, 'identity["Account"] != account', "False", REFUSE_PROJECT_USER),
    ScriptDefect("the plan writes to IAM", MANAGE, '    if arguments.action == "plan":\n        return 0\n', "", PLAN_CHANGES_NOTHING),
    ScriptDefect(
        "an update skips the version pruning",
        MANAGE,
        "[*(delete_version_write(step.name, arn, version) for version in step.removes), new_version_write(step.name, arn, documents[step.name])]",
        "[new_version_write(step.name, arn, documents[step.name])]",
        "test_an_update_frees_a_version_slot_first_and_makes_the_new_version_the_default",
    ),
    ScriptDefect(
        "the plan names no version for an update to delete",
        MANAGE,
        "    return (candidates[0],)\n",
        "    return ()\n",
        "test_the_plan_names_the_version_an_update_deletes",
    ),
    ScriptDefect(
        "the reader leaves out the version inventory",
        MANAGE,
        '"versions": [version["VersionId"] for version in inventory],\n',
        "",
        "test_apply_refuses_a_digest_made_stale_by_a_new_policy_version",
    ),
    ScriptDefect(
        "the reader leaves out the versions of a retired policy",
        MANAGE,
        '"versions": [version["VersionId"] for version in inventory],\n',
        "",
        "test_a_retired_policy_version_added_after_the_new_plan_stops_its_retirement",
    ),
    ScriptDefect(
        "the version inventory reads one page only",
        MANAGE,
        'paged(iam, "list_policy_versions", "Versions", PolicyArn=arn)',
        'iam.list_policy_versions(PolicyArn=arn)["Versions"]',
        "test_the_plan_and_the_recheck_read_every_page_of_the_version_inventory",
    ),
    ScriptDefect(
        "the holders of a policy are read from one page only",
        MANAGE,
        'pages = list(iam.get_paginator("list_entities_for_policy").paginate(PolicyArn=arn, PolicyUsageFilter=usage))',
        "pages = [iam.list_entities_for_policy(PolicyArn=arn, PolicyUsageFilter=usage)]",
        "test_the_plan_and_the_recheck_read_every_page_of_a_retired_policy_holders",
    ),
    ScriptDefect(
        "a write's effect is not added to the expected state",
        MANAGE,
        "        write.effect(expected, answer or {})\n",
        "        pass\n",
        "test_apply_creates_everything_and_a_second_run_changes_nothing",
    ),
    ScriptDefect(
        "a failed step stops the others",
        MANAGE,
        'results.append(StepResult(step, "failed", error_text(error)))',
        "raise",
        "test_a_failed_step_is_reported_and_the_others_still_run",
    ),
    ScriptDefect(
        "stored policies are compared without IAM's normal form",
        MANAGE,
        'return json.dumps(normalize_iam_value(dict(document)), sort_keys=True, separators=(",", ":"))',
        'return json.dumps(dict(document), separators=(",", ":"))',
        "test_stored_documents_in_the_form_iam_returns_count_as_unchanged",
    ),
    ScriptDefect(
        "a retired policy held by a role is planned for deletion",
        MANAGE,
        "    if held:\n",
        "    if False:\n",
        "test_a_retired_policy_held_by_a_role_is_refused_before_any_write",
    ),
    ScriptDefect(
        "a role holding a retired policy counts as the project's own",
        MANAGE,
        '    return sorted(others + holders["roles"])\n',
        "    return sorted(others)\n",
        "test_a_retired_policy_held_by_a_role_is_refused_before_any_write",
    ),
    ScriptDefect(
        "the reader leaves out the holders of a policy",
        MANAGE,
        '        "holders": policy_holders(iam, arn, PERMISSIONS_POLICY),\n',
        '        "holders": copy.deepcopy(NO_HOLDERS),\n',
        RETIRED_STALE,
    ),
    ScriptDefect(
        "thirteen policies go into one group",
        MANAGE,
        '"platform": ("autoscaling", "budgets", "cloudwatch", "dlm", "ec2", "ecr", "ecs", "logs", "sns"),',
        '"platform": (),',
        "test_every_shipped_template_belongs_to_one_group_of_at_most_ten",
    ),
    ScriptDefect(
        "a group member besides the project user is ignored",
        MANAGE,
        '    if set(entry["members"]) - {names.user}:\n',
        "    if False:\n",
        "test_a_group_with_another_member_is_refused_before_any_change",
    ),
    ScriptDefect("an extra managed policy on a group is ignored", MANAGE, "    if extra:\n", "    if False:\n", EXTRA_MANAGED),
    ScriptDefect(
        "an extra managed policy is matched by name instead of ARN",
        MANAGE,
        '    extra = sorted(arn_label(arn) for arn in entry["attached"].values() if arn not in intended)\n',
        '    extra = sorted(arn_label(arn) for name, arn in entry["attached"].items() if name not in {names.policy(s) for s in GROUP_SERVICES[suffix]})\n',
        EXTRA_MANAGED,
    ),
    ScriptDefect(
        "a retired policy on a group is allowed",
        MANAGE,
        '    extra = sorted(arn_label(arn) for arn in entry["attached"].values() if arn not in intended)\n',
        "    retired = {names.policy(s) for s in RETIRED_SERVICES}\n"
        '    extra = sorted(arn_label(arn) for arn in entry["attached"].values() if arn not in intended and arn.rsplit("/", 1)[-1] not in retired)\n',
        "test_a_group_with_a_retired_policy_is_refused_before_any_change",
    ),
    ScriptDefect(
        "a missing group membership is not planned",
        MANAGE,
        '                deferred.append(Step("add_user", names.user, group))\n',
        "                pass\n",
        "test_a_group_without_the_project_user_is_repaired_not_refused",
    ),
    ScriptDefect(
        "an inline policy on a group is ignored",
        MANAGE,
        '    if entry["inline"]:\n',
        "    if False:\n",
        "test_a_group_with_an_inline_policy_is_refused_before_any_change",
    ),
    ScriptDefect(
        "a group problem is listed but the run goes on",
        MANAGE,
        '    if problems:\n        raise RuntimeError("a group of the project user',
        '    if False:\n        raise RuntimeError("a group of the project user',
        "test_a_group_with_another_member_is_refused_before_any_change",
    ),
    ScriptDefect(
        "the other grants of the project user are not reported",
        MANAGE,
        "for label, items in found if items]",
        "for label, items in found if False]",
        "test_the_other_grants_of_the_project_user_are_reported",
    ),
    ScriptDefect(
        "the renderer leaves an unresolved placeholder",
        RENDER,
        "    if missing:\n",
        "    if False:\n",
        RENDERER_REFUSALS,
    ),
    ScriptDefect(
        "the renderer accepts an oversized policy",
        RENDER,
        "MAX_POLICY_CHARACTERS = 6144",
        "MAX_POLICY_CHARACTERS = 10**9",
        RENDERER_REFUSALS,
    ),
    ScriptDefect(
        "the renderer repeats only the first name of a list",
        RENDER,
        'expanded += [item.replace("${" + used[0] + "}", name) for name in names[used[0]]]',
        'expanded += [item.replace("${" + used[0] + "}", name) for name in names[used[0]][:1]]',
        NAME_SOURCE,
    ),
    ScriptDefect(
        "the boundary renderer reads the parameter paths from the text of the variable defaults",
        RENDER,
        'names = console_json(directory, "local.project_boundary_names", stack_inputs(values, preparation, overrides))',
        'names = console_json(directory, "local.project_boundary_names", stack_inputs(values, preparation, overrides))\n'
        '        defaults = "".join(path.read_text(encoding="utf-8") for path in directory.glob("*.tf"))\n'
        '        folders = {found.removeprefix("/").split("/")[0] for found in re.findall(r\'default\\s*=\\s*"(/[^"]*)"\', defaults)}\n'
        '        names["BOUNDARY_PARAMETER_PATH"] = sorted(f"/{folder}/*" for folder in folders)',
        ONE_COMPONENT,
    ),
    ScriptDefect(
        "the boundary renderer accepts a name outside the resources of an Allow",
        RENDER,
        "        check_boundary_placement(document)\n",
        "        pass\n",
        "test_a_boundary_name_is_only_a_resource_of_an_allow",
    ),
    ScriptDefect(
        "the boundary renderer keeps a statement that has no resource",
        RENDER,
        'document["Statement"] = [statement for statement in document["Statement"] if statement.get("Resource") != []]',
        'document["Statement"] = list(document["Statement"])',
        BOUNDARY_INPUTS,
    ),
    ScriptDefect(
        "the renderer ignores the names it is given and reads the defaults",
        RENDER,
        "expand_names(document, names)",
        "expand_names(document, terraform_names())",
        NAME_SOURCE,
    ),
    ScriptDefect(
        "the read-only Airflow administrator password is also written",
        SECRET_STORE,
        "    other = (*SHARED_VARIABLES, *READ_ONLY_VARIABLES, *AWS_POLARIS_VARIABLES)",
        "    other = (*SHARED_VARIABLES, *AWS_POLARIS_VARIABLES)",
        NAME_SOURCE,
    ),
    ScriptDefect(
        "a list stands for a single name",
        RENDER,
        "        if not isinstance(value, str):",
        "        if False:",
        NAME_SOURCE,
    ),
    ScriptDefect(
        "the lakehouse role names are not read from the variables",
        SECRET_STORE,
        "    named = (*ROLE_VARIABLES, *AWS_POLARIS_VARIABLES, DOCKER_READ_NAME_VARIABLE)",
        "    named = (*AWS_POLARIS_VARIABLES, DOCKER_READ_NAME_VARIABLE)",
        NAME_SOURCE,
    ),
    ScriptDefect(
        "a name placeholder outside a list is accepted",
        RENDER,
        'raise PolicyRenderError("a name placeholder must be an element of a list")',
        "return node",
        RENDERER_REFUSALS,
    ),
    ScriptDefect(
        "a scoped run applies a full plan with a step outside the scope",
        MANAGE,
        "    outside = [(step, others) for step, others in outside if others]\n",
        "    outside = []\n",
        STALE_DENY,
    ),
    ScriptDefect(
        "a scoped refusal names a policy in a form --policy rejects",
        MANAGE,
        '" ".join(f"--policy {service}" for service in added)',
        '" ".join(f"--policy {names.policy(service)}" for service in added)',
        POLICY_FORM,
    ),
    ScriptDefect(
        "the final read of a scoped apply compares only the selected policies",
        MANAGE,
        "    ended = end_problems(names, plan, final) if final is not None and not failures else []\n",
        "    ended = end_problems(names, plan, final) if final is not None and not failures else []\n"
        "    if plan.selected is not None:\n"
        "        wanted = [names.policy(service) for service in plan.selected]\n"
        "        differences = [line for line in differences if any(name in line for name in wanted)]\n"
        "        ended = [line for line in ended if any(name in line for name in wanted)]\n",
        WHOLE_READBACK,
    ),
    ScriptDefect(
        "a scoped plan reads the roles of the other policies as none",
        MANAGE,
        "        plan_problems(names, state)\n",
        "        if selected is not None:\n"
        "            for entry in state[POLICIES].values():\n"
        '                entry["holders"]["roles"] = []\n'
        "        plan_problems(names, state)\n",
        EVERY_REFUSAL,
    ),
    ScriptDefect(
        "the reader builds the ARN of a policy from its name",
        MANAGE,
        '    arn = policy["Arn"]\n    boundaries',
        "    arn = f\"arn:aws:iam::{policy['Arn'].split(':')[4]}:policy/{policy['PolicyName']}\"\n    boundaries",
        NON_ROOT_PATH,
    ),
    ScriptDefect(
        "a write builds the ARN of a policy from its name",
        MANAGE,
        '    arn = live["arn"] if live else ""\n',
        "    arn = f\"arn:aws:iam::{live['arn'].split(':')[4]}:policy/{step.name}\" if live else \"\"\n",
        NON_ROOT_PATH,
    ),
    ScriptDefect(
        "the reader leaves out the boundary users of a policy",
        MANAGE,
        '"boundaries": {"users": boundaries["users"], "roles": boundaries["roles"]},',
        '"boundaries": {"users": [], "roles": []},',
        DIGEST_COVERS,
    ),
    ScriptDefect(
        "the reader leaves out the groups of a user",
        MANAGE,
        '    if kind == USERS:\n        return [(GROUPS, group) for group in entry["groups"]]',
        "    if kind == USERS:\n        return []",
        DIGEST_COVERS,
    ),
    ScriptDefect(
        "a boundary attachment counts as a holder",
        MANAGE,
        'pages = list(iam.get_paginator("list_entities_for_policy").paginate(PolicyArn=arn, PolicyUsageFilter=usage))',
        'pages = list(iam.get_paginator("list_entities_for_policy").paginate(PolicyArn=arn))',
        EVERY_REFUSAL,
    ),
    ScriptDefect("a policy under two IAM paths is accepted", MANAGE, "        if name in found:\n", "        if False:\n", EVERY_REFUSAL),
    ScriptDefect(
        "the export skips a policy missing from IAM",
        MANAGE,
        "        if name not in existing:\n",
        "        if False:\n",
        "test_export_writes_one_template_per_service_and_stops_on_a_missing_policy",
    ),
    ScriptDefect(
        "export runs the plan instead of exporting",
        MANAGE,
        '    if arguments.action == "export":\n',
        '    if arguments.action == "export" and False:\n',
        "test_export_writes_one_template_per_service_and_stops_on_a_missing_policy",
    ),
    ScriptDefect(
        "the exporter writes the account ID",
        MANAGE,
        'for name in ("DATA_BUCKET_NAME", "AWS_ACCOUNT_ID", "AWS_REGION", "PROJECT_NAME"):',
        'for name in ("DATA_BUCKET_NAME", "AWS_REGION", "PROJECT_NAME"):',
        "test_the_exporter_replaces_deployment_values_with_placeholders",
    ),
    ScriptDefect(
        "the plan accepts a retired policy that is a permissions boundary",
        MANAGE,
        "    if used:\n",
        "    if False:\n",
        EVERY_REFUSAL,
    ),
    ScriptDefect(
        "the reader does not compare the version it read with the fresh version flags",
        MANAGE,
        '    if defaults != [policy["DefaultVersionId"]]:\n',
        "    if False:\n",
        EXPORT_CHECKED,
    ),
    ScriptDefect(
        "the snapshot leaves out the document of a policy",
        MANAGE,
        '"document": normalize_iam_value(dict(raw)),',
        '"document": {"Version": "2012-10-17", "Statement": []},',
        MERGE_ORDER,
    ),
    ScriptDefect(
        "a snapshot does not list the policies again to see a default version switch",
        MANAGE,
        '        if (listed[name]["DefaultVersionId"], listed[name]["Arn"]) != (entry["version"], entry["arn"]):',
        "        if False:",
        DEFAULT_READ,
    ),
    ScriptDefect(
        "a project policy that appears during the snapshot is accepted",
        MANAGE,
        "    if set(listed) != set(existing):",
        "    if False:",
        POLICY_APPEARS,
    ),
    ScriptDefect(
        "the snapshot leaves out the permissions boundary of a user",
        MANAGE,
        '            "inline": sorted(paged(iam, "list_user_policies", "PolicyNames", UserName=user)),\n            "boundary": boundary_arn(found),',
        '            "inline": sorted(paged(iam, "list_user_policies", "PolicyNames", UserName=user)),\n            "boundary": "",',
        MERGE_START,
    ),
    ScriptDefect(
        "the snapshot leaves out the permissions boundary of a role",
        MANAGE,
        '            "inline": sorted(paged(iam, "list_role_policies", "PolicyNames", RoleName=role)),\n            "boundary": boundary_arn(found),',
        '            "inline": sorted(paged(iam, "list_role_policies", "PolicyNames", RoleName=role)),\n            "boundary": "",',
        LAYERS,
    ),
    ScriptDefect(
        "the snapshot does not follow the members of a group",
        MANAGE,
        '        return [(USERS, user) for user in entry["members"]]',
        "        return []",
        "test_a_user_that_is_only_a_member_of_a_group_with_a_project_policy_is_part_of_the_snapshot",
    ),
    ScriptDefect(
        "the snapshot does not follow the roles that hold or are bounded by a policy",
        MANAGE,
        '            + [(ROLES, role) for role in [*holders["roles"], *bounded["roles"]]]',
        "            + []",
        LAYERS,
    ),
    ScriptDefect(
        "export reads a default version without the checked reader",
        MANAGE,
        "checked_policy(iam, existing[name])[1]",
        "stored_document(iam, existing[name])",
        EXPORT_CHECKED,
    ),
    ScriptDefect(
        "a statement is told apart by its Sid",
        MANAGE,
        '{key: value for key, value in item.items() if key != "Sid"}',
        "dict(item)",
        RETIRED_OTHER_SID,
    ),
    ScriptDefect(
        "the boundary of a principal is not part of its view",
        MANAGE,
        "    return View(identity, policy_keys(state[POLICIES][boundary]) if boundary is not None else None)\n",
        "    return View(identity, None)\n",
        GROUP_OR_BOUNDARY,
    ),
    ScriptDefect(
        "the final read lets a boundary statement stand in for a missing grant",
        MANAGE,
        "            layers = ([view.identity for view in views], [view.boundary or frozenset() for view in views])\n",
        "            layers = ([view.identity | (view.boundary or frozenset()) for view in views],)\n",
        LAYERS,
    ),
    ScriptDefect(
        "the final read compares only the identity layer",
        MANAGE,
        "            layers = ([view.identity for view in views], [view.boundary or frozenset() for view in views])\n",
        "            layers = ([view.identity for view in views],)\n",
        LAYERS,
    ),
    ScriptDefect(
        "a view leaves out the groups of a user",
        MANAGE,
        '        for group in entry["groups"]:\n            if group in state[GROUPS]:',
        "        for group in []:\n            if group in state[GROUPS]:",
        GROUP_OR_BOUNDARY,
    ),
    ScriptDefect(
        "a view leaves out the direct attachments of a user",
        MANAGE,
        VIEW_HELD + 'entry["direct" if kind == "user" else "attached"])',
        VIEW_HELD + '{} if kind == "user" else entry["attached"])',
        "test_a_failed_platform_group_join_leaves_the_direct_sns_attachment_as_it_was",
    ),
    ScriptDefect(
        "a view leaves out the attachments of a role",
        MANAGE,
        VIEW_HELD + 'entry["direct" if kind == "user" else "attached"])',
        VIEW_HELD + 'entry["direct"] if kind == "user" else {})',
        GROUP_OR_BOUNDARY,
    ),
    ScriptDefect(
        "a write is made without comparing the fresh snapshot with the expected state",
        MANAGE,
        "        if differences:\n            raise StateChanged(",
        "        if False:\n            raise StateChanged(",
        ANY_CHANGE,
    ),
    ScriptDefect(
        "a write is judged on the plan's state instead of a fresh snapshot",
        MANAGE,
        "        try:\n            current = read_state(iam, names)",
        "        try:\n            current = clone(expected)",
        ONE_SNAPSHOT,
    ),
    ScriptDefect(
        "a write is judged on the read taken after the previous write",
        MANAGE,
        "        try:\n            current = read_state(iam, names)",
        "        try:\n            current = clone(expected)",
        READ_BEFORE_EACH_WRITE,
    ),
    ScriptDefect(
        "the snapshot after a write is not compared with the expected state",
        MANAGE,
        '        if differences:\n            raise Unconfirmed(f"the write ran but the live state',
        '        if False:\n            raise Unconfirmed(f"the write ran but the live state',
        READBACK,
    ),
    ScriptDefect(
        "a failed read after a write does not stop the run",
        MANAGE,
        '            raise Unconfirmed(f"the write ran but the read after it failed: {error_text(error)}. {REMEDY}") from error',
        "            confirmed = clone(expected)",
        READ_AFTER_WRITE,
    ),
    ScriptDefect(
        "a write that the judge refuses is made",
        MANAGE,
        '            raise Unprotected("; ".join(problems))',
        "            pass",
        "test_a_failed_platform_group_join_leaves_the_direct_sns_attachment_as_it_was",
    ),
    ScriptDefect(
        "a refused step does not stop the later steps",
        MANAGE,
        '                results.append(StepResult(step, "refused", f"not run: {error}"))\n                stopped = True',
        '                results.append(StepResult(step, "refused", f"not run: {error}"))\n                stopped = False',
        "test_a_refused_step_stops_every_later_step",
    ),
    ScriptDefect(
        "an unconfirmed step does not stop the later steps",
        MANAGE,
        '                results.append(StepResult(step, "unconfirmed", str(error)))\n                stopped = True',
        '                results.append(StepResult(step, "unconfirmed", str(error)))\n                stopped = False',
        READ_FAILS_ONCE,
    ),
    ScriptDefect(
        "an apply reports success although the final snapshot differs",
        MANAGE,
        "    if differences or ended:",
        "    if False:",
        FINAL_READ,
    ),
    ScriptDefect(
        "the steps are reported as confirmed without the final snapshot",
        MANAGE,
        "    report_results(results, final is not None and not differences and not ended)",
        "    report_results(results, True)",
        FINAL_READ,
    ),
    ScriptDefect(
        "the final snapshot is not judged",
        MANAGE,
        "    ended = end_problems(names, plan, final) if final is not None and not failures else []",
        "    ended = []",
        FINAL_READ,
    ),
    ScriptDefect(
        "a plan that the judge refuses is printed",
        MANAGE,
        '        if problems:\n            raise RuntimeError(\n                "the plan would give a principal',
        '        if False:\n            raise RuntimeError(\n                "the plan would give a principal',
        RETIRED_DENY,
    ),
    ScriptDefect(
        "a snapshot has no limit",
        MANAGE,
        "        if len(seen) > MAX_SNAPSHOT_OBJECTS:",
        "        if False:",
        SNAPSHOT_LIMIT,
    ),
    ScriptDefect(
        "a finding does not name the Sid of its statement",
        MANAGE,
        'str(item.get("Sid") or "without a Sid")',
        '"without a Sid"',
        NO_RESOURCE_SHOWN,
    ),
    ScriptDefect(
        "a diagnostic shows the account of an ARN",
        MANAGE,
        "    return f\"{'AWS managed ' if parts[4] == 'aws' else ''}{parts[5]}\"",
        "    return value",
        NO_ACCOUNT_SHOWN,
    ),
    ScriptDefect(
        "a diagnostic shows the message of an AWS error",
        MANAGE,
        '    if isinstance(error, ClientError):\n        return f"ClientError: ',
        '    if False:\n        return f"ClientError: ',
        AWS_ERROR_CODE,
    ),
    ScriptDefect(
        "the command line shows the message of an error",
        MANAGE,
        "        parser.error(error_text(error))\n",
        "        parser.error(str(error))\n",
        FIRST_READ_ERROR,
    ),
    ScriptDefect(
        "the command line leaves an error of the AWS SDK unhandled",
        MANAGE,
        "RuntimeError, BotoCoreError, ClientError, OSError) as error:\n",
        "RuntimeError, ClientError, OSError) as error:\n",
        FIRST_READ_ERROR,
    ),
    ScriptDefect(
        "a diagnostic shows the message of an error of the AWS SDK",
        MANAGE,
        '        return f"{type(error).__name__} in the AWS SDK"\n',
        '        return f"{type(error).__name__}: {error}"\n',
        FIRST_READ_ERROR,
    ),
    ScriptDefect(
        "the Sid lookup keeps one document per policy",
        MANAGE,
        '    owners = [(name, entry["document"]) for state in states for name, entry in state[POLICIES].items() if wanted & policy_keys(entry)]\n',
        '    owners = list({name: (name, entry["document"]) for state in states for name, entry in state[POLICIES].items() if wanted & policy_keys(entry)}'
        ".values())\n",
        SID_LOOKUP,
    ),
    ScriptDefect(
        "a narrowed version keeps the rendered Allow statements",
        MANAGE,
        "(mode == DENY_ONLY or key not in both)",
        "(key not in statement_set(after))",
        INTERMEDIATE_PROPERTY,
    ),
    ScriptDefect(
        "a plan detaches and retires before it narrows",
        MANAGE,
        'return first + [step for step in steps if step.kind == "create_group"] + grants + removals + last',
        'return removals + first + [step for step in steps if step.kind == "create_group"] + grants + last',
        INTERMEDIATE_PROPERTY,
    ),
    ScriptDefect(
        "a write is not followed by a readback that must equal the expected state",
        MANAGE,
        "        differences = changes(expected, confirmed)\n        if differences:\n            raise Unconfirmed(",
        "        differences = changes(expected, confirmed)\n        if False:\n            raise Unconfirmed(",
        READBACK,
    ),
    ScriptDefect(
        "the versions of a policy are ordered by their creation time",
        MANAGE,
        "    return sorted(versions, key=version_number)\n",
        '    return sorted(versions, key=lambda version: (version["CreateDate"], version["VersionId"]))\n',
        TIED_PRUNE,
    ),
    ScriptDefect(
        "the alert-email wrapper refuses the attachment of the SNS policy to the platform group",
        "scripts/infrastructure/alert_email.py",
        "        or (attach is not None and attach.group(1) == config.platform_group)\n",
        "",
        CONTAINED_WRAPPER,
    ),
    ScriptDefect(
        "the merge is planned by the general builder",
        MANAGE,
        "    merge = bool(set(merged_policies(names)) & state[POLICIES].keys())\n",
        "    merge = False\n",
        MERGE_ORDER,
    ),
    ScriptDefect(
        "the merge is planned from a state that is not its recorded start",
        MANAGE,
        "        if differences:\n            raise RuntimeError(\n                f\"{', '.join(merged_policies(names))} are merged only",
        "        if False:\n            raise RuntimeError(\n                f\"{', '.join(merged_policies(names))} are merged only",
        MERGE_START,
    ),
    ScriptDefect(
        "the merge does not compare the default versions with its start",
        MANAGE,
        '        if entry["sha256"] != document_hash(expected[name]):\n',
        "        if False:\n",
        MERGE_WILDCARD,
    ),
    ScriptDefect(
        "the merge accepts a direct attachment to the project user",
        MANAGE,
        '    problems += [f"{name} is attached directly to the project user {names.user}" for name in sorted(user["direct"])]\n',
        "",
        MERGE_DIRECT,
    ),
    ScriptDefect(
        "the merge accepts a group that lacks a policy of the start",
        MANAGE,
        '        problems += [f"{name} is not attached to {group}" for name in sorted(policies - attached.keys())]\n',
        "",
        MERGE_DIRECT,
    ),
    ScriptDefect(
        "the merge accepts a group that holds a policy beyond the start",
        MANAGE,
        '        problems += [f"{name} is attached to {group}" for name in sorted(attached.keys() - policies)]\n',
        "",
        MERGE_START,
    ),
    ScriptDefect(
        "the merge accepts another member of a group",
        MANAGE,
        '        problems += [f"group {group} has the member {member}" for member in sorted(set(entry["members"]) - {names.user})]\n',
        "",
        MERGE_START,
    ),
    ScriptDefect(
        "the merge accepts a role that holds a project policy",
        MANAGE,
        '        problems += [f"{name} is attached to role {role}" for role in holders["roles"]]\n',
        "",
        MERGE_START,
    ),
    ScriptDefect(
        "the merge accepts a project policy as the boundary of a role",
        MANAGE,
        '        problems += [f"{name} is the permissions boundary of role {role}" for role in entry["boundaries"]["roles"]]\n',
        "",
        MERGE_START,
    ),
    ScriptDefect(
        "the merge accepts a policy that IAM lists as attached to the project user",
        MANAGE,
        '        problems += [f"{name} is attached to user {user}" for user in holders["users"]]\n',
        '        problems += [f"{name} is attached to user {user}" for user in holders["users"] if user != names.user]\n',
        MERGE_LISTINGS,
    ),
    ScriptDefect(
        "the merge accepts a policy that IAM does not list on its group",
        MANAGE,
        '        if home[name] not in holders["groups"]:\n',
        "        if False:\n",
        MERGE_LISTINGS,
    ),
    ScriptDefect(
        "the merge accepts a group that does not list the project user",
        MANAGE,
        '        if names.user not in entry["members"]:\n',
        "        if False:\n",
        MERGE_LISTINGS,
    ),
    ScriptDefect(
        "a failed write of the merge does not stop the run",
        MANAGE,
        '                results.append(StepResult(step, "failed", error_text(error)))\n                stopped = plan.merge\n',
        '                results.append(StepResult(step, "failed", error_text(error)))\n',
        MERGE_FAILED_WRITE,
    ),
    ScriptDefect(
        "a skipped step of the merge does not stop the run",
        MANAGE,
        '                results.append(StepResult(step, "skipped", f"not run: {error}"))\n                stopped = plan.merge\n',
        '                results.append(StepResult(step, "skipped", f"not run: {error}"))\n',
        MERGE_SKIPPED_STEP,
    ),
)


def test_environment(workspace: Path) -> dict[str, str]:
    """A small environment for the script tests: the Terraform binary and its own provider settings, and no AWS setting."""
    terraform = shutil.which("terraform")
    path = ":".join(["/usr/bin", "/bin", *([str(Path(terraform).parent)] if terraform else [])])
    settings = {name: os.environ[name] for name in ("TF_CLI_ARGS_init", "TF_PLUGIN_CACHE_DIR") if name in os.environ}
    return {"PATH": path, "HOME": str(workspace), "PYTHONDONTWRITEBYTECODE": "1", "AWS_EC2_METADATA_DISABLED": "true", **settings}


def run_tests(workspace: Path, test: str | Sequence[str] | None = None, timeout: float = DEFECT_SECONDS) -> tuple[int, str]:
    """Run the script tests in the workspace, or the named tests, and return the exit code and the output (124 and a deadline message past ``timeout``).

    The run leads a session of its own, also inside a launch, so at the deadline every process of the tests (Terraform and what it started) is stopped.
    """
    names = [test] if isinstance(test, str) else list(test or ())
    selected = [f"{TESTS}::{name}" for name in names] or [TESTS]
    with stop_record(workspace) as record:
        try:
            result = run_command(
                sys.executable,
                ["-m", "pytest", *selected, "-q", "-rfp", "--no-header", "-p", "no:cacheprovider"],
                cwd=workspace,
                env={**test_environment(workspace), **record.environment},
                timeout=timeout,
                own_session=True,
                pass_fds=record.pass_fds,
            )
        except ProcessGroupSurvived:
            raise
        except TimeoutExpired:
            require_confirmed_stop(None, record.path, "the script test run")
            return 124, f"the tests ran past their deadline of {timeout:g} s and were stopped"
        require_confirmed_stop(result.returncode, record.path, "the script test run")
    return result.returncode, result.stdout + result.stderr


def executed_tests(output: str) -> list[str]:
    """The IDs of the tests that the short summary of a run names as passed."""
    return sorted(set(PASSED_LINE.findall(output.rpartition("short test summary info")[2])))


def collected_tests(tests: Sequence[str] | None, home: Path) -> tuple[list[str], str]:
    """The IDs that a baseline must run: what pytest collects from the script test file of the repository, or from the named ``tests`` of it.

    Returns the IDs and no reason, or no ID and the reason that none could be collected.
    """
    selected = [f"{TESTS}::{name}" for name in tests or ()] or [TESTS]
    with stop_record(home) as record:
        try:
            result = run_command(
                sys.executable,
                ["-m", "pytest", *selected, "--collect-only", "-q", "--no-header", "-p", "no:cacheprovider"],
                cwd=REPO_ROOT,
                env={**test_environment(home), **record.environment},
                timeout=COLLECT_SECONDS,
                own_session=True,
                pass_fds=record.pass_fds,
            )
        except ProcessGroupSurvived:
            raise
        except TimeoutExpired:
            require_confirmed_stop(None, record.path, "the collection of the script tests")
            return [], f"the collection ran past its deadline of {COLLECT_SECONDS} s and was stopped"
        require_confirmed_stop(result.returncode, record.path, "the collection of the script tests")
    found = sorted(line for line in result.stdout.splitlines() if line.startswith(f"{TESTS}::"))
    if result.returncode != 0 or not found:
        return [], f"the collection exited with {result.returncode}: {summary_line(result.stdout + result.stderr)}"
    return found, ""


def build_baseline(baseline: Path) -> None:
    """Copy the scripts, the policy templates and the script tests into ``baseline``."""
    for relative in COPIED:
        (baseline / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / relative, baseline / relative)
    shutil.copytree(REPO_ROOT / "infra/iam", baseline / "infra/iam", ignore=shutil.ignore_patterns(*SKIPPED_FOLDERS, "tests", "scripts"), dirs_exist_ok=True)
    for name in FILES_READ_ABOVE_STACKS:
        if not (baseline / name).exists() and (REPO_ROOT / name).is_file():
            (baseline / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO_ROOT / name, baseline / name)


def summary_line(output: str) -> str:
    """The last line of a pytest run without its run time, so two runs of the same tests give the same line."""
    lines = output.strip().splitlines()
    return re.sub(r" in [0-9.]+s( \([0-9:]+\))?$", "", lines[-1]) if lines else ""


def run_defect(baseline: Path, workspace: Path, defect: ScriptDefect, deadline: float) -> dict[str, Any]:
    """Plant one defect in a fresh copy of the baseline and run its named test there."""
    shutil.copytree(baseline, workspace)
    target = workspace / defect.path
    text = target.read_text(encoding="utf-8")
    if text.count(defect.old) != 1:
        return {"defect": defect.name, "caught": False, "problem": "the planted text must occur once in the script"}
    target.write_text(text.replace(defect.old, defect.new), encoding="utf-8")
    code, output = run_tests(workspace, defect.test, deadline)
    failed = sorted(set(re.findall(r"^FAILED tests/test_iam_policy_scripts\.py::(\w+)", output, flags=re.MULTILINE)))
    row: dict[str, Any] = {"defect": defect.name, "expected_test": defect.test, "failed_tests": failed, "caught": True}
    if code == 124:
        row["problem"] = output
    elif code != 1:
        row["problem"] = f"the test run exited with {code}, not with the failure status 1 that a caught defect gives"
    elif failed != [defect.test]:
        row["problem"] = f"the failed tests are {failed}, not the named test alone"
    row["caught"] = caught_defect(defect, row)
    return row


def default_workers() -> int:
    """Half the processors, at least one: each defect runs one pytest process, and Terraform-backed tests start their own."""
    return max(1, (os.cpu_count() or 2) // 2)


def run_script_defects(
    scratch: Path,
    defects: Sequence[ScriptDefect] | None = None,
    workers: int = 1,
    deadline: float = DEFECT_SECONDS,
    baseline_tests: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Run the tests of the unchanged copy, then plant each of ``defects`` (every defect by default) in its own copy and name the tests that fail.

    The baseline is the whole script test file unless ``baseline_tests`` names the tests to run. ``workers`` defects run at once, each in its own workspace;
    the report lists them in the order of ``defects`` whatever the order they end in. A defect whose test runs past ``deadline`` seconds is stopped and
    reported as not caught. ``defect_seconds`` holds the run time of each defect in the same order.
    """
    case_shards.check_deadline(deadline)
    chosen = list(DEFECTS if defects is None else defects)
    baseline = scratch / "baseline"
    build_baseline(baseline)
    code, output = run_tests(baseline, list(baseline_tests or ()), BASELINE_SECONDS)
    summary, executed = summary_line(output), executed_tests(output)
    report: dict[str, Any] = {
        "baseline_passed": code == 0 and passing_summary(summary, executed),
        "baseline_summary": summary,
        "baseline_executed": executed,
    }
    indexes = {defect.name: index for index, defect in enumerate(DEFECTS)}

    def one(position: int) -> tuple[dict[str, Any], float]:
        defect = chosen[position]
        started = time.perf_counter()
        workspace = scratch / f"defect_{indexes.get(defect.name, len(DEFECTS) + position):03d}"
        return run_defect(baseline, workspace, defect, deadline), round(time.perf_counter() - started, 2)

    with LaunchPool(max_workers=max(1, workers)) as pool:
        results = list(pool.map(until_unconfirmed(one), range(len(chosen))))
    report["defects"] = [row for row, _ in results]
    report["defect_seconds"] = [seconds for _, seconds in results]
    return report


def inventory() -> list[str]:
    """The case names of the suite: the defect names in the order of ``DEFECTS``."""
    return [defect.name for defect in DEFECTS]


def passing_summary(summary: object, executed: object) -> bool:
    """Whether a pytest summary line counts as passed exactly the tests that ``executed`` names once each, and no failed, skipped or deselected one."""
    if not isinstance(summary, str) or not isinstance(executed, list) or not all(isinstance(item, str) for item in executed):
        return False
    found = PASSING_SUMMARY.fullmatch(summary)
    return found is not None and int(found[1]) == len(executed) == len(set(executed))


def baseline_ok(report: Mapping[str, Any]) -> bool:
    return report.get("baseline_passed") is True and passing_summary(report.get("baseline_summary"), report.get("baseline_executed"))


def baseline_selection_problem(executed: object, expected: Sequence[str]) -> str:
    """Name the tests that the recorded baseline left out or added, the first three of each."""
    ran = {item for item in executed if isinstance(item, str)} if isinstance(executed, list) else set()
    missing, extra = sorted(set(expected) - ran), sorted(ran - set(expected))
    counts = f"missing {len(missing)} ({missing[:3]}), unexpected {len(extra)} ({extra[:3]})"
    return f"the baseline did not run exactly the {len(expected)} selected tests of {TESTS}: {counts}"


def caught_defect(defect: ScriptDefect, result: object) -> bool:
    """The named test alone ran for this defect, so its failure must account for the verdict."""
    return (
        isinstance(result, dict)
        and result.get("defect") == defect.name
        and result.get("caught") is True
        and "problem" not in result
        and result.get("expected_test") == defect.test
        and result.get("failed_tests") == [defect.test]
    )


def run_shard(
    directory: Path,
    shard: str | None,
    workers: int,
    deadline: float,
    defects: Sequence[ScriptDefect] | None = None,
    baseline_tests: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Run every defect (or ``defects``), or those of one-based ``shard`` K/N, and write the report, and for a shard its manifest, under ``directory``.

    Each manifest row holds the defect row of the serial report, and the manifest holds the baseline that every shard must share.
    """
    target = directory / f"shard_{case_shards.parse_shard(shard)[0]}" if shard else directory
    if shard:
        case_shards.write_started(target, SUITE, shard)
    available = list(DEFECTS if defects is None else defects)
    names = [defect.name for defect in available]
    selected = case_shards.select(names, shard, case_shards.saved_costs(SUITE)) if shard else names
    by_name = {defect.name: defect for defect in available}
    with temporary_workspace("policy_script_defects_") as scratch:
        report = run_script_defects(scratch, [by_name[name] for name in selected], workers, deadline, baseline_tests)
    report.update(suite=SUITE, shard=shard or "all", workers=workers, deadline_seconds=deadline)
    target.mkdir(parents=True, exist_ok=True)
    rows = [
        {"case": name, "ok": baseline_ok(report) and caught_defect(by_name[name], row), "seconds": seconds, "result": row}
        for name, row, seconds in zip(selected, report["defects"], report["defect_seconds"], strict=True)
    ]
    if shard:
        baseline = {key: report[key] for key in ("baseline_passed", "baseline_summary", "baseline_executed")}
        report["manifest"] = case_shards.write_manifest(target, SUITE, shard, names, selected, rows, baseline)
    (target / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def combine(count: int, directory: Path, defects: Sequence[ScriptDefect] | None = None, baseline_tests: Sequence[str] | None = None) -> dict[str, Any]:
    """Combine the shard manifests: every shard passed with a passing baseline that the others share, every defect ran once, and the report is the serial one.

    ``report`` is what ``run_script_defects`` gives for the same defects: the baseline and the defect rows and seconds in inventory order. The baseline
    must have run the tests that pytest collects here for ``baseline_tests`` (the whole script test file by default). Until the attempt has its result,
    ``combined.json`` says fail.
    """
    case_shards.write_unfinished(directory, {"suite": SUITE, "shards": count})
    available = list(DEFECTS if defects is None else defects)
    names = [defect.name for defect in available]
    result = case_shards.collect(SUITE, names, count, directory, case_shards.saved_costs(SUITE))
    shared = result["shared"]
    if not baseline_ok(shared):
        result["problems"].append("the shards hold no passing baseline run of the script tests")
    executed = shared.get("baseline_executed")
    if isinstance(executed, list) and not all(isinstance(item, str) for item in executed):
        result["problems"].append("the baseline names a test ID that is not a string")
    expected, reason = collected_tests(baseline_tests, directory)
    if reason:
        result["problems"].append(f"the tests that the baseline must run are not known: {reason}")
    elif shared.get("baseline_executed") != expected:
        result["problems"].append(baseline_selection_problem(shared.get("baseline_executed"), expected))
    rows = result["cases"]
    if not result["problems"]:
        for defect, row in zip(available, rows, strict=True):
            if not caught_defect(defect, row.get("result")):
                result["problems"].append(f"{defect.name}: the result does not show that {defect.test} caught this defect")
    if not all(case_shards.valid_seconds(row.get("seconds")) for row in rows):
        result["problems"].append("a shard row holds missing or invalid seconds")
    elif all(isinstance(row.get("result"), dict) for row in rows):
        result["report"] = {
            "baseline_passed": shared.get("baseline_passed"),
            "baseline_summary": shared.get("baseline_summary"),
            "baseline_executed": shared.get("baseline_executed"),
            "defects": [row["result"] for row in rows],
            "defect_seconds": [row["seconds"] for row in rows],
        }
    else:
        result["problems"].append("a shard row holds no defect row")
    result["status"] = "fail" if result["problems"] else "pass"
    case_shards.write_combined(directory, result)
    return result


def passed(report: dict[str, Any]) -> bool:
    return baseline_ok(report) and all(row["caught"] for row in report["defects"]) and report.get("manifest", {}).get("status", "pass") == "pass"


def fail_early(argv: Sequence[str] | None) -> None:
    """Write the failed result of the run or the combine step that a command line names, before anything can refuse the line."""
    read = case_shards.known_arguments(argv, ("--directory", "--shard", "--count", "--workers", "--deadline"))
    if read is None or read[0].directory is None:
        return
    known, rest = read
    command = next((word for word in rest if word in ("run", "combine", "inventory")), None)
    if command == "combine":
        case_shards.write_unfinished(Path(known.directory), {"suite": SUITE, "shards": known.count})
    elif command == "run":
        case_shards.write_started_at(Path(known.directory), SUITE, known.shard)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the script defects (all, or one CI shard) or combine the shard manifests; exit 1 when a defect is not caught or a shard is wrong."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None, epilog=case_shards.RUN_HELP)
    parser.add_argument("command", choices=("run", "combine", "inventory"))
    parser.add_argument("--directory", type=Path, help="the folder of the report (run) or of the shard_<K> folders (combine)")
    parser.add_argument("--shard", action=Once, help="one-based K/N: run only the defects of this shard (run)")
    parser.add_argument("--count", type=int, help="the number of shards (combine)")
    parser.add_argument("--workers", type=int, default=default_workers(), help="defects run at once (run; default half the processors)")
    parser.add_argument("--deadline", type=float, default=DEFECT_SECONDS, help="seconds each defect's test may run (run)")
    fail_early(argv)
    args = parser.parse_args(argv)
    if args.command == "inventory":
        sys.stdout.write(json.dumps(inventory(), indent=2) + "\n")
        return 0
    if args.directory is None:
        parser.error(f"{args.command} requires --directory")
    try:
        if args.command == "combine":
            if args.count is None:
                parser.error("combine requires --count")
            result = combine(args.count, args.directory)
            sys.stdout.write(json.dumps({key: result[key] for key in ("suite", "shards", "status", "problems")}, indent=2) + "\n")
            return int(result["status"] != "pass")
        if args.workers < 1:
            parser.error("--workers must be at least 1")
        case_shards.check_deadline(args.deadline)
        report = run_shard(args.directory, args.shard, args.workers, args.deadline)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    caught = sum(row["caught"] for row in report["defects"])
    sys.stdout.write(f"policy script defects {report['shard']}: baseline_passed={report['baseline_passed']} caught={caught}/{len(report['defects'])}\n")
    for row in report["defects"]:
        if not row["caught"]:
            sys.stderr.write(f"planted script defect not caught: {row['defect']} {row.get('problem', '')}\n")
    return int(not passed(report))


if __name__ == "__main__":
    raise SystemExit(main())
