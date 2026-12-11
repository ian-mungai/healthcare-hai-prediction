"""Defects planted in copies of the owner's IAM policy scripts and the script tests that must catch each one.

``run_script_defects`` copies the scripts, the policy templates and ``tests/test_iam_policy_scripts.py`` into a scratch workspace, records the passing
baseline, then applies one text change at a time and runs the tests there. A defect counts as caught when a named test fails.
"""

from __future__ import annotations

import re
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
COPIED = (
    "infra/iam/scripts/render_policy.py",
    "infra/iam/scripts/manage_policies.py",
    "scripts/process.py",
    "scripts/infrastructure/render_project_config.py",
    "scripts/infrastructure/secret_store.py",
    "infra/iam/variables.tf",
    "scripts/sdk_logs.py",
    "infra/iam/openmetadata.tf",
    "infra/iam/openmetadata_persistent.tf",
    "infra/iam/job_writer_variables.tf",
    "infra/iam/airflow_launch.tf",
    "tests/test_iam_policy_scripts.py",
    "tests/support.py",
    "pyproject.toml",
    "scripts/infrastructure/policy_evaluator.py",
    "scripts/infrastructure/alert_email.py",
    "scripts/infrastructure/render_platform_config.py",
    "scripts/infrastructure/capture_reader.py",
    "scripts/infrastructure/stack_settings.py",
)
MANAGE, RENDER = COPIED[1], COPIED[0]
SECRET_STORE, VARIABLES = COPIED[4], COPIED[5]
CONFIRMATION_CHECK = 'if arguments.action == "apply" and environment.get(CONFIRMATION_VARIABLE) != CONFIRMATION:'
CONFIRMATION_REFUSAL = 'raise ConfigurationError(f"Set {CONFIRMATION_VARIABLE}={CONFIRMATION} to apply; nothing was read or changed.")'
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

DEFAULT_READ = "test_a_default_version_that_switches_while_the_state_is_read_refuses_the_plan"
POLICY_APPEARS = "test_a_project_policy_that_appears_while_the_state_is_read_refuses_the_plan"
SID_MOVE = "test_a_moved_statement_under_another_sid_is_dropped_by_s3content_before_s3_gains_it"
RETIRED_OTHER_SID = "test_a_retired_policy_effect_that_the_groups_keep_under_another_sid_does_not_stop_its_retirement"
SPLIT_UNATTACHED = "test_a_split_s3_policy_reaches_nobody_new_while_s3content_is_not_attached"
SCOPED_FAMILY = "test_a_scoped_run_of_one_split_member_renders_the_other_member"
STALE_DENY = "test_a_scoped_run_refuses_while_a_stale_deny_in_an_unselected_policy_keeps_a_holders_selected_read_denied"
POLICY_FORM = "test_a_scoped_refusal_names_a_stale_boundary_in_the_form_that_policy_accepts"
TIED_PRUNE = "test_the_versions_a_plan_deletes_are_the_lowest_numbered_when_every_version_has_the_same_creation_time"
CONTAINED_WRAPPER = "test_the_alert_email_wrapper_saves_and_applies_every_contained_sns_plan"
WHOLE_READBACK = "test_the_final_read_of_a_scoped_apply_compares_the_whole_end_state"
DIGEST_SCOPE = "test_a_digest_of_a_full_plan_does_not_apply_a_scoped_plan_and_the_other_way"
LAYERS = "test_the_final_read_of_a_scoped_apply_compares_each_layer_of_every_principal"
FINAL_READ = "test_a_scoped_apply_that_finds_the_user_out_of_the_group_after_a_keep_only_plan_does_not_report_success"
DENY_OVER_ALLOW = "test_an_update_that_adds_a_deny_over_an_allow_of_a_split_part_is_refused_while_it_is_a_permissions_boundary"
BOUNDARY_USER = "test_a_user_that_uses_a_split_part_as_its_boundary_is_judged_like_a_role"
EXPORT_CHECKED = "test_export_reads_each_default_version_with_the_checked_reader"
READ_AFTER_WRITE = "test_a_failed_read_after_a_write_stops_the_run_and_a_failed_read_before_a_write_skips_the_step"
ANY_CHANGE = "test_a_change_after_the_new_plan_in_any_object_of_the_snapshot_stops_the_first_write"
ONE_SNAPSHOT = "test_a_write_is_preceded_by_one_complete_snapshot_and_followed_by_one"
ROLE_HOLDS_PART = "test_a_role_that_holds_the_s3_policy_without_s3content_is_refused_before_any_write"
MEMBER_OF_GROUP = "test_a_member_of_a_group_that_holds_only_s3content_would_lose_the_moved_grant"
BOUNDARY_APPEARS = "test_a_boundary_that_appears_during_the_apply_stops_the_s3_update"
FAILED_ATTACHMENT = "test_a_failed_attachment_of_s3content_leaves_the_s3_policy_unchanged_and_fails_the_run"
DIRECT_HOLDER = "test_a_failed_group_join_leaves_a_direct_holder_of_the_earlier_s3_policy_as_it_was"
READ_FAILS_ONCE = "test_a_read_that_fails_once_after_a_write_stops_every_later_step"
SNAPSHOT_LIMIT = "test_a_snapshot_that_reaches_more_objects_than_the_limit_stops_the_plan"
GROUP_MEMBER_LOSES = "test_a_member_of_a_group_that_holds_only_s3content_would_lose_the_moved_grant"
READ_BEFORE_EACH_WRITE = "test_a_membership_that_ends_during_the_read_after_a_write_stops_the_next_write"
NO_RESOURCE_SHOWN = "test_a_refusal_names_the_statement_and_never_the_resource_it_was_judged_on"
NO_ACCOUNT_SHOWN = "test_a_change_after_the_plan_is_named_by_its_field_without_the_arns_it_holds"
AWS_ERROR_CODE = "test_an_aws_error_is_named_by_its_code_without_the_arns_of_its_message"
FIRST_READ_ERROR = "test_a_read_that_fails_before_the_first_write_is_named_by_its_code_without_the_account"
OLDER_SID = "test_a_boundary_that_loses_an_older_statement_and_gains_a_deny_is_refused_with_both_statements_named"
INTERMEDIATE_PROPERTY = "test_every_intermediate_state_of_a_plan_allows_nothing_that_both_ends_refuse"
READBACK = "test_a_write_whose_readback_differs_stops_the_run_before_the_final_version"
# The line of principal_view that reads the held policies; held_by has the same line without the NO_VIEW return before it.
VIEW_HELD = 'entry = state[USERS if kind == "user" else ROLES].get(name)\n    if entry is None:\n        return NO_VIEW\n    held = held_policies(state, '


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
        "environment.get(CONFIRMATION_VARIABLE) != CONFIRMATION",
        'CONFIRMATION not in (environment.get(CONFIRMATION_VARIABLE) or "")',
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
        '"platform": ("autoscaling", "cloudwatch", "dlm", "ec2", "ecr", "ecs", "logs", "sns"),',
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
        '                (steps if holds_split_directly else deferred).append(Step("add_user", names.user, group))\n',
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
        "the renderer ignores the names it is given and reads the defaults",
        RENDER,
        "expand_names(document, names)",
        "expand_names(document, terraform_names())",
        NAME_SOURCE,
    ),
    ScriptDefect(
        "the read-only Airflow administrator password is also written",
        SECRET_STORE,
        "    managed = [value for name, value in defaults.items() if value.startswith(PREFIX) and name not in (*READ_ONLY_VARIABLES, *AWS_POLARIS_VARIABLES)]",
        "    managed = [value for name, value in defaults.items() if value.startswith(PREFIX)]",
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
        "if name in (*ROLE_VARIABLES, *AWS_POLARIS_VARIABLES) or value.startswith(PREFIX)]",
        "if value.startswith(PREFIX)]",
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
        "the split policy is attached without the proof",
        MANAGE,
        '    if step.kind in ("update_policy", "attach_policy"):\n        return [key',
        '    if step.kind == "update_policy":\n        return [key',
        DIRECT_HOLDER,
    ),
    ScriptDefect(
        "a role holding the key policy is not proven",
        MANAGE,
        ' + [("role", role) for role in holders["roles"]]\n',
        "\n",
        ROLE_HOLDS_PART,
    ),
    ScriptDefect(
        "a direct attachment is detached in the run that builds the group path",
        MANAGE,
        '"keep_attachment" if name in waiting else "detach_user"',
        '"detach_user"',
        "test_the_direct_attachments_of_the_split_policies_are_detached_only_by_a_later_apply",
    ),
    ScriptDefect(
        "the key policy steps come before the steps of its parts",
        MANAGE,
        "    if parts:\n        policies_and_groups(parts, after_key)\n"
        "    policies_and_groups([name for name in sorted(documents) if name not in parts], set())\n",
        "    policies_and_groups([name for name in sorted(documents) if name not in parts], set())\n"
        "    if parts:\n        policies_and_groups(parts, after_key)\n",
        "test_a_full_run_orders_the_split_parts_before_the_s3_update",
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
        "    state = read_state(iam, names)\n    plan_problems(names, state)\n",
        "    state = read_state(iam, names)\n"
        "    if selected is not None:\n"
        "        for entry in state[POLICIES].values():\n"
        '            entry["holders"]["roles"] = []\n'
        "    plan_problems(names, state)\n",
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
        "test_a_role_that_holds_s3content_only_as_a_boundary_is_refused",
    ),
    ScriptDefect(
        "the plan accepts the s3 policy as a permissions boundary",
        MANAGE,
        "    if bounded:\n",
        "    if False:\n",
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
        SID_MOVE,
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
        BOUNDARY_USER,
    ),
    ScriptDefect(
        "the snapshot leaves out the permissions boundary of a role",
        MANAGE,
        '            "inline": sorted(paged(iam, "list_role_policies", "PolicyNames", RoleName=role)),\n            "boundary": boundary_arn(found),',
        '            "inline": sorted(paged(iam, "list_role_policies", "PolicyNames", RoleName=role)),\n            "boundary": "",',
        DENY_OVER_ALLOW,
    ),
    ScriptDefect(
        "the snapshot does not follow the members of a group",
        MANAGE,
        '        return [(USERS, user) for user in entry["members"]]',
        "        return []",
        MEMBER_OF_GROUP,
    ),
    ScriptDefect(
        "the snapshot does not follow the roles that hold or are bounded by a policy",
        MANAGE,
        '            + [(ROLES, role) for role in [*holders["roles"], *bounded["roles"]]]',
        "            + []",
        EVERY_REFUSAL,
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
        "    limits = boundary_keys\n",
        "    limits = None\n",
        DENY_OVER_ALLOW,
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
        "a scoped run leaves out the other members of the split family",
        MANAGE,
        "    return frozenset(member for name in owned for member in split_family(names, name))",
        "    return frozenset(owned)",
        SCOPED_FAMILY,
    ),
    ScriptDefect(
        "a moved statement may be lost by a holder of one of the policies",
        MANAGE,
        "    return end, problems + (statement_problems([start, end], MOVED, only=moved) if moved else [])",
        "    return end, problems",
        EVERY_REFUSAL,
    ),
    ScriptDefect(
        "a plan may remove an allow of a boundary that is a part of the split",
        MANAGE,
        "    return statement_problems([start, end], KEEPS, boundary_only=family)",
        "    return []",
        DENY_OVER_ALLOW,
    ),
    ScriptDefect(
        "a holder of the key policy need not hold every part",
        MANAGE,
        '        lacking = [f"{kind} {principal}" for kind, principal in principals(live["holders"]) if not holds(state, kind, principal, part_name)]',
        "        lacking = []",
        ROLE_HOLDS_PART,
    ),
    ScriptDefect(
        "a view leaves out the groups of a user",
        MANAGE,
        '        for group in entry["groups"]:\n            if group in state[GROUPS]:',
        "        for group in []:\n            if group in state[GROUPS]:",
        GROUP_MEMBER_LOSES,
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
        EVERY_REFUSAL,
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
        BOUNDARY_APPEARS,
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
        FAILED_ATTACHMENT,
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
        '    if problems:\n        raise RuntimeError(\n            "the plan would give a principal',
        '    if False:\n        raise RuntimeError(\n            "the plan would give a principal',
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
        "a user joins a group before the policies of the group are attached",
        MANAGE,
        "    steps.extend(deferred)\n",
        "    steps[:0] = deferred\n",
        SPLIT_UNATTACHED,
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
        OLDER_SID,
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
        '        or (attach is not None and attach.group("group") == config.platform_group)\n',
        "",
        CONTAINED_WRAPPER,
    ),
)


def run_tests(workspace: Path) -> tuple[int, str]:
    """Run the script tests in the workspace and return the exit code and the output."""
    try:
        result = run_command(
            sys.executable,
            ["-m", "pytest", "tests/test_iam_policy_scripts.py", "-q", "-rf", "--no-header", "-p", "no:cacheprovider"],
            cwd=workspace,
            env={"PATH": "/usr/bin:/bin", "HOME": str(workspace), "PYTHONDONTWRITEBYTECODE": "1", "AWS_EC2_METADATA_DISABLED": "true"},
            timeout=240,
        )
    except TimeoutExpired:
        return 124, "timed out"
    return result.returncode, result.stdout + result.stderr


def run_script_defects(scratch: Path) -> dict[str, Any]:
    """Record the baseline, then plant each defect in a fresh copy and name the tests that fail."""
    baseline = scratch / "baseline"
    for relative in COPIED:
        (baseline / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / relative, baseline / relative)
    shutil.copytree(REPO_ROOT / "infra/iam/policies", baseline / "infra/iam/policies")
    shutil.copytree(REPO_ROOT / "infra/iam/owner_policies", baseline / "infra/iam/owner_policies")
    code, output = run_tests(baseline)
    report: dict[str, Any] = {"baseline_passed": code == 0, "baseline_summary": output.strip().splitlines()[-1] if output.strip() else "", "defects": []}
    for index, defect in enumerate(DEFECTS):
        workspace = scratch / f"defect_{index:02d}"
        shutil.copytree(baseline, workspace)
        target = workspace / defect.path
        text = target.read_text(encoding="utf-8")
        if text.count(defect.old) != 1:
            report["defects"].append({"defect": defect.name, "caught": False, "problem": "the planted text must occur once in the script"})
            continue
        target.write_text(text.replace(defect.old, defect.new), encoding="utf-8")
        code, output = run_tests(workspace)
        failed = sorted(set(re.findall(r"^FAILED tests/test_iam_policy_scripts\.py::(\w+)", output, flags=re.MULTILINE)))
        report["defects"].append({"defect": defect.name, "expected_test": defect.test, "failed_tests": failed, "caught": defect.test in failed})
    return report
