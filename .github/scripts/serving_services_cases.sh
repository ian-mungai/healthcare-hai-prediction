#!/usr/bin/env bash
# GitHub updates the model API and dashboard revisions. Terraform must preserve those releases and their services.
# Plan tests cannot inspect lifecycle rules, so these cases read main.tf directly.
# run_serving_transition_e2e.py checks the first switch to the dedicated execution role with a real plan.
# Run from the repository root.
set -euo pipefail

main="${SERVICES_MAIN:-infra/services/main.tf}"
host_boot="${HOST_BOOT:-infra/iam/host_boot.sh.tftpl}"
failures=0

check() {
  local label="$1"
  shift
  if "$@"; then
    echo "ok: $label"
  else
    echo "FAILED: $label" >&2
    failures=$((failures + 1))
  fi
}

# The text of one resource block: from its header to the first line that is a closing brace in column one.
block_of() {
  awk -v header="$1" '$0 == header {on = 1} on {print} on && $0 == "}" {exit}' "$main"
}
shared="$(block_of 'resource "aws_ecs_service" "service" {')"
serving="$(block_of 'resource "aws_ecs_service" "serving" {')"

has_resource() { [[ -n "$2" ]] && grep -q "$1" <<< "$2"; }
check "the shared service resource exists" has_resource 'resource "aws_ecs_service" "service"' "$shared"
check "the serving service resource exists" has_resource 'resource "aws_ecs_service" "serving"' "$serving"

only_serving_ignores_the_task_definition() {
  [[ -n "$serving" ]] && grep -Eqx ' {4}ignore_changes += \[task_definition\]' <<< "$serving" && [[ "$(grep -c 'ignore_changes' <<< "$serving")" -eq 1 ]]
}
check "the serving services ignore changes to their task definition, and only to it" only_serving_ignores_the_task_definition

# The serving services ignore their task definition, so two of its attributes replace a service once when the owner applies a change of them: the execution role
# (an older revision names the shared role and the shared Redis password) and the placement constraint (an older revision runs on any host). A trigger on the whole
# task definition would roll every release back, and one on another attribute would never fire.
replaced_by_the_role_or_the_constraint_only() {
  [[ -n "$serving" && "$(grep -c 'replace_triggered_by' <<< "$serving")" -eq 1 ]] &&
    grep -Eqx ' {4}replace_triggered_by += \[aws_ecs_task_definition\.service\[each\.key\]\.execution_role_arn, aws_ecs_task_definition\.service\[each\.key\]\.placement_constraints\]' <<< "$serving"
}
check "each serving service is replaced when the execution role or the placement constraint of its task definition changes, and by nothing else" replaced_by_the_role_or_the_constraint_only
serving_definitions_take_the_serving_role() {
  grep -q 'execution_role_arn *= contains(local.serving_keys, each.key) ? var.serving_execution_role_arn : var.execution_role_arn' "$main"
}
check "the task definitions of the serving services name the serving execution role, which the trigger watches" serving_definitions_take_the_serving_role
# The host stack writes the attribute and the services stack asks for it. When the two differ, no host can take the model API.
one_attribute_in_both_stacks() {
  local written asked
  written="$(sed -n 's/^ECS_INSTANCE_ATTRIBUTES=//p' "$host_boot" | jq -r 'to_entries | map("attribute:\(.key) == \(.value)") | join(",")' 2> /dev/null)"
  asked="$(sed -n 's/^ *expression *= "\(attribute:.*\)"$/\1/p' "$main")"
  [[ -n "$written" && "$written" == "$asked" ]]
}
check "the model API asks for the attribute that the host boot script writes" one_attribute_in_both_stacks
check "the shared services do not ignore changes: an owner apply still rolls them to Terraform's revision" test -n "$shared" -a -z "$(grep 'ignore_changes\|lifecycle' <<< "$shared" || true)"

# Whole for_each lines, so a changed operator or key expression fails: the shared resource leaves out the catalog and the serving services, the serving resource takes exactly the serving services.
serving_set_is_one_local() {
  grep -Fqx '  for_each = { for key, service in local.services : key => service if contains(local.serving_keys, key) }' <<< "$serving" &&
    grep -Fqx '  for_each = { for key, service in local.services : key => service if key != "openmetadata" && !contains(local.serving_keys, key) }' <<< "$shared"
}
check "the two resources split the services by the same local list" serving_set_is_one_local

# The serving resource must keep every argument the service had, or it replaces or changes the service.
arguments_of() { grep -E '^  [a-z_]+ += ' <<< "$1" | sed -E 's/^  ([a-z_]+) .*/\1/' | sort | tr '\n' ' '; }
same_arguments() { [[ -n "$shared" && -n "$serving" && "$(arguments_of "$shared")" == "$(arguments_of "$serving")" ]]; }
check "the serving resource sets the same arguments as the shared one" same_arguments
same_values() {
  local name
  for name in name cluster desired_count deployment_minimum_healthy_percent deployment_maximum_percent enable_ecs_managed_tags propagate_tags tags; do
    [[ -n "$shared" && "$(grep -E "^  $name += " <<< "$shared")" == "$(grep -E "^  $name += " <<< "$serving")" ]] || return 1
  done
}
check "the serving resource keeps the name, cluster, count, tag and deployment settings of the shared one" same_values
same_blocks() {
  [[ -n "$shared" && "$(grep -A3 'capacity_provider_strategy\|deployment_circuit_breaker' <<< "$shared")" == "$(grep -A3 'capacity_provider_strategy\|deployment_circuit_breaker' <<< "$serving")" ]]
}
check "the serving resource keeps the capacity provider strategy and the circuit breaker" same_blocks

# --- the proofs are in a gate ------------------------------------------------------------------------------------------------------------------------
# A test that no gate runs protects nothing. The terraform_checks group runs the release check on the real definitions, the transition proof and the Redis cases, and
# the group is selected by the paths of the files they depend on.
group=scripts/ci/groups/terraform_checks.sh
selectors=config/quality/ci_groups.json
runs_once() { [[ "$(grep -c -- "$1" "$group")" -eq 1 ]]; }
check "the terraform_checks group runs the release check on the real definitions" runs_once 'scripts.infrastructure.run_serving_release_real_e2e --output-directory'
check "the terraform_checks group runs the serving transition proof" runs_once 'scripts.infrastructure.run_serving_transition_e2e --output-directory'
check "the terraform_checks group runs the Redis ACL cases" runs_once 'bash .github/scripts/redis_acl_cases.sh'
selected() { jq -e --arg path "$1" '.groups.terraform_checks | any(. as $pattern | $path | test($pattern))' "$selectors" > /dev/null 2>&1; }
check "a change of the real definitions runner selects the group" selected scripts/infrastructure/run_serving_release_real_e2e.py
check "a change of the transition proof runner selects the group" selected scripts/infrastructure/run_serving_transition_e2e.py
check "a change of the serving release configuration selects the group" selected config/aws/serving_release.json
check "a change of the Redis ACL cases selects the group" selected .github/scripts/redis_acl_cases.sh
check "an unrelated runner does not select the group" test "$(selected scripts/infrastructure/run_policy_e2e.py && echo selected || echo not)" = not

# --- the proofs keep their reports, not their copies of the stack ----------------------------------------------------------------------------------------
# Each proof copies the stack with its provider binary (several hundred MB) for the first plan and for every planted defect. The copies of a passing run are
# removed and the plans, states and reports stay. The copy of a defect that no check caught, and every copy of a failing run, stay for diagnosis.
# The first case plants a real folder tree and calls the shared helper (scripts/infrastructure/proof_copies.py); the rest read that each runner uses it for every copy.
python_for_cases="${python_bin:-.venv/bin/python}"
retention_cases() {
  local work
  work="$(mktemp -d)"
  "$python_for_cases" - "$work" << 'PY'
import sys
from pathlib import Path

from scripts.infrastructure import proof_copies as proof

work = Path(sys.argv[1])


def plant(name: str) -> Path:
    copy = work / name
    (copy / ".terraform/providers").mkdir(parents=True)
    (copy / ".terraform/providers/provider_binary").write_bytes(b"x" * 4096)
    (copy / "main.tf").write_text("resource {}\n")
    return copy


caught, uncaught, base = plant("defect_0"), plant("defect_1"), plant("stack")
(work / "report.json").write_text("{}\n")
proof.discard_copy(caught, keep=False)
proof.discard_copy(uncaught, keep=True)
proof.discard_copy(base, keep=False)
checks = {
    "the copy of a caught defect is removed": not caught.exists(),
    "the copy of an uncaught defect stays for diagnosis": (uncaught / ".terraform/providers/provider_binary").is_file(),
    "the base copy of a passing run is removed": not base.exists(),
    "the report stays": (work / "report.json").is_file(),
}
failed = [name for name, ok in checks.items() if not ok]
sys.exit("; ".join(failed) if failed else 0)
PY
  local status=$?
  rm -rf "$work"
  return "$status"
}
check "a passing proof removes its copies of the stack and a failing proof keeps them" retention_cases
runner_discards() { [[ "$(grep -c "discard_copy(" "scripts/infrastructure/$1.py")" -ge "$2" ]]; }
check "the release check on the real definitions discards each defect copy and the base copy" runner_discards run_serving_release_real_e2e 2
check "the serving transition proof discards each defect copy and the base copy" runner_discards run_serving_transition_e2e 2

[[ $failures -eq 0 ]]
