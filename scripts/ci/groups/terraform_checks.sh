#!/usr/bin/env bash
# The terraform_checks check group of scripts/run_ci.sh (the storage, iam, platform and alerts stacks, the validation of the secrets stack, the services proofs and the Redis cases; the jobs host-only proof and the replace order proofs are the terraform_replace_proofs group and the services and jobs stacks are the terraform_services_checks group, so the groups run side by side). The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

terraform_checks() {
  timed "terraform_checks: format" terraform fmt -check -recursive infra
  timed "terraform_checks: serving release cases" bash .github/scripts/serving_release_cases.sh
  timed "terraform_checks: serving services cases" bash .github/scripts/serving_services_cases.sh
  timed "terraform_checks: stage code cases" bash .github/scripts/stage_code_cases.sh
  timed "terraform_checks: workflow input cases" bash .github/scripts/workflow_input_cases.sh
  timed "terraform_checks: delivery cases" bash .github/scripts/delivery_cases.sh
  export TF_PLUGIN_CACHE_DIR="${TF_PLUGIN_CACHE_DIR:-$scratch/provider_cache}"
  mkdir -p "$TF_PLUGIN_CACHE_DIR"
  # Isolate tests from local credentials, deployment inputs and real Terraform state (this group runs in its own
  # subshell, so the other groups keep their environment).
  unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  unset AWS_WEB_IDENTITY_TOKEN_FILE AWS_ROLE_ARN AWS_CONTAINER_CREDENTIALS_FULL_URI AWS_CONTAINER_CREDENTIALS_RELATIVE_URI
  unset AWS_CONTAINER_AUTHORIZATION_TOKEN AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE
  export AWS_CONFIG_FILE="$scratch/empty_aws_config"
  export AWS_SHARED_CREDENTIALS_FILE="$scratch/empty_aws_credentials"
  export AWS_EC2_METADATA_DISABLED=true TF_IN_AUTOMATION=1 TF_INPUT=0
  touch "$AWS_CONFIG_FILE" "$AWS_SHARED_CREDENTIALS_FILE"
  # The stacks run one after the other: Terraform's provider cache is not safe for concurrent init.
  for stack in storage iam platform alerts; do
    source_dir="$repo_root/infra"
    if [[ "$stack" != "storage" ]]; then
      source_dir="$repo_root/infra/$stack"
    fi
    stack_root="$scratch/${stack//\//_}"
    test_dir="$stack_root/${source_dir#"$repo_root"/}"
    mkdir -p "$test_dir"
    # Every repository file that a stack or a stack test reads above its own folder. scripts.quality.run_container_mounts_e2e lists them from the stacks
    # and fails when one is missing here.
    for config_read_by_stacks in infra/iam/policies/healthcare_hai_prediction_sns_policy.json infra/kms_key_roles.json infra/services/images.json config/aws/iam_preparation.json config/lakehouse/bronze_tables.json config/lakehouse/bronze_leaving_scope.json config/lakehouse/aws_bronze_grants.json config/orchestration/ecs_broker_jobs.json config/orchestration/ecs_launch.json config/orchestration/direct_jobs.json config/orchestration/host_jobs.json config/lakehouse/athena_mirror.json config/lakehouse/person_policies.json data_contracts/lakehouse/gold_contract.json data_contracts/lakehouse/silver_publish.json data_contracts/lakehouse/features_publish.json config/metadata/ingestion/dbt.json config/metadata/ingestion/glue.json scripts/infrastructure/openmetadata_bootstrap.py scripts/infrastructure/openmetadata_bounded_run.sh scripts/infrastructure/openmetadata_ingest.py scripts/infrastructure/openmetadata_migrate.sh tests/fixtures/iam_boundary_names.json tests/fixtures/iam_role_families.json; do
      mkdir -p "$stack_root/$(dirname "$config_read_by_stacks")"
      cp "$repo_root/$config_read_by_stacks" "$stack_root/$config_read_by_stacks"
    done
    # Copy every file Git tracks in the stack folder (the nested iam stack left out of storage), so a new template folder is
    # always tested and local state, variable files and provider folders never are. The listing starts at the repository root
    # with the folder as a pathspec: inside a commit hook GIT_DIR is set, and git -C <folder> would then list the whole tree.
    prefix="${source_dir#"$repo_root"/}/"
    while IFS= read -r -d '' file; do
      relative="${file#"$prefix"}"
      if [[ "$stack" == "storage" && "$relative" == iam/* ]]; then
        continue
      fi
      mkdir -p "$test_dir/$(dirname "$relative")"
      cp "$repo_root/$file" "$test_dir/$relative"
    done < <(git -C "$repo_root" ls-files -z -- "$prefix")
    printf '\nChecking %s Terraform configuration\n' "$stack"
    timed "terraform_checks: $stack init" terraform -chdir="$test_dir" init -backend=false -input=false -lockfile=readonly -no-color
    timed "terraform_checks: $stack validate" terraform -chdir="$test_dir" validate -no-color
    timed "terraform_checks: $stack test" terraform -chdir="$test_dir" test -no-color
  done
  # The secrets stack is validated the same way, with the module that it calls from beside its own folder.
  while IFS= read -r -d '' file; do
    mkdir -p "$scratch/secrets/$(dirname "$file")"
    cp "$repo_root/$file" "$scratch/secrets/$file"
  done < <(git -C "$repo_root" ls-files -z -- infra/secrets/ infra/modules/secret_metadata/)
  secrets_dir="$scratch/secrets/infra/secrets"
  printf '\nChecking secrets Terraform configuration\n'
  timed "terraform_checks: secrets init" terraform -chdir="$secrets_dir" init -backend=false -input=false -lockfile=readonly -no-color
  timed "terraform_checks: secrets validate" terraform -chdir="$secrets_dir" validate -no-color
  timed "terraform_checks: secrets test" terraform -chdir="$secrets_dir" test -no-color
  # The services stack proofs run with the real AWS provider offline, from the provider cache and the committed lock file, and read no credential. They need the Terraform
  # binary of the job and a new output folder each: the release check on the definitions the stack really plans and the first apply that gives the serving
  # services their own execution role, which must leave the services on a revision the release check accepts.
  timed "terraform_checks: platform repository group cases" "$python_bin" -m scripts.infrastructure.run_platform_groups_e2e --output-directory "$e2e_output/platform_groups"
  timed "terraform_checks: serving release on the real definitions" "$python_bin" -m scripts.infrastructure.run_serving_release_real_e2e --output-directory "$e2e_output/serving_release_real"
  timed "terraform_checks: serving transition on the first apply" "$python_bin" -m scripts.infrastructure.run_serving_transition_e2e --output-directory "$e2e_output/serving_transition"
  timed "terraform_checks: state migration into the project bucket" "$python_bin" -m scripts.infrastructure.run_state_migration_e2e --out "$e2e_output/state_migration"
  # A change to the bronze writer's managed policies updates them in place and never replaces one: the real IAM stack is planned with the real AWS provider, offline, from the provider cache that the
  # iam stack init above filled and the committed lock file, against a synthetic applied state, and a planted description change must show the replacement.
  timed "terraform_checks: IAM upgrade plan" "$python_bin" -m scripts.infrastructure.run_iam_upgrade_plan_e2e --output-directory "$e2e_output/iam_upgrade_plan"
  # The Redis start script runs against a real redis-server: the machine's own in local CI, and the pinned package that .github/actions/setup installs on a hosted runner. A
  # missing server fails the case.
  timed "terraform_checks: redis acl cases" bash .github/scripts/redis_acl_cases.sh
  # The secrets root is initialized, validated and tested above and has no static scan yet: Checkov CKV_AWS_337 asks for a customer managed key on its parameters.
  static_failed=0
  for stack in storage iam platform alerts; do
    source_dir="$repo_root/infra"
    if [[ "$stack" != "storage" ]]; then
      source_dir="$repo_root/infra/$stack"
    fi
    if ! timed "terraform_checks: $stack static checks" "$python_bin" -m scripts.quality.static_checks --directory "$source_dir" --output-directory "$quality_output/$stack"; then
      static_failed=1
    fi
  done
  if [[ "$static_failed" != 0 ]]; then
    printf '\nTerraform static checks failed; review the retained quality evidence.\n' >&2
    return 1
  fi
}
