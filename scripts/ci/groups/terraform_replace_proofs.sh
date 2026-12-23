#!/usr/bin/env bash
# The terraform_replace_proofs check group of scripts/run_ci.sh: the jobs host-only proof, the jobs and services replace order proofs and the secret metadata E2E (only where SECRET_METADATA is unset: hosted CI sets it to sharded and runs the E2E in the secret_metadata shard jobs), split from terraform_checks so the groups run side by side (the same checks, each once). The dispatcher runs the group in its own shell process (run_group), which loads only
# scripts/quality/timing.sh (timed) and this file, and then calls the entry function. It gets python_bin, repo_root, scratch, quality_output, e2e_output and
# CI_TIMING_FILE from the dispatcher beside the exported environment. This file defines functions only: the guard scripts/quality/ci_group_files.py checks it.
# shellcheck disable=SC2154,SC2329

terraform_replace_proofs() {
  local secret_metadata="${SECRET_METADATA:-all}"
  if [[ "$secret_metadata" != "all" && "$secret_metadata" != "sharded" ]]; then
    printf 'SECRET_METADATA must be all (the default, the whole secret metadata E2E here) or sharded (the hosted shard jobs run it), not %s\n' "$secret_metadata" >&2
    return 2
  fi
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
  # Every task definition of the jobs plan, child modules included, is an EC2 bridge task, and a task definition planted through each way of writing one is caught.
  timed "terraform_replace_proofs: jobs host-only proof" "$python_bin" -m scripts.infrastructure.run_jobs_host_only_e2e --out "$e2e_output/jobs_host_only"
  # A jobs apply that replaces a task definition registers the new revision before it retires the old one: the plan of a replacement of every host and publisher definition
  # creates first, and the old revision stays registered (skip_destroy), so a registration that ECS refuses keeps the old definition.
  timed "terraform_replace_proofs: jobs replace order proof" "$python_bin" -m scripts.infrastructure.run_jobs_replace_order_e2e --out "$e2e_output/jobs_replace_order"
  # A services apply that replaces a task definition registers the new revision before it retires the old one: the plan of a replacement of all twelve service and four one-shot definitions
  # creates first, the old revision stays registered (skip_destroy), and every fixed service updates to the new revision, so a registration that ECS refuses keeps the old definition.
  timed "terraform_replace_proofs: services replace order proof" "$python_bin" -m scripts.infrastructure.run_services_replace_order_e2e --out "$e2e_output/services_replace_order"
  if [[ "$secret_metadata" == "sharded" ]]; then
    printf 'terraform_replace_proofs: the secret_metadata shard jobs and their combining job run the secret metadata E2E\n'
    return 0
  fi
  # The secret metadata root and its wrapper against a loopback stand-in of Parameter Store, with the pinned AWS provider from the provider cache that the proofs above filled.
  timed "terraform_replace_proofs: secret metadata E2E" "$python_bin" -m scripts.infrastructure.run_secret_metadata_e2e --out "$e2e_output/secret_metadata" --plugin-dir "$TF_PLUGIN_CACHE_DIR"
}
