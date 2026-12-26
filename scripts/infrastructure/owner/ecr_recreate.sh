#!/usr/bin/env bash
# Service encryption, Amazon ECR: move every image repository to the project key. ECR cannot change the encryption of a repository, so each one is deleted and created again.
#
# Nothing in this script has run against AWS. Run it when the stage services-named or a later one is recorded (docs/terraform_state_migration.md, Service encryption). Docker must run and use the
# containerd image store. The script stops new work and the host, copies every image out of ECR into plans/ecr_kms/copies and proves each copy offline. It then moves postgres alone,
# pushes it, pulls it back and moves the others. It ends with a running host on the recorded digests. Every command uses the project profile.
# The only deletion it runs is aws ecr delete-repository, one repository at a time, each after the check of its copy and after you typed the confirmation. The saved platform plans must
# create aws_ecr_repository.image and aws_ecr_lifecycle_policy.image and destroy nothing: read the change lines before you type a confirmation.
# When the script stops, run it again the same way: each step reads what is already done and skips it. When ECR stores another digest for an image, the script stops and prints the
# command that records it. Run that command, then run the script again: it then applies the jobs and the services with the new digest.
# Keep the copies until the live run passed. The way back is scripts/infrastructure/owner/ecr_recreate_rollback.sh.
set -euo pipefail
trap 'echo "Stopped at line $LINENO. Read the output above, fix the cause and run the script again: every step changes nothing it already changed." >&2' ERR
cd "$(dirname "$0")/../../.."

confirm() {
  local sum
  sum="$(shasum -a 256 "$2" | cut -d' ' -f1)" || return 1
  [ "${#sum}" -eq 64 ] || { echo "The saved plan was not approved: it has no SHA-256." >&2; exit 1; }
  printf '%s Type "apply %s" to continue: ' "$1" "${sum:0:12}"
  read -r CONFIRMATION
  [ "$CONFIRMATION" = "apply ${sum:0:12}" ] || { echo "Not applied." >&2; exit 1; }
  [ "$(shasum -a 256 "$2" | cut -d' ' -f1)" = "$sum" ] || { echo "The saved plan file changed after it was checked. Nothing was applied." >&2; exit 1; }
}

confirm_deletion() {
  printf '%s Type "%s" to continue: ' "$1" "$2"
  read -r CONFIRMATION
  [ "$CONFIRMATION" = "$2" ] || { echo "Not deleted." >&2; exit 1; }
}

show_changes() {
  grep -E '^  # |^Plan:|^No changes' "$1" || true
}

read_state() {
  .venv/bin/python -m scripts.infrastructure.services_apply status > "$WORK/status.txt" || return 1
  HOLD="$(sed -n 's/^launch hold: //p' "$WORK/status.txt")"
  LOCK="$(sed -n 's/^apply lock: //p' "$WORK/status.txt")"
}

read_keyed() {
  local name answer
  : > "$WORK/left.txt"
  while IFS= read -r name; do
    if answer="$(aws ecr describe-repositories --registry-id "$ACCOUNT" --repository-names "$name" --query "$ENCRYPTION_QUERY" --output text --profile "$PROJECT_PROFILE" --region "$REGION" 2> "$WORK/ecr_error.txt" < /dev/null)"; then
      :
    elif grep -q RepositoryNotFoundException "$WORK/ecr_error.txt"; then
      answer=absent
    else
      cat "$WORK/ecr_error.txt" >&2
      return 1
    fi
    if [ "$answer" != "KMS $DATA_KEY_ARN" ]; then echo "$name" >> "$WORK/left.txt"; fi
  done < "$WORK/repositories.txt"
}

digests_present() {
  local name status=0 images=()
  while IFS= read -r name; do images+=("$name"); done < "$WORK/images.txt"
  .venv/bin/python -m scripts.infrastructure.image_digest_check --repository-urls "$WORK/joined_urls.json" --profile "$PROJECT_PROFILE" --region "$REGION" --only "${images[@]}" > "$WORK/digest_check.txt" 2> "$WORK/digest_error.txt" || status=$?
  if [ "$status" -eq 0 ]; then return 0; fi
  if [ "$status" -eq 1 ] && grep -q ': missing$' "$WORK/digest_check.txt"; then return 1; fi
  cat "$WORK/digest_check.txt" "$WORK/digest_error.txt" >&2
  echo "The recorded digests could not be checked for every image (exit $status). Read the output above, then run the script again." >&2
  exit 1
}

wait_for_host() {
  local attempt
  for attempt in $(seq 1 40); do
    .venv/bin/python -m scripts.infrastructure.host_session status > "$WORK/host.json" || return 1
    if grep -q '"active_container_instances": 1' "$WORK/host.json"; then return 0; fi
    echo "Waiting for the host to join the cluster ($attempt of 40)."
    sleep 15
  done
  echo "The host did not join the cluster within 10 minutes." >&2
  return 1
}

# Step 0: the settings and what is already done. A sign-in to another account, a held apply lock, the hold of another change or a failed read stops the script before any change.
WORK="$PWD/plans/ecr_kms"
COPIES="plans/ecr_kms/copies"
INPUTS="infra/platform/deployment.auto.tfvars.json"
REASON="ECR repositories move to the project key"
ENCRYPTION_QUERY="repositories[0].encryptionConfiguration | [encryptionType || '', kmsKey || ''] | join(' ', @)"
HOLD=""
LOCK=""
COMMON=()
mkdir -p "$WORK"
PROJECT_PROFILE="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_profile)"
REGION="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_region)"
PROJECT="$(.venv/bin/python -m scripts.infrastructure.project_setting project_name)"
ENVIRONMENT="$(.venv/bin/python -m scripts.infrastructure.project_setting environment)"
DATA_KEY_ARN="$(terraform -chdir=infra output -raw data_key_arn)"
grep -Eq '^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f-]{36}$' <<< "$DATA_KEY_ARN" || { echo "The storage stack names no data key (output data_key_arn)." >&2; exit 1; }
GROUP="${PROJECT}_host_${ENVIRONMENT}"
CANARY="${PROJECT}_postgres_${ENVIRONMENT}"
.venv/bin/python -m scripts.infrastructure.render_platform_config --stack platform
terraform -chdir=infra/platform output -json ecr_repository_urls > "$WORK/output_urls.json"
.venv/bin/python -m scripts.infrastructure.push_images urls --saved "$WORK/urls.json" --current "$WORK/output_urls.json" --platform-inputs "$INPUTS" > "$WORK/joined_urls.json"
ACCOUNT="$(grep -oE '[0-9]{12}\.dkr\.ecr\.' "$WORK/joined_urls.json" | cut -d. -f1 | LC_ALL=C sort -u)"
CALLER="$(aws sts get-caller-identity --query Account --output text --profile "$PROJECT_PROFILE" --region "$REGION")"
if [ "$CALLER" != "$ACCOUNT" ]; then
  echo "The project profile signs in to the account $CALLER, but the repositories are in $ACCOUNT. Nothing was changed." >&2
  exit 1
fi
read_state
OURS=false
if [[ "$HOLD" == *"\"reason\": \"$REASON\""* ]]; then OURS=true; fi
if [ "$LOCK" != None ]; then
  echo "A services apply holds the apply lock ($LOCK). Make the services stable, then run scripts/infrastructure/owner/code_checkout_resolve_apply_lock.sh. Nothing was changed." >&2
  exit 1
fi
if [ "$OURS" = false ] && [ "$HOLD" != clear ] && [ "$HOLD" != None ]; then
  echo "Another change holds the launches: $HOLD. Finish it first. Nothing was changed." >&2
  echo "When it is the way back of this move, finish it with: bash scripts/infrastructure/owner/ecr_recreate_rollback.sh" >&2
  exit 1
fi
cp infra/services/images.auto.tfvars.json "$WORK/expected_digests.json"
COMMON+=(--repository-urls "$WORK/joined_urls.json" --expected-digests "$WORK/expected_digests.json" --profile "$PROJECT_PROFILE" --region "$REGION")
.venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --platform-inputs "$INPUTS" --kms-key-arn "$DATA_KEY_ARN" --dry-run > "$WORK/inventory.json"
sed -n 's/^ *"image": "\(.*\)",$/\1/p' "$WORK/inventory.json" > "$WORK/images.txt"
sed -n 's/^ *"repository": "\(.*\)",$/\1/p' "$WORK/inventory.json" | LC_ALL=C sort > "$WORK/repositories.txt"
[ -s "$WORK/images.txt" ] || { echo "The inventory lists no image." >&2; exit 1; }
read_keyed
PRESENT=false
if digests_present; then PRESENT=true; fi
MOVED=false
if [ ! -s "$WORK/left.txt" ]; then MOVED="$PRESENT"; fi
printf 'project profile %s, region %s, images %s, repositories not on the key %s, all moved and pushed: %s\n' "$PROJECT_PROFILE" "$REGION" "$(grep -c . "$WORK/images.txt")" "$(grep -c . "$WORK/left.txt" || true)" "$MOVED"
if [ "$MOVED" = true ] && [ "$OURS" = false ] && [ ! -e "$WORK/refresh_pending" ]; then
  echo "Every repository is on the project key and holds its recorded digest: nothing to do."
  exit 0
fi

# Step 1: save the repository URLs, because an apply that stops halfway drops the URL of each deleted repository from the output. Keep the digests of the start of the move for the way
# back and hold new launches, so that no job starts while images are missing.
cp "$WORK/joined_urls.json" "$WORK/urls.json.part"
mv "$WORK/urls.json.part" "$WORK/urls.json"
[ -s "$WORK/first_digests.json" ] || cp "$WORK/expected_digests.json" "$WORK/first_digests.json"
if [ "$MOVED" = false ] && [ "$OURS" = false ]; then
  .venv/bin/python -m scripts.infrastructure.services_apply hold --reason "$REASON"
fi

# Step 2: stop the host. host_session stop refuses while a job task runs and takes the final database dump first. The step is skipped when the host is off.
HOST="$(aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$GROUP" --query 'AutoScalingGroups[0].[DesiredCapacity, Instances[0].InstanceId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION")"
if [ "$MOVED" = false ] && [[ ! "$HOST" =~ ^0[[:space:]]+None$ ]]; then
  .venv/bin/python -m scripts.infrastructure.host_session stop
fi

# Step 3: copy every image out of ECR by its recorded digest and prove every copy offline. A built image has no other copy, so nothing is deleted before all copies are whole. Compare
# the printed sizes with the free space. A digest that you recorded on the way gets its own copy beside the first one, also when every repository is moved.
if [ "$MOVED" = false ] || ! cmp -s "$WORK/first_digests.json" "$WORK/expected_digests.json"; then
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --platform-inputs "$INPUTS" --phase preserve --copy-dir "$COPIES" > "$WORK/preserve.sh"
  sh "$WORK/preserve.sh"
  .venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir "$COPIES" --expected-digests "$WORK/expected_digests.json"
fi

# Step 4: move postgres alone: delete its repository, create it on the key, push the copy and pull it back from ECR.
if [ "$MOVED" = false ]; then
  if grep -Fxq "$CANARY" "$WORK/left.txt"; then
    confirm_deletion "Delete the repository $CANARY, whose copy is proven?" "delete postgres"
  fi
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --platform-inputs "$INPUTS" --kms-key-arn "$DATA_KEY_ARN" --phase delete --copy-dir "$COPIES" --only postgres > "$WORK/delete_canary.sh"
  sh "$WORK/delete_canary.sh"
  bash scripts/infrastructure/terraform.sh --platform --data-key-service registry plan -no-color -target='aws_ecr_repository.image["postgres"]' -target='aws_ecr_lifecycle_policy.image["postgres"]' -out "$WORK/canary.tfplan" > "$WORK/canary_plan.txt"
  show_changes "$WORK/canary_plan.txt"
  terraform -chdir=infra/platform show -json "$WORK/canary.tfplan" > "$WORK/canary.plan.json"
  if ! grep -q '^No changes' "$WORK/canary_plan.txt"; then
    confirm "Create the postgres repository with the plan above?" "$WORK/canary.tfplan"
    bash scripts/infrastructure/terraform.sh --platform --data-key-service registry apply "$WORK/canary.tfplan" > "$WORK/canary_apply.txt"
    grep -E 'Apply complete|Error' "$WORK/canary_apply.txt"
  fi
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --terraform-plan "$WORK/canary.plan.json" --kms-key-arn "$DATA_KEY_ARN" --copy-dir "$COPIES" --only postgres > "$WORK/push_canary.sh"
  sh "$WORK/push_canary.sh"
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --platform-inputs "$INPUTS" --phase pull --only postgres > "$WORK/pull_canary.sh"
  sh "$WORK/pull_canary.sh"
fi

# Step 5: delete the other repositories, each after the check of its copy. A repository that is on the key or gone is skipped.
if [ "$MOVED" = false ]; then
  if grep -Fxvq "$CANARY" "$WORK/left.txt"; then
    confirm_deletion "Delete every other repository that is not on the key? Each copy is checked again first." "delete the rest"
  fi
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --platform-inputs "$INPUTS" --kms-key-arn "$DATA_KEY_ARN" --phase delete --copy-dir "$COPIES" > "$WORK/delete_rest.sh"
  sh "$WORK/delete_rest.sh"
fi

# Step 6: create them on the key and push every image that ECR does not hold. Another digest than the recorded one stops here with the command that records it.
if [ "$MOVED" = false ]; then
  bash scripts/infrastructure/terraform.sh --platform --data-key-service registry plan -no-color -out "$WORK/platform.tfplan" > "$WORK/platform_plan.txt"
  show_changes "$WORK/platform_plan.txt"
  terraform -chdir=infra/platform show -json "$WORK/platform.tfplan" > "$WORK/platform.plan.json"
  if ! grep -q '^No changes' "$WORK/platform_plan.txt"; then
    confirm "Create the repositories with the plan above?" "$WORK/platform.tfplan"
    bash scripts/infrastructure/terraform.sh --platform --data-key-service registry apply "$WORK/platform.tfplan" > "$WORK/platform_apply.txt"
    grep -E 'Apply complete|Error' "$WORK/platform_apply.txt"
  fi
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --terraform-plan "$WORK/platform.plan.json" --kms-key-arn "$DATA_KEY_ARN" --copy-dir "$COPIES" > "$WORK/push_rest.sh"
  sh "$WORK/push_rest.sh"
fi

# Step 7: check that every repository is on the key and that ECR holds every recorded digest.
read_keyed
[ ! -s "$WORK/left.txt" ] || { echo "These repositories are not on the project key:" >&2; cat "$WORK/left.txt" >&2; exit 1; }
digests_present || { cat "$WORK/digest_check.txt" "$WORK/digest_error.txt" >&2; exit 1; }
cat "$WORK/digest_check.txt"

# Step 8: start the host. Only a plan reads which digests the task definitions name, so both plans always run. The jobs come first, then the host, then the services: a services apply waits
# for stable services, so it needs a running host. It takes the apply lock and clears the hold itself. The refresh prepares the host and redeploys every service.
bash scripts/infrastructure/terraform.sh --jobs plan -no-color -out "$WORK/jobs.tfplan" > "$WORK/jobs_plan.txt"
show_changes "$WORK/jobs_plan.txt"
if ! grep -q '^No changes' "$WORK/jobs_plan.txt"; then
  confirm "Apply the jobs plan above?" "$WORK/jobs.tfplan"
  bash scripts/infrastructure/terraform.sh --jobs apply "$WORK/jobs.tfplan"
fi
bash scripts/infrastructure/terraform.sh --services plan -no-color -out "$WORK/services.tfplan" > "$WORK/services_plan.txt"
show_changes "$WORK/services_plan.txt"
if grep -q '^No changes' "$WORK/services_plan.txt" && [ ! -e "$WORK/refresh_pending" ]; then
  .venv/bin/python -m scripts.infrastructure.host_session start
else
  if ! grep -q '^No changes' "$WORK/services_plan.txt"; then
    confirm "Start the host and apply the services plan above?" "$WORK/services.tfplan"
  fi
  if [[ "$HOST" =~ ^0[[:space:]]+None$ ]] || [ "$MOVED" = false ]; then
    aws autoscaling set-desired-capacity --auto-scaling-group-name "$GROUP" --desired-capacity 1 --profile "$PROJECT_PROFILE" --region "$REGION"
  fi
  wait_for_host
  touch "$WORK/refresh_pending"
  if ! grep -q '^No changes' "$WORK/services_plan.txt"; then
    bash scripts/infrastructure/terraform.sh --services apply "$WORK/services.tfplan"
  fi
  .venv/bin/python -m scripts.infrastructure.host_session refresh
fi
rm -f "$WORK/refresh_pending"

# Step 9: clear the hold after you checked that every service is stable. The step is skipped when the services apply cleared it.
read_state
if [[ "$HOLD" == *"\"reason\": \"$REASON\""* ]]; then
  printf 'What you checked: '
  read -r RESOLVE_STATEMENT
  .venv/bin/python -m scripts.infrastructure.services_apply resolve --statement "$RESOLVE_STATEMENT"
fi
echo "Every repository is on the project key. Keep $COPIES until the live run passed, then remove the folder."
