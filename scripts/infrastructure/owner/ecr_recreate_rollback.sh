#!/usr/bin/env bash
# Service encryption, Amazon ECR: go back from ecr_recreate.sh to image repositories with the default encryption (AES256) and to the digests recorded when the move began.
#
# Nothing in this script has run against AWS. Run it when a pull or a service start fails because of the key, or to give up a move that stopped halfway. It needs the copies in
# plans/ecr_kms/copies, which the move proved before its first deletion, so it needs no pull from a repository on the key. Docker must run and use the containerd image store. Every
# command uses the project profile. The script holds new launches, stops the host, deletes only the repositories that are on a key, creates what is missing without one and pushes the
# copies. Then it applies the jobs and the services when their task definitions name another digest and starts the host.
# The only deletion it runs is aws ecr delete-repository, one repository at a time, each after the check of its copy and after you typed the confirmation. The saved platform plan must
# create aws_ecr_repository.image and aws_ecr_lifecycle_policy.image and destroy nothing: read the change lines before you type a confirmation.
# When newer digests are recorded than at the start of the move, the script shows them and asks before it puts the first ones back.
# When the script stops, run it again the same way: each step reads what is already done and skips it. When ECR stores another digest for an image, the script stops and prints the
# command that records it. Run that command, then run the script again. While a new digest is not applied yet, a service that names another digest fails to pull and tries again.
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

is_ours() {
  case "$HOLD" in
    *"\"reason\": \"$REASON\""* | *"\"reason\": \"$MOVE_REASON\""*) return 0 ;;
    *'"state": "held"'*'"reason": "terraform.sh --services apply services.tfplan"'* | *'"state": "held"'*'"reason": "terraform.sh --services apply rollback_services.tfplan"'*)
      [ -e "$WORK/refresh_pending" ] ;;
    *) return 1 ;;
  esac
}

digest_lines() {
  grep -oE '"[a-z0-9_]+": *"sha256:[0-9a-f]{64}"' "$1" | tr -d '" ' | LC_ALL=C sort
}

read_keyed() {
  local name answer
  : > "$WORK/keyed.txt"
  while IFS= read -r name; do
    if answer="$(aws ecr describe-repositories --registry-id "$ACCOUNT" --repository-names "$name" --query "$ENCRYPTION_QUERY" --output text --profile "$PROJECT_PROFILE" --region "$REGION" 2> "$WORK/ecr_error.txt" < /dev/null)"; then
      :
    elif grep -q RepositoryNotFoundException "$WORK/ecr_error.txt"; then
      answer=absent
    else
      cat "$WORK/ecr_error.txt" >&2
      return 1
    fi
    case "$answer" in
      "KMS arn:aws:kms:"*) echo "$name" >> "$WORK/keyed.txt" ;;
      absent | AES256*) ;;
      *) echo "The repository $name has the unknown encryption $answer." >&2; return 1 ;;
    esac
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

# Step 0: the settings and what is already true. A sign-in to another account, a held apply lock, the hold of another change or a failed read stops the script before any change.
# The digests to go back to are the ones of the start of the move, or the recorded ones when the script already put those back.
WORK="$PWD/plans/ecr_kms"
COPIES="plans/ecr_kms/copies"
INPUTS="infra/platform/deployment.auto.tfvars.json"
RECORD="infra/services/images.auto.tfvars.json"
REASON="ECR repositories go back to AES256"
MOVE_REASON="ECR repositories move to the project key"
ENCRYPTION_QUERY="repositories[0].encryptionConfiguration | [encryptionType || '', kmsKey || ''] | join(' ', @)"
HOLD=""
LOCK=""
COMMON=()
DROP=()
mkdir -p "$WORK"
PROJECT_PROFILE="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_profile)"
REGION="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_region)"
PROJECT="$(.venv/bin/python -m scripts.infrastructure.project_setting project_name)"
ENVIRONMENT="$(.venv/bin/python -m scripts.infrastructure.project_setting environment)"
GROUP="${PROJECT}_host_${ENVIRONMENT}"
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
if [ "$LOCK" != None ]; then
  echo "A services apply holds the apply lock ($LOCK). Nothing was changed. When the services are stable, run scripts/infrastructure/owner/code_checkout_resolve_apply_lock.sh." >&2
  echo "When they cannot get stable because their images cannot be pulled, first make sure that no services apply runs any more on any machine. Then delete the lock and run this script again:" >&2
  echo "aws ssm delete-parameter --name /${PROJECT}/services_apply_lock --profile $PROJECT_PROFILE --region $REGION" >&2
  exit 1
fi
OURS=false
if is_ours; then OURS=true; fi
if [ "$OURS" = false ] && [ "$HOLD" != clear ] && [ "$HOLD" != None ]; then
  echo "Another change holds the launches: $HOLD. Finish it first. Nothing was changed." >&2
  exit 1
fi
RESTORE=false
if [ -s "$WORK/first_digests.json" ]; then
  RESTORE=true
  cp "$WORK/first_digests.json" "$WORK/expected_digests.json"
else
  cp "$RECORD" "$WORK/expected_digests.json"
fi
COMMON+=(--repository-urls "$WORK/joined_urls.json" --expected-digests "$WORK/expected_digests.json" --profile "$PROJECT_PROFILE" --region "$REGION" --platform-inputs "$INPUTS")
if ! .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --dry-run > "$WORK/inventory.json"; then
  echo "The image inventory could not be made. Nothing was changed. Read the lines above, fix the cause and run this script again." >&2
  if [ "$RESTORE" = true ]; then
    echo "When they name an image whose digest from the start of the move is missing or no longer fits the image list, go back with the digests recorded now: put the first record aside, then run this script again:" >&2
    echo "mv plans/ecr_kms/first_digests.json plans/ecr_kms/old_first_digests.json" >&2
  fi
  exit 1
fi
sed -n 's/^ *"image": "\(.*\)",$/\1/p' "$WORK/inventory.json" > "$WORK/images.txt"
sed -n 's/^ *"repository": "\(.*\)",$/\1/p' "$WORK/inventory.json" | LC_ALL=C sort > "$WORK/repositories.txt"
[ -s "$WORK/images.txt" ] || { echo "The inventory lists no image." >&2; exit 1; }
read_keyed
PRESENT=false
if digests_present; then PRESENT=true; fi
BACK=false
if [ "$RESTORE" = false ] && [ ! -s "$WORK/keyed.txt" ]; then BACK="$PRESENT"; fi
printf 'project profile %s, region %s, images %s, repositories on a key %s, all back and pushed: %s\n' "$PROJECT_PROFILE" "$REGION" "$(grep -c . "$WORK/images.txt")" "$(grep -c . "$WORK/keyed.txt" || true)" "$BACK"
if [ "$BACK" = true ] && [ "$OURS" = false ] && [ ! -e "$WORK/refresh_pending" ]; then
  echo "No repository is on a key and ECR holds every recorded digest: there is nothing to go back from."
  exit 0
fi

# Step 1: when newer digests are recorded than at the start of the move, show them, prove the first copies offline and ask before anything changes.
if [ "$RESTORE" = true ]; then
  digest_lines "$WORK/first_digests.json" > "$WORK/first.txt"
  digest_lines "$RECORD" > "$WORK/recorded.txt"
  LC_ALL=C comm -23 "$WORK/first.txt" "$WORK/recorded.txt" > "$WORK/restore.txt"
  if [ -s "$WORK/restore.txt" ]; then
    .venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir "$COPIES" --expected-digests "$WORK/first_digests.json"
    while IFS= read -r line; do
      printf '%s, recorded now: %s\n' "$line" "$(grep "^${line%%:*}:" "$WORK/recorded.txt" || echo none)"
    done < "$WORK/restore.txt"
    printf 'Put the first digests above back into the record? Type "restore" to continue: '
    read -r CONFIRMATION
    [ "$CONFIRMATION" = restore ] || { echo "Not restored. Nothing was changed." >&2; exit 1; }
  fi
fi

# Step 2: save the repository URLs, hold new launches, then put the digests of the start of the move back into the record. The hold of the move or of a failed services apply gets the
# reason of this script, so the move refuses to run from here on. The new name of the first record marks that this is done, so a digest that you accept later on the way back stays
# recorded.
cp "$WORK/joined_urls.json" "$WORK/urls.json.part"
mv "$WORK/urls.json.part" "$WORK/urls.json"
if [ "$BACK" = false ] && [[ "$HOLD" != *"\"reason\": \"$REASON\""* ]]; then
  .venv/bin/python -m scripts.infrastructure.services_apply hold --reason "$REASON"
fi
if [ "$RESTORE" = true ]; then
  cp "$WORK/first_digests.json" "$WORK/record.part"
  mv "$WORK/record.part" "$RECORD"
  mv "$WORK/first_digests.json" "$WORK/rollback_first_digests.json"
fi

# Step 3: stop the host. The step is skipped when the host is off. host_session stop turns the host off also when its final database dump fails: the script then stops, and the next run
# goes on with the host off.
HOST="$(aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$GROUP" --query 'AutoScalingGroups[0].[DesiredCapacity, Instances[0].InstanceId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION")"
if [ "$BACK" = false ] && [[ ! "$HOST" =~ ^0[[:space:]]+None$ ]]; then
  .venv/bin/python -m scripts.infrastructure.host_session stop
fi

# Step 4: prove every copy offline and make the ones that are missing. A digest that you accepted on the way back gets its own copy here.
.venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --phase preserve --copy-dir "$COPIES" > "$WORK/rollback_preserve.sh"
sh "$WORK/rollback_preserve.sh"
.venv/bin/python -m scripts.infrastructure.push_images copy-check --copy-dir "$COPIES" --expected-digests "$WORK/expected_digests.json"

# Step 5: delete the repositories that are on a key, each after a new check of its copy. A repository without a key stays.
if [ -s "$WORK/keyed.txt" ]; then
  cat "$WORK/keyed.txt"
  confirm_deletion "Delete the repositories above, which are on a key? Each copy is checked again first." "delete keyed"
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --phase delete --copy-dir "$COPIES" > "$WORK/rollback_delete.sh"
  sh "$WORK/rollback_delete.sh"
fi

# Step 6: create the missing repositories without a key. The option takes the service off the key, and the wrapper refuses it when the state holds no repository on the key: then a plain
# plan does the same. The line that the renderer prints comes from the rule of the wrapper itself.
if [ "$BACK" = false ]; then
  SELECTION="$(.venv/bin/python -m scripts.infrastructure.render_platform_config --stack platform --keep-applied-data-key-services)"
  if grep -Eq 'kept_from_state=([^ ]*,)?registry(,| |$)' <<< "$SELECTION"; then DROP=(--drop-data-key-service registry); fi
  bash scripts/infrastructure/terraform.sh --platform ${DROP[@]+"${DROP[@]}"} plan -no-color -out "$WORK/rollback.tfplan" > "$WORK/rollback_plan.txt"
  show_changes "$WORK/rollback_plan.txt"
  if ! grep -q '^No changes' "$WORK/rollback_plan.txt"; then
    confirm "Create the repositories with the plan above?" "$WORK/rollback.tfplan"
    bash scripts/infrastructure/terraform.sh --platform ${DROP[@]+"${DROP[@]}"} apply "$WORK/rollback.tfplan" > "$WORK/rollback_apply.txt"
    grep -E 'Apply complete|Error' "$WORK/rollback_apply.txt"
  fi
fi

# Step 7: push every image that ECR does not hold. Another digest than the recorded one stops here with the command that records it.
if [ "$BACK" = false ]; then
  .venv/bin/python -m scripts.infrastructure.push_images repush "${COMMON[@]}" --copy-dir "$COPIES" > "$WORK/rollback_push.sh"
  sh "$WORK/rollback_push.sh"
fi

# Step 8: check that no repository is on a key and that ECR holds every recorded digest.
read_keyed
[ ! -s "$WORK/keyed.txt" ] || { echo "These repositories are still on a key:" >&2; cat "$WORK/keyed.txt" >&2; exit 1; }
digests_present || { cat "$WORK/digest_check.txt" "$WORK/digest_error.txt" >&2; exit 1; }
cat "$WORK/digest_check.txt"

# Step 9: start the host. Only a plan reads which digests the task definitions name, so both plans always run. The jobs come first, then the host, then the services: a services apply waits
# for stable services, so it needs a running host. It takes the apply lock and clears the hold itself. The refresh prepares the host and redeploys every service.
bash scripts/infrastructure/terraform.sh --jobs plan -no-color -out "$WORK/rollback_jobs.tfplan" > "$WORK/rollback_jobs_plan.txt"
show_changes "$WORK/rollback_jobs_plan.txt"
if ! grep -q '^No changes' "$WORK/rollback_jobs_plan.txt"; then
  confirm "Apply the jobs plan above?" "$WORK/rollback_jobs.tfplan"
  bash scripts/infrastructure/terraform.sh --jobs apply "$WORK/rollback_jobs.tfplan"
fi
bash scripts/infrastructure/terraform.sh --services plan -no-color -out "$WORK/rollback_services.tfplan" > "$WORK/rollback_services_plan.txt"
show_changes "$WORK/rollback_services_plan.txt"
if grep -q '^No changes' "$WORK/rollback_services_plan.txt" && [ ! -e "$WORK/refresh_pending" ]; then
  .venv/bin/python -m scripts.infrastructure.host_session start
else
  if ! grep -q '^No changes' "$WORK/rollback_services_plan.txt"; then
    confirm "Start the host and apply the services plan above?" "$WORK/rollback_services.tfplan"
  fi
  if [[ "$HOST" =~ ^0[[:space:]]+None$ ]] || [ "$BACK" = false ]; then
    aws autoscaling set-desired-capacity --auto-scaling-group-name "$GROUP" --desired-capacity 1 --profile "$PROJECT_PROFILE" --region "$REGION"
  fi
  wait_for_host
  touch "$WORK/refresh_pending"
  if ! grep -q '^No changes' "$WORK/rollback_services_plan.txt"; then
    bash scripts/infrastructure/terraform.sh --services apply "$WORK/rollback_services.tfplan"
  fi
  .venv/bin/python -m scripts.infrastructure.host_session refresh
fi

# Step 10: clear the hold after you checked that every service is stable. The step is skipped when the services apply cleared it.
read_state
if is_ours; then
  printf 'What you checked: '
  read -r RESOLVE_STATEMENT
  .venv/bin/python -m scripts.infrastructure.services_apply resolve --statement "$RESOLVE_STATEMENT"
fi
rm -f "$WORK/refresh_pending"
echo "No repository is on a key and every definition names a recorded digest. Keep $COPIES until the live run passed, then remove the folder."
