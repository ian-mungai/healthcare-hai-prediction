#!/usr/bin/env bash
# Service encryption, Amazon EBS: move the host data volume to the project key through a snapshot and replace the scratch volume.
#
# Nothing in this script has run against AWS. Run it when the stage services-named or a later one is recorded (docs/terraform_state_migration.md, Service encryption). It stops the host, renames the
# old volume to <project>_host_data_pre_kms_<attempt>_<environment> so that boot finds only the new one, takes it out of the Terraform state, makes one snapshot with the same name,
# plans and applies both volumes on the key, starts the host and reads both volumes back. The first saved plan must create aws_ebs_volume.data and replace aws_ebs_volume.scratch (job
# work folders only) and must destroy nothing else: read the change lines before you type the confirmation, which names the first 12 characters of the plan file's SHA-256.
# The administrator profile runs only the rename, the snapshot and its wait, because the project user does not hold those grants. Every other command uses the project profile.
# The attempt record plans/data_volume_swap/attempt.txt names the old volume and the snapshot. It is not in Git, so run this script and the way back only from the checkout that holds it.
# Step 0 asks IAM whether the project profile may create a volume from a snapshot with the project tag, because the apply needs that right. The EC2 policy of the project user gives it after the
# manage_policies apply of the administrator. Before that apply the script stops there and changes nothing.
# When the script stops, run it again the same way. Step 0 reads the record, the IDs in the Terraform state and each volume by its ID, and picks one phase before any change. When the
# facts fit no phase, it changes nothing and names the way back. Between the removal from the state and the apply, the wrapper refuses every platform plan that names no snapshot.
# The script keeps the old volume and the snapshot and prints the two commands that delete them. The way back is data_volume_swap_rollback.sh.
set -euo pipefail
trap 'echo "Stopped at line $LINENO. A read failed. Nothing was changed. Run this script again." >&2' ERR
cd "$(dirname "$0")/../../.."

confirm() {
  [ "${#2}" -eq 64 ] || { echo "The saved plan was not approved: no SHA-256 was printed." >&2; exit 1; }
  printf '%s Type "apply %s" to continue: ' "$1" "${2:0:12}"
  read -r CONFIRMATION
  [ "$CONFIRMATION" = "apply ${2:0:12}" ] || { echo "Not applied." >&2; exit 1; }
  [ "$(shasum -a 256 "$3" | cut -d' ' -f1)" = "$2" ] || { echo "The saved plan file changed after it was checked. Nothing was applied." >&2; exit 1; }
}

volumes_named() {
  aws ec2 describe-volumes --filters "Name=tag:Name,Values=$1" "Name=tag:Project,Values=$PROJECT" --query 'Volumes[].VolumeId' --output text --profile "$PROJECT_PROFILE" --region "$REGION"
}

without() {
  local volume found=""
  for volume in $1; do
    [[ " $2 " == *" $volume "* ]] || found="${found:+$found }$volume"
  done
  printf '%s' "$found"
}

# One AWS CLI wait gives up after 40 reads in 10 minutes, and a snapshot of a full volume can take longer. Only that end repeats the wait, for at most one hour in all.
wait_ec2() {
  local round
  for round in $(seq 1 6); do
    if aws ec2 wait "$@" --region "$REGION" 2> "$RECORD_DIR/wait_error.txt"; then return 0; fi
    if [ "$round" -eq 6 ] || ! grep -Fq 'Max attempts exceeded' "$RECORD_DIR/wait_error.txt"; then break; fi
    echo "Still waiting for $1 of $3 (wait $round of 6 ended after 10 minutes)."
  done
  cat "$RECORD_DIR/wait_error.txt" >&2
  return 1
}

# Reads one volume by its ID. PLACE is "none" without an ID, "gone" when AWS deletes the volume or does not know it, "on" or "off" for the project key. KEYED is that key also for a volume in deletion. STATE is its state in AWS,
# SOURCE its snapshot and NAME its Name tag. HELD collects the volumes that AWS holds. Every other failed read is an error.
volume_facts() {
  local row state key
  PLACE=none KEYED=none STATE=none SOURCE=none NAME=none
  [ -n "$1" ] || return 0
  PLACE=gone
  if ! row="$(aws ec2 describe-volumes --volume-ids "$1" --query "Volumes[0].[State,KmsKeyId||'none',SnapshotId||'none',Tags[?Key=='Name'].Value|[0]||'none']" --output text --profile "$PROJECT_PROFILE" --region "$REGION" 2> "$RECORD_DIR/read_error.txt")"; then
    if grep -Fq '(InvalidVolume.NotFound)' "$RECORD_DIR/read_error.txt"; then return 0; fi
    cat "$RECORD_DIR/read_error.txt" >&2
    return 1
  fi
  read -r state key SOURCE NAME <<< "$row"
  STATE="$state" KEYED=off
  if [ "$key" = "$DATA_KEY_ARN" ]; then KEYED=on; fi
  if [ "$state" = deleting ] || [ "$state" = deleted ]; then return 0; fi
  PLACE="$KEYED"
  HELD="$(without "$HELD" "$1") $1"
}

# Reads each volume that a search listed by its ID. FOUND holds those that AWS has under one of the given names, because a search can answer late. OFF is the part off the project key.
held_of() {
  local volume
  FOUND="" OFF=""
  for volume in $1; do
    volume_facts "$volume" || return 1
    if [ "$PLACE" = gone ] || [[ ! "$NAME" =~ ^($2)$ ]]; then
      HELD="$(without "$HELD" "$volume")"
      continue
    fi
    FOUND="${FOUND:+$FOUND }$volume"
    if [ "$PLACE" = off ]; then OFF="${OFF:+$OFF }$volume"; fi
  done
}

state_value() {
  terraform -chdir=infra/platform state list > "$RECORD_DIR/state_list.txt" || return 1
  grep -Fxq "$1" "$RECORD_DIR/state_list.txt" || return 0
  terraform -chdir=infra/platform state show -no-color "$1" > "$RECORD_DIR/state_show.txt" || return 1
  sed -n "s/^ *$2 *= \"\(.*\)\"\$/\1/p" "$RECORD_DIR/state_show.txt"
}

state_tainted() {
  terraform -chdir=infra/platform state list > "$RECORD_DIR/state_list.txt" || return 1
  grep -Fxq "$1" "$RECORD_DIR/state_list.txt" || return 0
  terraform -chdir=infra/platform state show -no-color "$1" > "$RECORD_DIR/state_show.txt" || return 1
  if grep -Fxq "# $1: (tainted)" "$RECORD_DIR/state_show.txt"; then printf 'true'; fi
}

# The attempt record is one line: attempt ID, old volume, move or back, snapshot or "-". RECORDED is "none" without a record.
record_read() {
  local text
  [ -e "$RECORD" ] || return 0
  text="$(cat "$RECORD")" || return 1
  if [[ ! "$text" =~ ^[0-9a-f]{8}\ vol-[0-9a-f]+\ (move|back)\ (snap-[0-9a-f]+|-)$ ]]; then
    echo "The attempt record $RECORD is damaged. Nothing was changed. Correct its line. If you cannot, move the file away, run bash scripts/infrastructure/owner/data_volume_swap_rollback.sh and type the ID of the old volume there. Then run this script again." >&2
    exit 1
  fi
  read -r ATTEMPT OLD_VOL RECORDED SNAP_ID <<< "$text"
}

record_write() {
  printf '%s %s %s %s\n' "$ATTEMPT" "$OLD_VOL" "$1" "$SNAP_ID" > "$RECORD_DIR/attempt.tmp"
  mv -f "$RECORD_DIR/attempt.tmp" "$RECORD"
}

in_phase() {
  [[ " $* " == *" $PHASE "* ]]
}

# Reads a snapshot by its ID. SNAP_IS is "none" without an ID, "gone" when AWS does not know it, "fits" for a snapshot of the old volume, "error" when that one failed and "other" for
# a snapshot of another volume.
snapshot_facts() {
  local row
  SNAP_IS=none
  [[ "$1" == snap-* ]] || return 0
  SNAP_IS=gone
  if ! row="$(aws ec2 describe-snapshots --snapshot-ids "$1" --query 'Snapshots[0].[State,VolumeId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION" 2> "$RECORD_DIR/read_error.txt")"; then
    if grep -Fq '(InvalidSnapshot.NotFound)' "$RECORD_DIR/read_error.txt"; then return 0; fi
    cat "$RECORD_DIR/read_error.txt" >&2
    return 1
  fi
  SNAP_IS=other
  if [ "${row##*[[:space:]]}" = "$OLD_VOL" ]; then SNAP_IS=fits; fi
  if [ "$SNAP_IS" = fits ] && [[ "$row" == error* ]]; then SNAP_IS=error; fi
}

# Step 0: the settings, the facts and the phase. Without a record the old volume is the data volume of the state when AWS shows it off the project key. It must have the boot name
# or the name of an attempt. The search by name only finds volumes that neither the record nor the state knows.
RECORD_DIR="plans/data_volume_swap"
RECORD="$RECORD_DIR/attempt.txt"
mkdir -p "$RECORD_DIR"
PLAN="$PWD/$RECORD_DIR/platform.tfplan"
PROJECT_PROFILE="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_profile)"
REGION="$(.venv/bin/python -m scripts.infrastructure.project_setting aws_region)"
PROJECT="$(.venv/bin/python -m scripts.infrastructure.project_setting project_name)"
ENVIRONMENT="$(.venv/bin/python -m scripts.infrastructure.project_setting environment)"
DATA_KEY_ARN="$(terraform -chdir=infra output -raw data_key_arn)"
grep -Eq '^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f-]{36}$' <<< "$DATA_KEY_ARN" || { echo "The storage stack names no data key (output data_key_arn)." >&2; exit 1; }
BOOT_NAME="${PROJECT}_host_data_${ENVIRONMENT}"
SCRATCH_NAME="${PROJECT}_host_scratch_${ENVIRONMENT}"
RECORDED=none ATTEMPT="" OLD_VOL="" SNAP_ID=- PHASE="" PLACE=none KEYED=none STATE=none SOURCE=none NAME=none FOUND="" OFF="" HELD="" SNAP_IS=none
record_read
DATA_VOL="$(state_value aws_ebs_volume.data id)"
SCRATCH_VOL="$(state_value aws_ebs_volume.scratch id)"
DATA_TAINTED="$(state_tainted aws_ebs_volume.data)"
SCRATCH_TAINTED="$(state_tainted aws_ebs_volume.scratch)"
volume_facts "$DATA_VOL"
DATA_PLACE="$PLACE" DATA_KEYED="$KEYED" DATA_IS="$PLACE"
if [ "$DATA_IS" = on ] && [ "$SOURCE" = "$SNAP_ID" ]; then DATA_IS=new; fi
if [ "$NAME" = "${PROJECT}_host_data_failed_kms_${ENVIRONMENT}" ]; then DATA_IS=failed; fi
if [ "$DATA_TAINTED" = true ]; then DATA_IS=tainted; fi
if [ "$RECORDED" = none ] && [ "$PLACE" = off ]; then OLD_VOL="$DATA_VOL"; fi
if [ -n "$DATA_VOL" ] && [ "$DATA_VOL" = "$OLD_VOL" ]; then DATA_IS=old; fi
volume_facts "$OLD_VOL"
OLD_IS="$PLACE" OLD_NOW="$NAME"
volume_facts "$SCRATCH_VOL"
SCRATCH_IS=open
if [ "$PLACE" = on ] && [ "$SCRATCH_TAINTED" != true ]; then SCRATCH_IS=keyed; fi
SNAPS="$SNAP_ID" SNAP_SAYS=silent HEARD=""
for snapshot in $SNAPS; do
  snapshot_facts "$snapshot"
  if [ "$SNAP_IS" != none ]; then HEARD="${HEARD:+$HEARD, }$snapshot ($SNAP_IS)"; fi
  if [ "$SNAP_IS" = other ]; then SNAP_SAYS=against; elif [ "$SNAP_IS $SNAP_SAYS" = "fits silent" ]; then SNAP_SAYS=for; fi
done
LISTED="$(volumes_named "$BOOT_NAME,$SCRATCH_NAME")"
held_of "$(without "$LISTED" "$OLD_VOL $DATA_VOL $SCRATCH_VOL")" "$BOOT_NAME|$SCRATCH_NAME"
EXTRAS="$FOUND"
printf 'record: %s %s, old volume: %s (%s, name %s), data volume of the state: %s (%s), scratch volume of the state: %s (%s), snapshot: %s (%s), volumes that nothing recorded: %s\n' "$RECORDED" "${ATTEMPT:--}" "${OLD_VOL:--}" "$OLD_IS" "$OLD_NOW" "${DATA_VOL:--}" "$DATA_IS" "${SCRATCH_VOL:--}" "$SCRATCH_IS" "$SNAP_ID" "$SNAP_IS" "${EXTRAS:-none}"
if [ "$OLD_IS" = off ] && [ "$OLD_NOW" != "$BOOT_NAME" ] && [[ ! "$OLD_NOW" =~ ^${PROJECT}_host_data_pre_kms_[0-9a-f]{8}_${ENVIRONMENT}$ ]]; then
  echo "$OLD_VOL has the name $OLD_NOW. The old data volume has the name $BOOT_NAME or ${PROJECT}_host_data_pre_kms_<attempt>_${ENVIRONMENT}. Nothing was changed. Correct the ID that you typed or that $RECORD holds, or the Name tag when the ID is right. Then run this script again." >&2
  exit 1
fi
# One verdict on the old volume. The state and each snapshot speak by ID: for it, against it or not at all. One voice against refuses. Names speak only when no ID does. Only the four listed
# rows accept the volume.
if [ "$OLD_IS" = off ]; then
  STATE_SAYS=silent NAMES_SAY=unread RIVALS="not read"
  if [ "$DATA_VOL" = "$OLD_VOL" ]; then STATE_SAYS=for; elif [ "$DATA_KEYED" = off ]; then STATE_SAYS=against; fi
  if [ "$STATE_SAYS $SNAP_SAYS" = "silent silent" ]; then
    KEPT="$HELD"
    NAMED="$(volumes_named "$BOOT_NAME,${PROJECT}_host_data_pre_kms_*_${ENVIRONMENT}")"
    held_of "$(without "$NAMED" "$OLD_VOL $DATA_VOL")" "$BOOT_NAME|${PROJECT}_host_data_pre_kms_.*_${ENVIRONMENT}"
    HELD="$KEPT" RIVALS="$OFF" NAMES_SAY=silent
    if [ -n "$RIVALS" ]; then NAMES_SAY=against; fi
  fi
  printf 'verdict on %s: state %s, snapshots %s, names %s\n' "$OLD_VOL" "$STATE_SAYS" "$SNAP_SAYS" "$NAMES_SAY"
  case "$STATE_SAYS $SNAP_SAYS $NAMES_SAY" in
    "for for unread" | "for silent unread" | "silent for unread" | "silent silent silent") ;;
    *)
      printf '%s\n' "$OLD_VOL is not accepted as the old data volume. Nothing was changed. Data volume of the state: ${DATA_VOL:--} ($DATA_PLACE). Snapshots: ${HEARD:-none}. Other volumes off the project key with a boot name or a pre_kms name: $RIVALS." \
        "Find out which volume holds the data. If it is another one, correct the ID that you typed or that $RECORD holds. If AWS holds no such volume any more, there is nothing to go back to." \
        "If it is $OLD_VOL, take away what speaks against it:" \
        "- A volume in the list: aws ec2 create-tags --resources <volume ID> --tags Key=Name,Value=${PROJECT}_host_data_not_old_${ENVIRONMENT} --profile <administrator profile> --region $REGION" \
        "- A snapshot that $RECORD holds: write - in its place." \
        "- The data volume of the state, or the snapshot that it came from: terraform -chdir=infra/platform state rm aws_ebs_volume.data" \
        "Then run this script again." >&2
      exit 1
      ;;
  esac
fi
case "$RECORDED $DATA_IS $OLD_IS $SNAP_IS $SCRATCH_IS ${EXTRAS:-none}" in
  "none old off none "*" none" | "move old off none "*" none") PHASE=start ;;
  "move none off none "*" none") PHASE=restart ;;
  "move none off fits "*" none" | "move new "*" fits open none" | "move new "*" gone open none") PHASE=resume ;;
  "move new "*" fits keyed none" | "move new "*" gone keyed none" | "none on none none keyed none") PHASE=verify ;;
  *)
    echo "These facts fit no phase of the move. Nothing was changed. Go back: bash scripts/infrastructure/owner/data_volume_swap_rollback.sh. Then run this script again." >&2
    exit 1
    ;;
esac
# The apply of step 6 creates the data volume from the snapshot with the project profile. IAM says before the first change whether it may. The right holds only for a snapshot with the project
# tag, which step 4 sets, so the question names that tag. Every answer other than allowed stops the script, and so does a call that fails.
if in_phase start restart resume && [ "$DATA_IS" != new ]; then
  MAY_CREATE="" STOP=""
  MAY_CREATE="$(aws iam simulate-principal-policy --policy-source-arn "arn:aws:iam::$(cut -d: -f5 <<< "$DATA_KEY_ARN"):user/${PROJECT_PROFILE}" --action-names ec2:CreateVolume --resource-arns "arn:aws:ec2:${REGION}::snapshot/*" --context-entries "ContextKeyName=aws:ResourceTag/Project,ContextKeyValues=${PROJECT},ContextKeyType=string" --query 'EvaluationResults[0].EvalDecision' --output text --profile "$PROJECT_PROFILE" --region "$REGION")" || MAY_CREATE=unread
  case "$MAY_CREATE" in
    allowed) ;;
    explicitDeny | implicitDeny) STOP="The project profile may not create a volume from a snapshot of this project (ec2:CreateVolume: $MAY_CREATE). Nothing was changed. Plan the policies of the project user with infra.iam.scripts.manage_policies and apply what the plan changes (docs/terraform_state_migration.md, Amazon EBS). When the plan changes nothing, find the other policy or boundary that denies it. Then run this script again." ;;
    *) STOP="IAM did not answer whether the project profile may create a volume from a snapshot of this project (ec2:CreateVolume: ${MAY_CREATE:-no answer}). Nothing was changed. Fix the cause and run this script again." ;;
  esac
  if [ -n "$STOP" ]; then
    echo "$STOP" >&2
    if [ "$RECORDED" != none ]; then echo "The attempt $ATTEMPT is open and the host may be off. To go back to the old volume: bash scripts/infrastructure/owner/data_volume_swap_rollback.sh." >&2; fi
    exit 1
  fi
fi
printf 'Administrator profile: '
read -r ADMIN_PROFILE
printf 'phase %s, project profile %s, administrator profile %s, region %s\n' "$PHASE" "$PROJECT_PROFILE" "$ADMIN_PROFILE" "$REGION"
trap 'echo "Stopped at line $LINENO. Read the output above, fix the cause and run the script again: it goes on from the attempt record." >&2' ERR

# Step 1: record a new attempt before the first change, stop the host (project profile) and wait until the volumes are detached. host_session stop refuses while a job task runs and takes
# the final database dump first. The stop is skipped when the host is off.
if in_phase restart; then
  echo "The attempt $ATTEMPT stopped before it recorded a snapshot. Nothing uses a snapshot with the name ${PROJECT}_host_data_pre_kms_${ATTEMPT}_${ENVIRONMENT}: delete it if it exists."
fi
if in_phase start restart; then
  ATTEMPT="$(openssl rand -hex 4)"
  record_write move
fi
if in_phase start restart resume; then
  HOST="$(aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "${PROJECT}_host_${ENVIRONMENT}" --query 'AutoScalingGroups[0].[DesiredCapacity, Instances[0].InstanceId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION")"
  if [[ ! "$HOST" =~ ^0[[:space:]]+None$ ]]; then .venv/bin/python -m scripts.infrastructure.host_session stop; fi
  for volume in $HELD; do wait_ec2 volume-available --volume-ids "$volume" --profile "$PROJECT_PROFILE"; done
fi

# Step 2: give the old data volume the name of this attempt (administrator profile). From here on boot does not find it, so its content cannot change.
OLD_NAME="${PROJECT}_host_data_pre_kms_${ATTEMPT}_${ENVIRONMENT}"
if in_phase start restart; then
  aws ec2 create-tags --resources "$OLD_VOL" --tags "Key=Name,Value=$OLD_NAME" --profile "$ADMIN_PROFILE" --region "$REGION"
fi

# Step 3: take the old volume out of the Terraform state (project profile). The volume itself stays.
if in_phase start; then
  terraform -chdir=infra/platform state rm aws_ebs_volume.data
fi

# Step 4: one snapshot of the old data volume with the name of this attempt (administrator profile). Its ID goes into the record. A recorded snapshot is only waited for. One that is gone
# is not needed any more, because the new data volume exists.
if in_phase start restart; then
  SNAP_ID="$(aws ec2 create-snapshot --volume-id "$OLD_VOL" --description "Host data volume before the move to the project key" --tag-specifications "ResourceType=snapshot,Tags=[{Key=Project,Value=$PROJECT},{Key=Environment,Value=$ENVIRONMENT},{Key=Name,Value=$OLD_NAME}]" --query SnapshotId --output text --profile "$ADMIN_PROFILE" --region "$REGION")"
  record_write move
fi
if in_phase start restart resume && [ "$SNAP_IS" != gone ]; then
  wait_ec2 snapshot-completed --snapshot-ids "$SNAP_ID" --profile "$ADMIN_PROFILE"
fi

# Step 5: plan both volumes on the key (project profile) and confirm the plan. The long plan stays in the record folder.
if in_phase start restart resume; then
  bash scripts/infrastructure/terraform.sh --platform --data-key-service volumes --data-volume-snapshot-id "$SNAP_ID" plan -no-color -out "$PLAN" > "$RECORD_DIR/plan.txt"
  grep -E '^  # |^Plan:|^No changes' "$RECORD_DIR/plan.txt" || true
  PLAN_SHA="$(shasum -a 256 "$PLAN" | cut -d' ' -f1)"
  confirm "Apply exactly the platform plan above?" "$PLAN_SHA" "$PLAN"
fi

# Step 6: apply exactly that plan (project profile). After an apply that stopped halfway, a rerun plans only what is left.
if in_phase start restart resume; then
  bash scripts/infrastructure/terraform.sh --platform --data-key-service volumes --data-volume-snapshot-id "$SNAP_ID" apply "$PLAN" > "$RECORD_DIR/apply.txt"
  grep -E 'Apply complete|Error' "$RECORD_DIR/apply.txt"
fi

# Step 7: start the host (project profile). It runs host_prepare too, because the new scratch volume is empty.
.venv/bin/python -m scripts.infrastructure.host_session start

# Step 8: check that both volumes are in use, encrypted and on the project key. Then print the two commands that remove what is kept: run them only after the live run passed and a
# daily snapshot of the new volume exists. The old volume is read by its ID again, because AWS refuses to delete a volume that is attached.
NEW_VOL="$(state_value aws_ebs_volume.data id)"
NEW_SCRATCH="$(state_value aws_ebs_volume.scratch id)"
aws ec2 describe-volumes --volume-ids "$NEW_VOL" "$NEW_SCRATCH" --query 'Volumes[].[VolumeId,State,Encrypted,KmsKeyId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION" > "$RECORD_DIR/volumes.txt"
cat "$RECORD_DIR/volumes.txt"
VERIFIED="$(grep -c "[[:space:]]in-use[[:space:]]True[[:space:]]$DATA_KEY_ARN\$" "$RECORD_DIR/volumes.txt" || true)"
[ "$VERIFIED" = 2 ] || { echo "The two volumes are not both in use, encrypted and on the project key." >&2; exit 1; }
volume_facts "$OLD_VOL"
if [ "$PLACE $STATE" = "off available" ]; then
  printf 'Later, delete the old volume: aws ec2 delete-volume --volume-id %s --profile %s --region %s\n' "$OLD_VOL" "$PROJECT_PROFILE" "$REGION"
elif [ "$PLACE" = off ]; then
  echo "No deletion command for the old volume $OLD_VOL: its state is $STATE, not available. Find out why. Then run this script again."
fi
if [ "$SNAP_ID" != - ] && [ "$SNAP_IS" != gone ]; then
  printf 'Later, delete its snapshot: aws ec2 delete-snapshot --snapshot-id %s --profile %s --region %s\n' "$SNAP_ID" "$ADMIN_PROFILE" "$REGION"
fi
