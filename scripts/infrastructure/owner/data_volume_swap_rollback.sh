#!/usr/bin/env bash
# Service encryption, Amazon EBS: go back from data_volume_swap.sh to the old host data volume, with both volumes off the project key.
#
# Nothing in this script has run against AWS. Run it when the boot, the mounts or the live check after the swap failed, or to give up a swap that stopped halfway. It needs the old data
# volume that the swap kept. What the host wrote to the new data volume after the swap is not on the old one. host_session stop takes the final database dump before the host goes off.
# The script stops the host, gives every new data volume the name <project>_host_data_failed_kms_<environment> and the old volume its boot name again, puts the old volume back into the
# Terraform state, plans and applies the platform stack without the service volumes and starts the host. A scratch volume that the state does not hold gets the name
# <project>_host_scratch_failed_kms_<environment>. The saved plan must leave aws_ebs_volume.data alone and replace or create only aws_ebs_volume.scratch: read the change lines before
# you type the confirmation, which names the first 12 characters of the plan file's SHA-256.
# The administrator profile runs only the renames, because the project user does not hold that grant. Every other command uses the project profile.
# The attempt record plans/data_volume_swap/attempt.txt names the old volume. It is not in Git, so run this script only from the checkout that holds it. When the record is lost in the
# middle of an attempt, the script lists the volumes that a search by name finds and asks for the ID of the old one. A run that finished moves the record to attempt_<attempt>_back.txt.
# When the script stops, run it again the same way. Between the removal from the state and the import, the wrapper refuses every platform plan.
# The script deletes nothing that it does not replace: it writes the ID of each failed volume into plans/data_volume_swap/failed_volumes.txt and prints the command that deletes it. A second
# run prints them again.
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

rename() {
  aws ec2 create-tags --resources "$1" --tags "Key=Name,Value=$2" --profile "$ADMIN_PROFILE" --region "$REGION"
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

# Reads the list of the volumes that a way back gave a failed name. No file is an empty list. A file that cannot be read is an error.
saved_failed() {
  local text
  [ -e "$FAILED_LIST" ] || return 0
  text="$(cat "$FAILED_LIST")" || return 1
  sed -nE '/^vol-[0-9a-f]+$/p' <<< "$text" | tr '\n' ' '
}

# Prints one line for each volume of a list that AWS holds under a failed name, both read by its ID: the deletion command, or the state that does not allow it.
failed_lines() {
  local volume
  for volume in $1; do
    volume_facts "$volume" || return 1
    if [ "$PLACE" = gone ] || { [ "$NAME" != "$FAILED_DATA" ] && [ "$NAME" != "$FAILED_SCRATCH" ]; }; then continue; fi
    if [ "$STATE" = available ]; then
      printf 'Later, delete a failed volume: aws ec2 delete-volume --volume-id %s --profile %s --region %s\n' "$volume" "$PROJECT_PROFILE" "$REGION"
    else
      printf 'No deletion command for the failed volume %s: its state is %s, not available. Find out why. Before the next move, run this script again.\n' "$volume" "$STATE"
    fi
  done
}

# Step 0: the settings, the facts and the phase. Without a record the old volume is the data volume of the state when AWS shows it off the project key. Otherwise the owner types its ID.
# It must have the boot name or the name of an attempt. Every other data volume of the state or with the boot name and every scratch volume that the state
# does not hold is set aside, unless AWS deletes it.
RECORD_DIR="plans/data_volume_swap"
RECORD="$RECORD_DIR/attempt.txt"
FAILED_LIST="$RECORD_DIR/failed_volumes.txt"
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
FAILED_DATA="${PROJECT}_host_data_failed_kms_${ENVIRONMENT}"
FAILED_SCRATCH="${PROJECT}_host_scratch_failed_kms_${ENVIRONMENT}"
RECORDED=none ATTEMPT="" OLD_VOL="" SNAP_ID=- PHASE="" PLACE=none KEYED=none STATE=none SOURCE=none NAME=none FOUND="" OFF="" HELD="" SNAP_IS=none SAVED="" LISTED="" FAILED_LINES=""
record_read
DATA_VOL="$(state_value aws_ebs_volume.data id)"
SCRATCH_VOL="$(state_value aws_ebs_volume.scratch id)"
SCRATCH_KEY="$(state_value aws_ebs_volume.scratch kms_key_id)"
SCRATCH_TAINTED="$(state_tainted aws_ebs_volume.scratch)"
volume_facts "$DATA_VOL"
DATA_PLACE="$PLACE" DATA_KEYED="$KEYED" DATA_SOURCE="$SOURCE"
DATA_IS="$PLACE, from snapshot $SOURCE"
if [ "$RECORDED" = none ] && [ "$PLACE" = off ]; then OLD_VOL="$DATA_VOL"; fi
BOOT_VOLS="$(volumes_named "$BOOT_NAME")"
SCRATCH_VOLS="$(volumes_named "$SCRATCH_NAME")"
if [ -z "$OLD_VOL" ]; then
  HINT="$(volumes_named "${PROJECT}_host_data_pre_kms_*_${ENVIRONMENT}")"
  printf 'This checkout holds no attempt record (%s). When another checkout holds it, stop here and run the script there. Volumes with a pre_kms name: %s. Volumes with the boot name: %s. The lists are only a hint. Type the ID of the old data volume: ' "$RECORD" "${HINT:-none}" "${BOOT_VOLS:-none}"
  read -r OLD_VOL
  [[ "$OLD_VOL" =~ ^vol-[0-9a-f]+$ ]] || { echo "This is no volume ID. Nothing was changed. Run this script again." >&2; exit 1; }
fi
volume_facts "$OLD_VOL"
OLD_IS="$PLACE" OLD_NOW="$NAME"
# The snapshot that a data volume of the state on the project key came from is heard too, also while AWS deletes that volume. That of a volume off the key is not: it is older than the move.
SNAPS="$SNAP_ID"
if [ "$DATA_KEYED" = on ] && [ "$DATA_SOURCE" != "$SNAP_ID" ]; then SNAPS="$SNAPS $DATA_SOURCE"; fi
SNAP_SAYS=silent HEARD=""
for snapshot in $SNAPS; do
  snapshot_facts "$snapshot"
  if [ "$SNAP_IS" != none ]; then HEARD="${HEARD:+$HEARD, }$snapshot ($SNAP_IS)"; fi
  if [ "$SNAP_IS" = other ]; then SNAP_SAYS=against; elif [ "$SNAP_IS $SNAP_SAYS" = "fits silent" ]; then SNAP_SAYS=for; fi
done
volume_facts "$SCRATCH_VOL"
SCRATCH_IS="$PLACE"
if [ "$SCRATCH_TAINTED" = true ]; then SCRATCH_IS=tainted; fi
held_of "$(without "$BOOT_VOLS" "$OLD_VOL $DATA_VOL")" "$BOOT_NAME"
NEW_VOLS="$FOUND"
if [ "$DATA_VOL" != "$OLD_VOL" ] && [ "$DATA_PLACE" != none ] && [ "$DATA_PLACE" != gone ]; then NEW_VOLS="$DATA_VOL${FOUND:+ $FOUND}"; fi
held_of "$(without "$SCRATCH_VOLS" "$SCRATCH_VOL")" "$SCRATCH_NAME"
LOST_SCRATCH="$FOUND"
printf 'record: %s %s, old volume: %s (%s, name %s), data volume of the state: %s (%s), scratch volume of the state: %s (%s), volumes to set aside: %s\n' "$RECORDED" "${ATTEMPT:--}" "$OLD_VOL" "$OLD_IS" "$OLD_NOW" "${DATA_VOL:--}" "$DATA_IS" "${SCRATCH_VOL:--}" "$SCRATCH_IS" "$NEW_VOLS $LOST_SCRATCH"
if [ "$OLD_IS" != off ]; then
  echo "AWS does not hold the old volume $OLD_VOL off the project key. There is nothing to go back to. Nothing was changed. If you typed a wrong ID, run this script again." >&2
  exit 1
fi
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
case "$DATA_VOL $SCRATCH_IS $NEW_VOLS$LOST_SCRATCH" in
  "$OLD_VOL off ") if [ "$RECORDED $OLD_NOW" = "none $BOOT_NAME" ]; then PHASE=nothing; else PHASE=close; fi ;;
  "$OLD_VOL "*) PHASE=replan ;;
  " "*) PHASE=import ;;
  *) PHASE=swap_back ;;
esac
printf 'Administrator profile: '
read -r ADMIN_PROFILE
printf 'phase %s, project profile %s, administrator profile %s, region %s\n' "$PHASE" "$PROJECT_PROFILE" "$ADMIN_PROFILE" "$REGION"
trap 'echo "Stopped at line $LINENO. Read the output above, fix the cause and run the script again: it goes on from the attempt record." >&2' ERR

# Step 1: mark the record, so that no move resumes this attempt, stop the host (project profile) and wait until the volumes are detached. The stop is skipped when the host is off.
if [ "$RECORDED" != none ]; then record_write back; fi
if in_phase replan import swap_back; then
  HOST="$(aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names "${PROJECT}_host_${ENVIRONMENT}" --query 'AutoScalingGroups[0].[DesiredCapacity, Instances[0].InstanceId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION")"
  if [[ ! "$HOST" =~ ^0[[:space:]]+None$ ]]; then .venv/bin/python -m scripts.infrastructure.host_session stop; fi
  for volume in $HELD; do aws ec2 wait volume-available --volume-ids "$volume" --profile "$PROJECT_PROFILE" --region "$REGION"; done
fi

# Step 2: rename the volumes to set aside and then the old data volume (administrator profile), so that boot finds only the old volume.
# Their IDs go into the list before the first rename, so that step 8 of any later run knows them without a search.
for volume in $NEW_VOLS $LOST_SCRATCH; do grep -Fxq "$volume" "$FAILED_LIST" 2> /dev/null || printf '%s\n' "$volume" >> "$FAILED_LIST"; done
for volume in $NEW_VOLS; do rename "$volume" "$FAILED_DATA"; done
for volume in $LOST_SCRATCH; do rename "$volume" "$FAILED_SCRATCH"; done
if [ "$PHASE" != nothing ]; then rename "$OLD_VOL" "$BOOT_NAME"; fi

# Step 3: take the new data volume out of the Terraform state (project profile). The volume itself stays.
if in_phase swap_back; then
  terraform -chdir=infra/platform state rm aws_ebs_volume.data
fi

# Step 4: put the old data volume back into the Terraform state (project profile).
if in_phase import swap_back; then
  terraform -chdir=infra/platform import -input=false aws_ebs_volume.data "$OLD_VOL"
fi

# Step 5: plan the platform stack without the service volumes (project profile) and confirm the plan. The option takes the service off the key, and the wrapper refuses it when the state
# holds no volume on the key: then a plain plan does the same.
CHANGED=false
if in_phase replan import swap_back; then
  DROP=()
  if [ "$SCRATCH_KEY" = "$DATA_KEY_ARN" ]; then DROP=(--drop-data-key-service volumes); fi
  bash scripts/infrastructure/terraform.sh --platform ${DROP[@]+"${DROP[@]}"} plan -no-color -out "$PLAN" > "$RECORD_DIR/plan.txt"
  grep -E '^  # |^Plan:|^No changes' "$RECORD_DIR/plan.txt" || true
  if ! grep -q '^No changes' "$RECORD_DIR/plan.txt"; then
    CHANGED=true
    PLAN_SHA="$(shasum -a 256 "$PLAN" | cut -d' ' -f1)"
    confirm "Apply exactly the platform plan above?" "$PLAN_SHA" "$PLAN"
  fi
fi

# Step 6: apply exactly that plan (project profile). Skipped when the plan holds no change.
if [ "$CHANGED" = true ]; then
  bash scripts/infrastructure/terraform.sh --platform ${DROP[@]+"${DROP[@]}"} apply "$PLAN" > "$RECORD_DIR/apply.txt"
  grep -E 'Apply complete|Error' "$RECORD_DIR/apply.txt"
fi

# Step 7: start the host (project profile). It runs host_prepare too, because the new scratch volume is empty.
.venv/bin/python -m scripts.infrastructure.host_session start

# Step 8: check that the old data volume is in use and close the record. Then print one line for each failed volume, also for those of earlier attempts: run the deletion commands only after
# the live run passed. The IDs come from the list of step 2 and from a search by name, which only adds volumes. A failed read here changes nothing about the finished way back.
aws ec2 describe-volumes --volume-ids "$OLD_VOL" --query 'Volumes[].[VolumeId,State,Encrypted,KmsKeyId]' --output text --profile "$PROJECT_PROFILE" --region "$REGION" > "$RECORD_DIR/volumes.txt"
cat "$RECORD_DIR/volumes.txt"
grep -q "^${OLD_VOL}[[:space:]]in-use[[:space:]]" "$RECORD_DIR/volumes.txt" || { echo "The old data volume is not in use." >&2; exit 1; }
if [ "$RECORDED" != none ]; then mv -f "$RECORD" "$RECORD_DIR/attempt_${ATTEMPT}_back.txt"; fi
echo "The way back is finished. The host runs on the old data volume $OLD_VOL."
if SAVED="$(saved_failed)" && LISTED="$(volumes_named "$FAILED_DATA,$FAILED_SCRATCH")" && FAILED_LINES="$(failed_lines "$SAVED $(without "$LISTED" "$SAVED")")"; then
  if [ -n "$FAILED_LINES" ]; then printf '%s\n' "$FAILED_LINES"; fi
else
  echo "The failed volumes are not listed, because a read failed. Before the next move, run this script again to list them." >&2
fi
