---
title: Terraform state migration
description: How the state of the six stacks moves into the project bucket, what protects it, the owner steps and rollback.
last_updated: 2026-12-19
---

# Terraform state migration

Each stack keeps its Terraform state in a local `terraform.tfstate` file until its move. The migration copies each file once into the project bucket, checks the copy, switches the stack to the Amazon Simple Storage Service (S3) backend and refuses a second run. The OpenID Connect (OIDC) plan role stays disabled until all six stacks are moved. The owner then enables the role in a separate change.

## Contents

- [Terminology](#terminology)
- [Design](#design)
- [What the script proves](#what-the-script-proves)
- [Owner order](#owner-order)
- [After the move](#after-the-move)
- [Rollback](#rollback)
- [Accepted risks](#accepted-risks)

## Terminology

- **Wrapper**: `scripts/infrastructure/terraform.sh`, the script that plans and applies a stack. Before each plan and apply it writes the stack's inputs with a renderer script, `scripts.infrastructure.render_project_config` for the storage stack.
- **Migration script**: `scripts/infrastructure/state_migration.py`. Its steps are `backend`, `check`, `plan`, `migrate`, `verify` and `approve-plan`.
- **Prefix sheet**: `scripts/infrastructure/owner/state_prefix_apply.sh`, the owner script that applies the state protection to the bucket.
- **Move sheet**: `scripts/infrastructure/owner/state_migration.sh`, the owner script that moves the state of one stack.
- **Record**: a JavaScript Object Notation (JSON) file in the Git-ignored folder `plans/state_migration/`. `state_protection.json` holds the approved administrator. `<STACK>.json` holds the stage of the move of one stack, where `<STACK>` is the stack name.

## Design

- **Where:** the project bucket, key `terraform_state/<STACK>/terraform.tfstate`, for the stacks `storage` (the `infra` root), `iam`, `platform`, `services`, `jobs` and `alerts`. Workspaces would use `terraform_state/<STACK>/workspaces/`, so every state request stays under the prefix that the bucket policy and the plan role policy name.
- **Backend:** `infra/<STACK>/backend.tf` holds the key, `use_lockfile = true` and `encrypt = true`. The lock is the S3 lock file `terraform.tfstate.tflock` beside the state (a conditional write), so the backend needs no DynamoDB table. The bucket, the region and the profile come from `terraform init -backend-config` options, so no account value is committed. The migration script writes the file (`state_migration backend`) and the owner commits it after the move.
- **Protection** (`infra/main.tf`, switch `terraform_state_enabled`, applied by the prefix sheet): versioning is on. Replaced state versions expire after 90 days and the current state never expires. The project user may read and write the exact state key and the exact lock key of each of the six stacks, the iam stack included. The project user may use no other key. The bucket policy denies the whole prefix to every other principal except the plan role and the recovery administrator named in `terraform_state_admin_principals`. The policy also denies `terraform_state/iam/` to the plan role.
- **Approved inputs of the storage stack:** the switch and the administrator are inputs of the storage stack. A storage plan made without them removes the state statements and lifecycle rules of the bucket. So the wrapper keeps the approved administrator in the record `plans/state_migration/state_protection.json` (owner only):
  - `terraform.sh --state-admin ... apply` writes the record through `scripts/infrastructure/state_protection.py`.
  - The record holds the administrator, a digest of the bucket and the account from `.env` and a status. The wrapper refuses a record of another deployment.
  - The apply writes the status `pending` before it runs. A pending record is no approval, so a failed apply leaves nothing approved.
  - The status becomes `verified` only after the apply exits 0 and the wrapper reads back the live bucket. The bucket policy must be exactly the one `infra/main.tf` writes for that administrator (the same comparison as plan approval and the final check of the sheets). Both state lifecycle rules (`expire_replaced_state_versions` and `expire_saved_plans`) must each be whole as `infra/main.tf` writes them. No other rule may expire state.
  - From then on, the wrapper passes the verified administrator to the renderer on every storage render. So every plan and apply through the wrapper carries `terraform_state_enabled` and the administrator with no option.
  - The wrapper refuses a different `--state-admin`. The plan check at apply refuses a saved plan without the two inputs.
  - `state_migration plan` for the storage stack stops without a verified record. It also stops when the variables of the plan do not hold the approved inputs.
- **A checkout without the record fails closed:** when the checkout has no verified administrator, the wrapper reads the live bucket policy before every storage `plan` and `apply`. It does not read the policy for `validate`. When the bucket already holds any state statement, the wrapper refuses the render, because a plan without the inputs would remove the protection. The wrapper also refuses the render when it cannot read the policy. A bucket with no policy has no protection to remove. To remove the protection on purpose, the owner runs the plan and the apply with `--disable-state-protection` as a separate owner step and then deletes the record by hand. The wrapper refuses `--disable-state-protection` together with `--state-admin`.
- **Profile:** all six stacks, the iam root included, are moved and read with the project profile of `.env`, the project's administrator inside the permissions boundary. The migration script takes no administrator profile. It refuses a profile that does not sign in as the project user. The backend of the iam root keeps the project profile also for a bootstrap apply that names an administrator for the provider.

## What the script proves

### Checks of the bucket

The migration script first reads the bucket. The identity must be the project user, for every stack. The version history must be on.

The bucket policy must be the one `infra/main.tf` writes with the state prefix on: the transport deny and the eight state and saved plan statements, each compared whole. Every resource set, action set, principal and principal list of a condition must be exact. The script refuses an extra, missing or repeated statement, an extra or missing key or principal and any wildcard.

Policies and lifecycle rules are compared in one canonical form (`state_protection.normal_policy` and `normal_rule`). Only the forms that the Amazon Web Services (AWS) documentation gives for the same document do not count. Examples are the order of statements and values, one value or an array of it, `"*"` or `{"AWS": "*"}` for everyone, the case of action and condition key names and a lifecycle rule's deprecated top-level `Prefix` or its `Filter.Prefix`. Each mapping cites its AWS page in the function's docstring. The script refuses an element or field that it cannot map exactly.

The administrator is the one principal that the two prefix denies exempt, beside the project user and the plan role: one role or user of the account, named without a wildcard. The script never takes the administrator from the live policy. `approve-plan` compares the planned policy with the administrator that `--state-admin` names. The read-back compares the live policy with the same administrator. The check before a move, the final check of the prefix sheet and the move itself compare the live policy in the same way with the administrator of the verified record. They stop when this checkout holds no verified record of this deployment.

### Checks of the lifecycle rules

The two state lifecycle rules must each be present once and whole, as `infra/main.tf` writes them:

- `expire_replaced_state_versions`: enabled, `terraform_state/`, replaced versions expire after 90 days, delete markers are cleaned up and the current state never expires.
- `expire_saved_plans`: enabled, `terraform_plans/`, current objects expire after 7 days and replaced versions after 1 day.

`approve-plan` compares the planned rules with the expected rules. The read-back compares the live rules with the same expected rules. The script refuses any other field. The script also checks every other enabled rule against the twelve keys of the six stacks (`terraform_state/<STACK>/terraform.tfstate` and its `.tflock`):

- No other enabled rule may be able to expire the current state or lock object of any of the six stacks. The script checks each rule with an expiration in days or by date against the twelve keys by its prefix. A rule with only a tag condition, an object-size condition or a tag beside a prefix that a key has counts as a rule that reaches the keys.
- No other enabled rule that reaches the keys by the same test may expire their replaced versions sooner than 90 days. This applies to a rule that is bucket wide, on a parent prefix such as `terraform_` or an `And` with one. A rule that keeps a number of newer versions and names no days counts as sooner.
- No other enabled rule that reaches the keys by the same test may move their current or replaced versions to another storage class, because Terraform cannot read an archived state object.

### Checks of the workspace

Only the default workspace moves. The script refuses a named local workspace before it copies anything. It also refuses a selection other than `default`.

### Copy and switch

The script then copies the state with a write that refuses an existing key, reads it back and compares the bytes and the fingerprint (serial, lineage, resource count and instance count). It runs `terraform init -reconfigure`: Terraform sees equal states, moves nothing and empties the local file. Then the script reads the state through the backend with `terraform state pull`. The fingerprint must equal the local one at each step.

The plan before and the plan after must give the same change list, which holds every resource change and every output change. The script refuses a plan that exits with changes but lists none. `verify` needs the exact recorded fingerprint (it refuses a higher serial) and an S3 object whose SHA-256 equals the record, so `verify` runs before any apply.

The script writes the stage of the run to the record `plans/state_migration/<STACK>.json`: `copied` before the switch, `switched` when the state read through the backend equals the local one and `done` only after `verify` passes. The script refuses a second run for a stack with the record `done`. It refuses a remote key that holds other bytes than the local state. It adopts a remote key with the same bytes.

### Resume after a stop

A stopped run resumes from its recorded stage:

- **After the copy and the backend file:** `plan --phase before` keeps the list from before the move, because a new plan cannot run on a stack with an uninitialized backend. Then `migrate` continues.
- **After the switch and before the last record:** the first step of the sheet (`check`) prints `check: resume`. The local state is empty by design, so that step checks only the identity. Then `plan --phase before` keeps its list. It stops when that saved list is missing, because a new list made through the switched backend would hide a change made after the switch. In that case, restore the original list from `plans/state_migration/` first. `migrate` reads the state through the backend and the bucket. When both equal the record, `migrate` writes `switched` and copies nothing. The sheet then runs `plan --phase after` and `verify`. Only `verify` writes `done`.
- **Between `migrate` and `verify` (record `switched`):** the move sheet resumes the same way.

A failed read through the backend puts back the original local bytes and the backend settings that Terraform cached before the switch (`.terraform/terraform.tfstate`). The script prints `backend: restored` only after an ordinary local `terraform state pull` reads the original state. When that read fails, the step ends with exit code 3 and the message that the stack is not back on its local state. The sheet then stops with the rollback pointer and no success line.

### End-to-end test

The end-to-end (E2E) test is `scripts/infrastructure/run_state_migration_e2e.py`. It uses real Terraform and a loopback stand-in of the bucket. It covers these cases:

- the full run of all six stacks, the second-run refusal, an interrupted copy, a read-back mismatch and a lost write race
- the refused starting states, including each policy and lifecycle defect and the named workspaces
- the three resume points, a tampered verification, an output-only plan and the approved storage inputs
- the shape check of the prefix plan (moves, imports, output changes and the delta inside the two resources)
- the fail-closed state protection, the lifecycle rules by key and the documented forms of the policy and the lifecycle rules on every path that compares them
- the first prefix apply with no record and the retry against a live bucket with a wrong deny or a state rule that expires current state
- the missing saved before-list after the switch, the failed restore, the profile split, a linked state file and the backend text

## Owner order

### Before you start

- Check that the project profile in `.env` signs in as the project user. Both sheets use the project profile.
- Choose the state administrator, the principal that can recover the state: one role or user of the account, named without a wildcard. The prefix sheet asks for it as `role/NAME` or `user/NAME`.
- Apply the policies of the project profile before you move the iam stack, because the iam plan reads the stack as the project profile.
- Use the checkout whose stack folders hold the live `terraform.tfstate` files.
- Start no apply, host session change or other Terraform command of a stack while its move runs.

### Steps

1. Run the prefix sheet:

   ```sh
   scripts/infrastructure/owner/state_prefix_apply.sh
   ```

   The prefix sheet plans the state protection for the storage stack. The log has no color codes. The sheet reads the JSON of the saved plan and makes these checks:

   - The plan holds exactly two changes, both in place: `aws_s3_bucket_lifecycle_configuration.data` and `aws_s3_bucket_policy.tls`, each with the actions `["update"]`.
   - The plan holds no moved or imported resource and no output change.
   - Inside the two resources, only the state statements of the bucket policy and the two state rules of the lifecycle configuration differ from the state.
   - Each of the two state rules is, whole, the rule that `infra/main.tf` writes: the ID, the filter, the status and every expiration, version and transition field. A retry that holds the policy or the rules as no change gets the same comparison.

   The sheet stops on a failed check. Otherwise it prints the SHA-256 of the saved plan file.

2. Type `apply`, a space and the first 12 characters of that SHA-256 when the sheet asks. The sheet applies the plan file only if the file still has the same SHA-256. Then it reads the live bucket.

3. Move the stacks with the move sheet, one at a time, in this order. Type `migrate` when the sheet asks:

   1. The storage stack:

      ```sh
      scripts/infrastructure/owner/state_migration.sh storage
      ```

   2. The alerts stack:

      ```sh
      scripts/infrastructure/owner/state_migration.sh alerts
      ```

   3. The jobs stack:

      ```sh
      scripts/infrastructure/owner/state_migration.sh jobs
      ```

   4. The platform stack:

      ```sh
      scripts/infrastructure/owner/state_migration.sh platform
      ```

   5. The services stack:

      ```sh
      scripts/infrastructure/owner/state_migration.sh services
      ```

   6. The iam stack, last:

      ```sh
      scripts/infrastructure/owner/state_migration.sh iam
      ```

4. Commit the six `backend.tf` files: `infra/backend.tf` of the storage stack and `infra/<STACK>/backend.tf` of the other five stacks. Leave the OIDC plan role disabled.

### Check the result

- The last step of the prefix sheet reads the live bucket and stops unless the protection is there.
- For each stack, the move succeeded only when all three of these hold:
  - The move sheet exits with status 0.
  - The `verify` step prints `verify: equal` and then `plans: equal`.
  - The record `plans/state_migration/<STACK>.json` holds the stage `done`. Only `verify` writes that stage, after `plans: equal`.
- The `migrate` step prints `migration: done` when the backend is switched, before `verify` and the comparison of the two plans. That line alone does not show success.
- At its end the move sheet lists the `backend.tf` files that Git shows as new or changed.

### If a step fails

- **The prefix sheet stops after a partial apply:** the record is still `pending`. Run the prefix sheet again. For an update that the new plan holds as no change, the shape check reads the live bucket. It accepts the omission only when the live bucket shows that update (the detailed policy and lifecycle checks of the final check, with the administrator in the prefix deny). It checks the remaining change. You confirm that change by its SHA-256 as before.
- **No change remains and both updates are live:** the apply finished and only its read-back failed. The saved plan holds no change. Confirm it by its SHA-256 as usual. The apply changes nothing and the read-back of the wrapper marks the record `verified`.
- **The prefix plan lacks an update:** a plan that holds both updates (the first apply) needs no record. Without a pending record of that administrator, the sheet refuses a plan that lacks an update.
- **The move sheet stops:** read the status line, fix the cause and run the move sheet again. A step that finished is not repeated. A stack that finished is refused.
- **The move sheet says that the stack is not back on its local state:** follow the [rollback](#rollback) before any other step.

## After the move

Terraform empties the local `terraform.tfstate` and keeps the old content in `terraform.tfstate.backup`. When the file is a link, Terraform empties the file that the link points to. The copy of the state that the migration script keeps stays in `plans/state_migration/<STACK>.local_state.json` (owner only).

Two project tools read the state of a stack through Terraform (`terraform state pull`), so they work for a moved stack. `host_session` takes the serial of the services state from it. `alert_email` (`state_addresses`) takes the resources of the alerts state from it.

The two tools decide whether a stack has a state with these rules:

- An empty or missing local file counts as no state when the backend holds none.
- A backend with no state object counts as no state too. `state pull` then prints an empty state with serial 0 and no lineage. `state list` fails with "No state file was found".
- `terraform state push` can persist the same document, so the tools ask `state list`, which succeeds for a persisted state.
- A state in the bucket counts when no local file exists.
- A persisted state with no resources is still a state.

## Rollback

Run every command below from the stack folder (`infra` or `infra/<STACK>`) and write the record paths as absolute paths. First set `RECORD=` to the absolute path of the `plans/state_migration` folder of the repository root, because a relative `plans/...` path resolves inside the stack folder.

- **Stopped before `backend: switched`:** you have nothing to undo. The local state and the stack folder are as they were. A copy that was written stays in the bucket and the next run adopts it. If the copy holds other bytes, an administrator deletes `terraform_state/<STACK>/terraform.tfstate` and the next run copies again.
- **A failed switch:** the migration script removes `backend.tf`, writes the original bytes back to the local file, puts back the backend settings that Terraform cached and checks that a local `terraform state pull` reads the original state. It prints `backend: restored` only after that check. Any other line starting `backend: restore failed` means that the stack is not recovered. Then copy `$RECORD/<STACK>.local_state.json` to `terraform.tfstate`, remove `.terraform/terraform.tfstate` and `backend.tf` and run `terraform init -reconfigure -input=false -lockfile=readonly`.
- **After `migration: done`:** no apply may run. Then, in the stack folder:
  1. Run `terraform state pull > "$RECORD/<STACK>.pulled.json"`. This file holds any change applied after the move.
  2. Check that the command succeeded and that the file is not empty and is JSON (`python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$RECORD/<STACK>.pulled.json"`). Stop here if any of these checks fails, because the local state is still the old copy.
  3. Only then remove `backend.tf`, copy the pulled file to `terraform.tfstate` and remove `.terraform/terraform.tfstate`.
  4. Run `terraform init -reconfigure -input=false -lockfile=readonly`.
  5. Run a plan through the wrapper. The plan must show the change list of the plan after.
  6. Delete `$RECORD/<STACK>.json`. An administrator then deletes the remote key before a new migration, because the remote state differs from the old local copy after any apply.
- **A stuck lock:** the lock file is `terraform_state/<STACK>/terraform.tfstate.tflock`. Its content names the holder (`Who`, `Operation`, `Created`, `Info`).
  1. Read the lock with `aws s3 cp s3://<BUCKET>/terraform_state/<STACK>/terraform.tfstate.tflock - --profile <PROFILE>`, where `<BUCKET>` is the project bucket and `<PROFILE>` is the profile of the stack.
  2. Unlock only when the `Created` time is old and the `Who` machine shows no Terraform process that works on that stack. A plan started inside the stack folder has no stack name in its command line, so check both the working directory and the command line of every Terraform process on that machine. `pgrep -x terraform` lists the process IDs. For each ID, `lsof -a -p <PID> -d cwd -Fn` shows its working directory and `ps -o command= -p <PID>` shows its command line.
  3. Wait for a live holder and never unlock it. A process whose working directory is the stack folder holds the lock. So does a process whose command line has `-chdir=` with the stack folder.
  4. Run `terraform force-unlock <LOCK_ID>` in the stack folder, with the lock ID from the lock content or the error. Terraform compares the ID with the lock and refuses a different one. Do not delete the lock key by hand, because that skips the ID check.
- **A lost local state:** S3 versioning keeps replaced versions for 90 days. The migration backup holds the state from before the move.

## Accepted risks

The threat model of the project (owner decision of Nov 20 2026) is a trusted host. Inputs that a party with the project's own roles crafts are Info and are not defended against here:

- `TF_WORKSPACE` or `TF_DATA_DIR` set in the environment of the owner's shell. The migration script refuses `TF_CLI_ARGS*` and the named local workspaces it finds in the stack folder. A variable that moves the workspace or the data folder of Terraform still changes what `terraform state pull` reads.
- A hand-swapped pulled state, which is a state source replaced by hand between the steps. The fingerprint (serial, lineage and counts) and the digest in the record catch a change by accident. They do not catch a change made on purpose by someone who also edits the record.

A wildcard role or an extra principal in the deny exception list of the bucket policy is not an accepted risk. The policy check (`check_policy` in `scripts/infrastructure/state_protection.py`) compares each statement whole with the statement that `infra/main.tf` writes, its principals and conditions included. It refuses any difference.
