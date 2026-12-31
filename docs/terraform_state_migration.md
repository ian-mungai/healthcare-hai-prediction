---
title: Terraform state migration
description: How the state of the six stacks moves into the project bucket, what protects it, the owner steps and rollback.
last_updated: 2026-12-26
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
- **Encryption of the state:** once the data key exists, `terraform init` also passes `kms_key_id` (the data key, from `DATA_KEY_ARN`), so each state and lock write names SSE-KMS with the data key. The bucket policy requires that of every write after the [data key cutover](#data-key-cutover). Before the key exists the init names no key and the writes are SSE-S3, which the bucket accepts until the cutover requires the key. Which of the two a run may do comes only from the cutover record in the bucket (the recorded stage, below). Without that record the script initializes no migrated backend and copies no state.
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

After the data key exists the policy may also hold the statements of the data key and of the access logs (`data_key_cutover.policy_additions`): the deny of the log prefix from the recorded stage `key`, the two statements of the access logs for the approved reader and the two write denies from the stage `roles-named`. Each group must be whole and equal to what `infra/main.tf` and `infra/logging.tf` write. The key comes from the cutover record and the reader from the access logging record, never from the policy under check.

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

### Admission of the local state and the input files

Before anything is written, `check`, `plan --phase before` and `migrate` admit the local state only when Terraform reads it back unchanged. The script runs `terraform state pull` with the local backend in a private scratch folder that holds only the exact bytes it will copy, so the stack's `backend.tf` and cached settings take no part and nothing in the stack folder changes. The state Terraform reads back must be the same document as those bytes, by the exact comparison below. This read-back is the authority. It refuses by name a top-level field that Terraform drops on read. It also refuses a document Terraform cannot read (a format version written as `4.0`). Nothing is copied, backed up or recorded, so a corrected file can be migrated. The version, JSON and duplicate-key checks before it name the common causes first. Admission also builds the migration record that `migrate` would write from the state and reads it back through the same parse and closed schema as every step's record read (below). A state whose record would be refused, such as one with an empty lineage, is refused here by name (`local state: its migration record would be refused`), so no step writes a record that a later step refuses. `migrate` builds both records it writes (`copied` and `switched`) before its first write and writes exactly those bytes.

Every step reads the migration record `plans/state_migration/<stack>.json` against a closed schema before it uses it: exactly the fields `stack`, `stage`, `serial`, `lineage`, `resources`, `instances`, `sha256` and `at`, the stack's own name, a stage of `copied`, `switched` or `done`, whole numbers at or above 0 for the serial and the counts, a non-empty lineage, a SHA-256 of 64 lowercase hexadecimal characters, a non-empty time and no key written twice. A record that fails it stops the step by name (`record: cannot be read`, with the rule it fails and none of its values) before the step writes anything: no backup, no remote key, no `backend.tf` and no init. A folder or any other entry that is not a readable file where the record belongs is refused the same way (`record: the record is not a readable file`). Every step reads only regular files. It checks the kind of each input by `lstat` before it opens it (one symbolic link to a regular file is followed), opens it without waiting for a writer and checks the opened file again before it reads. A named pipe, a socket, a folder or a link to any of them at the record, the backend settings Terraform cached (`.terraform/terraform.tfstate`), the selected workspace (`.terraform/environment`), the local state, a change list, `backend.tf` or the saved plan of `approve-plan` stops the step by name without blocking (`... is not a readable file`). Before its first write each step checks only the paths it will write in the branch it takes: a path that the step does not use is never judged, so a folder at an unused temporary name changes nothing. The record folder must be a folder or absent (`record folder: ...`). A file it replaces (the record, the backup, a change list) must be absent or a file. A file it writes in place (the temporary name it writes through, the saved plan, `backend.tf`, the cached backend settings) must be absent or a regular file, never a symbolic link (`backend: backend.tf is a symbolic link`). `.terraform` must be a folder or absent (`local state: .terraform is not a folder`).

Every step that runs Terraform in the stack folder (or the project wrapper, which renders the inputs there) first admits the stack-folder paths that its Terraform calls open, before it writes anything or starts Terraform. Admission reads each path's kind by `lstat` and opens nothing. A path that is absent passes. A path of the wrong kind stops the step by name (`... is not a readable file` or `... is not a folder`) without blocking, however long Terraform would wait on it. The kinds are a regular file (one symbolic link to a regular file stands for it) for each file path and a folder for `.terraform` and `terraform.tfstate.d`. Every configuration file (`*.tf` and `*.tf.json`) and every variables file (`terraform.tfvars`, `terraform.tfvars.json`, `*.auto.tfvars` and `*.auto.tfvars.json`, a folder included) of the stack folder must also be a regular file. Terraform skips configuration names that start with `.`, end with `~` or start and end with `#`. It skips a folder with such a name too. `init`, `state pull` and `plan` open the configuration, the variables files, `.terraform`, its backend settings (`.terraform/terraform.tfstate`), the selected workspace (`.terraform/environment`), the module list (`.terraform/modules/modules.json`) and the dependency lock file (`.terraform.lock.hcl`). A local call and `init` on the S3 backend also open the local state (`terraform.tfstate`), `init` on the S3 backend the workspace folder (`terraform.tfstate.d`) and a local `plan` the local lock (`.terraform.tfstate.lock.info`). `show` opens the variables files, `.terraform`, the selected workspace, the module list and the lock file. `version` opens the lock file. A path that no call of the step opens is never judged. The paths per step:

| Step | Admitted before the first write or Terraform call |
| --- | --- |
| `backend`, stack not migrated | none (no Terraform runs. The file rules above read `backend.tf`, `.terraform` and its settings) |
| `backend`, migrated stack | configuration (`backend.tf` included), variables files, `.terraform`, backend settings, selected workspace, module list, lock file, local state, workspace folder |
| `check` | `.terraform`, backend settings, selected workspace, local state, lock file (the version call). The resume branch runs no Terraform and admits none |
| `plan --phase before`, a plan kept after the copy | none (no Terraform runs) |
| `plan --phase before` or `after`, local backend | configuration, variables files (the rendered inputs `deployment.auto.tfvars.json` included), `.terraform`, backend settings, selected workspace, module list, lock file, local state, local lock. For the `jobs` stack it also admits every `*.tf` entry in the stack folder (hidden names and folders included) and the image record `infra/services/images.auto.tfvars.json` when its selection needs an image. For the `services` stack with a project name other than the default it also admits every `*.tf` entry in the stack folder (hidden names and folders included) |
| `plan --phase before` or `after`, switched backend | the same without the local state and the local lock |
| `approve-plan` | the saved plan (at most one symbolic link to a regular file, never a chain), variables files, `.terraform`, selected workspace, module list, lock file |
| `migrate`, fresh | configuration, variables files, `.terraform`, backend settings, selected workspace, module list, lock file, local state, workspace folder |
| `migrate`, resumed | configuration, variables files, `.terraform`, backend settings, selected workspace, module list, lock file |
| `verify` | the same as `migrate` resumed |

On the storage stack the plan renders its inputs into the stack folder, so the plan admits the stack folder first and the wrapper writes the inputs only after it passed. The list comes from probing real Terraform with a named pipe at each candidate path (`terraform_reads*.log` in the build evidence).

Both plan phases also admit what the wrapper's renderer reads outside the stack folder, before the first write and before any read of another stack. `terraform output` opens the other stack's configuration, `.terraform`, backend settings, selected workspace, module list and lock file, plus its local state while its backend is not switched. It opens no variables file. Admission of those dependencies runs in two passes. Pass 1 first checks by `lstat` that each dependency's stack folder is a real folder (a link, a missing folder or any other entry is refused before any path inside it is looked at), then admits its backend marker path and shared paths with no content read. Pass 2 runs only after pass 1 finished for all dependencies: it reads each dependency's backend marker and, while its backend is not switched, reads its selected workspace and admits its local state. The backend marker and selected workspace reads are therefore the only reads of another stack that can come before a backend-specific refusal. The plan's own stack folder passes the same folder check first. So does the `infra/services` folder when the plan admits the image record. A refusal names that stack (`<stack> stack outputs: ...`). A stack or path that no branch of the renderer reads is not judged.

The migration helper supports only the default workspace. A dependency with a local backend whose `.terraform/environment` names any other workspace is refused before any `terraform output`, by a line that names the stack and the selected workspace. An absent file and `default` pass. The plan runs the wrapper with `TF_WORKSPACE=default`, so every dependency `terraform output` reads the state path that admission judged.

| Plan of | Stacks whose outputs the renderer reads | Renderer files also admitted |
| --- | --- | --- |
| `services` | platform | every `*.tf` entry in the stack folder (hidden names and folders included) when the project name is not the default |
| `alerts` | platform | none |
| `jobs` | by the committed switches: services (host or publisher job), platform (a `metadata` host job, a `promote` host job or the bronze job), storage (publisher job and at the recorded stage `pre-key` every plan: its state, through `terraform state pull`) | every `*.tf` entry in the stack folder (hidden names and folders included) and the image record only when the selection needs an image |
| `iam` | storage, only with `data_key_enabled` in a preparation file the renderer accepts (its output `data_key_arn`: the iam stack moves after the key) | `config/aws/iam_preparation.json`, `config/lakehouse/bronze_tables.json` (only with a named collection) |
| `storage`, `platform` | none | none |

At the recorded stage `pre-key` the script plans `storage` and `jobs` with the wrapper's `--before-data-key`, because their committed inputs otherwise need a key that does not exist. The `iam` stack has no plan before the key: its render needs the key, so it moves after the administrator created the key (data key cutover step 2). `terraform state pull` also opens the variables files of the storage stack, so admission covers them for such a plan.

Known limits of plan admission: invalid content in a regular dependency file can be refused after the record folder exists. A hand-run `terraform.sh` has no admission.

### Copy and switch

The script then copies the state with a write that refuses an existing key, reads it back and compares the bytes and the fingerprint (serial, lineage, resource count and instance count). It runs `terraform init -reconfigure`: Terraform sees equal states, moves nothing and empties the local file. Then the script reads the state through the backend with `terraform state pull`. The fingerprint must equal the local one at each step.

The state read through the backend must be the same state as the local one. Every comparison of two state documents compares every field and every value exactly: numbers keep the text they were written with, so no parse rounds a 21-digit decimal, a number never equals a string or a Boolean. A document with a key written twice in one object is refused (a local state with one is refused before anything is copied, so a corrected file can be migrated). A `terraform_version` part of any length is compared without an integer parse. Only the layout and the key order may differ. Terraform writes the entries of `check_results` and the objects of each entry, in a new random order on every read, so their order does not count either and every entry is compared exactly. The one exception is `terraform_version`, which Terraform rewrites to its own version on every read: it passes by the project's version rule, the same major and minor version with the reading Terraform at or above the version that wrote the state (a state of Terraform 1.16.1 read by 1.16.4 passes, one of 1.15.x or 1.16.5 does not). Terraform itself reads more than this rule accepts, so the migration checks the local state's version against the pinned Terraform (`terraform version -json`) before it copies anything and refuses by name, leaving no remote object and no record. A local state with a number JSON does not allow (NaN or Infinity) is refused the same way.

The plan before and the plan after must give the same change list, which holds every resource change and every output change. The script refuses a plan that exits with changes but lists none. `verify` needs the exact recorded fingerprint (it refuses a higher serial) and an S3 object whose SHA-256 equals the record, so `verify` runs before any apply.

The script writes the stage of the run to the record `plans/state_migration/<STACK>.json`: `copied` before the switch, `switched` when the state read through the backend equals the local one and `done` only after `verify` passes. The script refuses a second run for a stack with the record `done`. It refuses a remote key that holds other bytes than the local state. It adopts a remote key with the same bytes.

### Resume after a stop

A stopped run resumes from its recorded stage:

- **After the copy and the backend file:** `plan --phase before` keeps the list from before the move, because a new plan cannot run on a stack with an uninitialized backend. Then `migrate` continues.
- **After the switch and before the last record:** the first step of the sheet (`check`) prints `check: resume`. The local state is empty by design, so that step checks only the identity. Then `plan --phase before` keeps its list. It stops when that saved list is missing, because a new list made through the switched backend would hide a change made after the switch. In that case, restore the original list from `plans/state_migration/` first. `migrate` reads the state through the backend and the bucket. When both equal the record, `migrate` writes `switched` and copies nothing. The sheet then runs `plan --phase after` and `verify`. Only `verify` writes `done`.
- **Between `migrate` and `verify` (record `switched`):** the move sheet resumes the same way.

A failed read through the backend puts back the original local bytes and the backend settings that Terraform cached before the switch (`.terraform/terraform.tfstate`). An ordinary local `terraform state pull` with no `backend.tf` must then read the original state (the same comparison). Only then does the script put `backend.tf` back exactly as the step found it (absent or an accepted earlier file with its bytes and line endings) and print `backend: restored`. When that read fails, the step ends with exit code 3 and the message that the stack is not back on its local state. The sheet then stops with the rollback pointer and no success line.

### End-to-end test

The end-to-end (E2E) test is `scripts/infrastructure/run_state_migration_e2e.py`. It uses real Terraform and a loopback stand-in of the bucket. It covers these cases:

- the full run of all six stacks, the second-run refusal, an interrupted copy, a read-back mismatch and a lost write race
- the refused starting states, including each policy and lifecycle defect and the named workspaces
- the three resume points, a tampered verification, an output-only plan and the approved storage inputs
- the shape check of the prefix plan (moves, imports, output changes and the delta inside the two resources)
- the fail-closed state protection, the lifecycle rules by key and the documented forms of the policy and the lifecycle rules on every path that compares them
- the first prefix apply with no record and the retry against a live bucket with a wrong deny or a state rule that expires current state
- the missing saved before-list after the switch, the failed restore, the one project profile for all six stacks, a linked state file and the backend text
- the first storage of a new account, with each command taken from its block in this guide and run in the order of the guide: steps 3 to 5 of the first storage, the way back with the answers of its step 1, another bucket name and steps 1 to 4, 8 and 9 of the order of a new account. The test holds its own copy of the commands and answers of those four lists. It reads each list as the page shows it and compares it with that copy before it runs a command. So change a command or an answer in both places. Beside them a list takes only prose. The test refuses another block, HTML, code of more than one word and a second numbered list. A paragraph, bullet or table cell that names an answer elsewhere must also stand in that copy, word for word. The test does not see a command in plain words or as one word of code, such as the emptying of a bucket in use. It also does not see a sentence that contradicts an answer without its name, the target of a link or a text outside the four lists

The test also covers the owner order below and the first steps of the data key cutover in their written order (the committed sheets, wrapper, renderers and IAM preparation with the real storage, IAM and jobs stacks: the detach of the old logging bucket, the refusal of the prefix sheet while the bucket still carries the old tags, the plan and apply that bring the storage stack to this code, the state prefix apply, `record pre-key`, the five moves (`storage`, `alerts`, `jobs`, `platform` and `services`), the IAM move and the IAM plan each refused before the key with no role created, the check of the detach, the administrator's plan of the key on its own, `review-key` refused to the project profile, the administrator's `review-key` and the check that the whole ARN of every principal named in the printed key policy exists in a stand-in of IAM that holds only the role of the running host and the names of the eight permissions boundaries. Each IAM request must decode exactly into the input of its operation in the installed botocore IAM service model and meet every constraint that the model states for each member at every depth (required, length, size, pattern and enum). Every policy document that the stand-in keeps must parse into one closed form (version, statements, effect, principals, actions, resources and conditions). The printed key policy must parse into the same form. The stand-in also refuses a role with another boundary, a second role, policy or provider of one name, a trusted principal that does not exist, an issuer with a query, a port or no https, a full quota and every operation or list filter that it does not model. The stand-in records every request that it refuses. The case fails on any one of them, also when Terraform sent it again with success. It does not prove that the boundaries exist in the account or what they allow, that AWS accepts the actions, resources, condition keys and service principals of a policy, that the account has the default quotas or that KMS accepts the key policy. The attended apply proves those. The resources of the IAM stack that are no part of IAM are in its state before the case starts, so their creation is not covered. The case ends at the administrator's review of the key. Three steps have no stand-in and stay attended: the create of the eight permissions boundaries, the update of the project user's policies (`infra/iam/scripts/manage_policies.py`) and the apply of the key, which needs KMS, with what follows it (the IAM move, the one IAM apply with the key grants and the key policy update that names the roles). The guards of the later steps have their own cases with saved plans. Their applies in this order are proven only in the attended run).

Every refused starting state is refused by `check` and `migrate` (and by `plan --phase before` when the local state causes it) with no remote key, record, backup or backend file. An ordinary `terraform state pull` works afterwards. The record admission covers a string serial, a Boolean count, a fractional count, a negative serial, a missing digest, a serial written twice, an added field, an unknown stage or one of another type, an empty lineage, a digest in capitals or too short, the record of another stack and a list instead of an object: each is refused by name by the backend step before it changes `backend.tf` or the cached settings (an earlier file with the cached `encrypt` of a real init). `check`, both plans, `migrate` and `verify` refuse a bad record the same way. A bad record before the copy stops `migrate` before it writes anything. Every rule a later step applies to what a step writes is applied before the first write: a local state whose record would be refused (an empty lineage, a negative, fractional, Boolean or string serial or a lineage that is not text) is refused by `check`, `plan --phase before` and `migrate` with nothing written. A folder at the record, its temporary name, the backup, its temporary name, the saved plan, a change list, `backend.tf` or the cached backend settings is refused by name without a traceback by every step that reaches it. Each case then migrates once its cause is fixed. Every restore is exact. A refused backend step keeps an earlier `backend.tf` with CRLF line endings and the cache byte for byte. A failed switch keeps an earlier `backend.tf` with CRLF line endings or its absence byte for byte. A named pipe, a socket, a folder and a link to a named pipe at every path each step reads are refused by name without blocking and before any write. Folders at every temporary and saved-plan path a step does not use leave each step passing. A regular file at `.terraform`, a `backend.tf` that is a symbolic link and a `backend.tf` with CR-only line endings (which Terraform's own `fmt` refuses while it reads CRLF) are refused before any PUT or record. The stack migrates once each is fixed. For the data key cutover it covers the backend step's end state on a migrated stack (a failed init and a failed state read, each run twice and then fixed, from the current file with a cached `encrypt`, from a missing file and from the earlier file (each refusal leaves the file and the cached settings as found and, from the earlier file, an ordinary `terraform state pull` still works), `TF_DATA_DIR` (with the stack's cache in place and moved) and `TF_WORKSPACE` refused before any file changes, a missing remote state object, a lower serial and another lineage refused, a rerun after a later apply that raised the serial passing while `verify` refuses it, a missing `.terraform` initialized again and checked in the bucket on every attempt with a `done` or a `switched` record and one changed resource output with the same serial, lineage and counts refused in either read), the exact comparison (a state that the pinned Terraform wrote with a 21-digit decimal, an integer above 2^63 and nested and list numbers migrates and verifies. Each value changed by the smallest step, a string, an integer, a decimal, a nested number, a list number, a number or Boolean of another JSON type and a key written twice, is refused by the switch, the backend step and `verify`), a state written by an earlier patch of the pinned Terraform (it migrates, verifies and passes the backend step, a failed switch on it is restored while a remote object of another major or minor version or of a later patch is refused) and a key created by a failed apply (a built-in Terraform resource stands in for the key: tainted, no output, the before-key render refuses, the replacing plan is refused and the retry after `untaint` applies with no delete).

## Owner order

These steps come before the data key exists. The committed configuration already holds the key, so the plans of the storage and jobs stacks take `--before-data-key`: the storage stack keeps the shape that is applied today (no key, no alias, no write deny and the logs in the separate logging bucket) and a jobs plan holds a stand-in key ARN of zeros. The sheets pass the option themselves. The wrapper takes it for a storage plan or apply and for a jobs plan, never for a jobs apply and never for the IAM stack. Each render with it reads the storage state and refuses once that state holds a data key. The IAM stack is rendered and applied once, with the key that the administrator created: it neither moves nor plans before the key (data key cutover step 2).

### Before you start

- Check that the storage stack is applied: `terraform -chdir=infra output bucket_name` prints the bucket of `.env`. In a new, empty AWS account, do the [first storage of a new account](#first-storage-of-a-new-account) first.
- Check that the project profile in `.env` signs in as the project user. Both sheets use the project profile.
- Choose the state administrator, the principal that can recover the state: one role or user of the account, named without a wildcard. The prefix sheet asks for it as `role/NAME` or `user/NAME`.
- Apply the policies of the project profile before you move the iam stack, because the iam plan reads the stack as the project profile.
- Use the checkout whose stack folders hold the live `terraform.tfstate` files. The move sheet refuses a stack that has no local state. In a new account, the [order of a new account](#order-of-a-new-account) says when each stack is applied and moved.
- Start no apply, host session change or other Terraform command of a stack while its move runs.
- In a confirmation word, put `PROJECT_NAME` of `.env` with hyphens in place of underscores for `<project-name>`. A command that gets another word prints the right one and changes nothing.

### First storage of a new account

For a new, empty AWS account only. The option `--new-account` plans and applies the storage stack without a key and without the write denies. It creates the seven resources of `infra/main.tf`: the bucket, its lifecycle rules, its ownership controls, its policy, its public access block, its default encryption and its versioning.

The option works only from nothing: the checkout holds no state of the storage stack and no account holds the bucket of `.env`. It does not go on with an apply that stopped.

In this section and in the [order of a new account](#order-of-a-new-account), each command that you run stands in a block of its own. Run the blocks of a step in their order. Where a step lists answers, the answer of its command decides. An answer that the step does not list means stop.

1. **Prepare the account** (administrator): create the project user and its access key and fill `.env`. The project profile of `.env` must sign in as that user.
2. **Apply the project user's policies** (administrator). Plan and read the steps:

   ```sh
   .venv/bin/python -m infra.iam.scripts.manage_policies plan --admin-profile <admin> --before-data-key
   ```

   Then apply that plan with the digest that the plan printed:

   ```sh
   CONFIRM_IAM_POLICIES=apply-<project-name>-policies .venv/bin/python -m infra.iam.scripts.manage_policies apply --admin-profile <admin> --before-data-key --digest <digest>
   ```

   The option `--before-data-key` leaves out the `kms` policy, because only that policy names the data key. It refuses `--data-key-arn` and a live `kms` policy that names a key. A missing `kms` policy proves nothing, so the command also asks the key service for the alias `alias/<project>_data_<environment>` with the administrator profile. It goes on only when the answer is that the alias does not exist. The administrator profile needs `kms:DescribeKey` for that read.
3. **Move a tracked `infra/backend.tf` aside** (project profile). The first apply of a stack writes local state, so the wrapper refuses the file. The move sheet writes the same text back. The command does nothing in a checkout without the file:

   ```sh
   if [ -e infra/backend.tf ]; then mv infra/backend.tf infra/backend.tf.aside; fi
   ```

   Then initialize the stack:

   ```sh
   terraform -chdir=infra init
   ```

4. **Plan and apply** (project profile):

   ```sh
   bash scripts/infrastructure/terraform.sh --new-account apply
   ```

   The command takes nothing after `apply`. It makes the plan itself from this checkout and `.env` and prints it. Read the plan. It must hold exactly the seven creates. The command then asks. Type `apply` and press Return to apply that plan. Any other answer applies nothing.
5. **Check the result** (project profile):

   ```sh
   bash scripts/infrastructure/terraform.sh --before-data-key plan
   ```

   - **`No changes`:** Go on. The first storage is applied.
6. Go on with the [order of a new account](#order-of-a-new-account). Its step 9 adds the retention options.

**What the option refuses:** the command takes no saved plan, no other action, no other stack and no other option of the wrapper. So it can apply only a plan that it made in the same run from this checkout and `.env`. Its inputs hold no key and no key administrator. It makes these checks before the plan and again before the question:

- The checkout holds no record of a deployment in `plans/`, no `backend.tf`, no switched backend and no state file `infra/terraform.tfstate`, whatever the file holds. It selects the default Terraform workspace and holds no named workspace. `TF_WORKSPACE` and `TF_DATA_DIR` are not set.
- S3 answers the project profile that the bucket of `.env` does not exist: status 404 with the code `NoSuchBucket`. Every other answer is refused: a bucket that exists, a denied read, another error and no answer.

Before the question it also reads the plan. The plan must be exactly one create of each of the seven resources. An output may be created.

A refused command applies nothing. The refusal names what the command found. Each one has its own way on:

| Found | Way on |
| --- | --- |
| A state file `infra/terraform.tfstate` | When the first apply finished (step 5 prints `No changes`), go on with the [order of a new account](#order-of-a-new-account). When it stopped, take the [way back](#way-back-after-a-first-apply-that-stopped). |
| A record of a deployment or a switched backend | The storage stack is applied already. Go on with the [order of a new account](#order-of-a-new-account) or the [owner order](#owner-order) at the step where the deployment stands. |
| A file `infra/backend.tf` | Do step 3, then run step 4 again. |
| A selected workspace that is not the default one | Select the default workspace, then run step 4 again. |
| Named workspaces in `infra/terraform.tfstate.d` | Move that folder away, then run step 4 again. The refusal comes also when the default workspace is selected, because Terraform would find the named ones. |
| `TF_WORKSPACE` or `TF_DATA_DIR` | Unset the variable that the refusal names, then run step 4 again. |
| A bucket that exists | When it holds data, the account is not new: take the [owner order](#owner-order) in the checkout that holds its state. When a first apply that stopped left it, take the [way back](#way-back-after-a-first-apply-that-stopped). |
| A denied read of the bucket | Apply the project user's policies (step 2), then run step 4 again. When S3 still denies the read, another account owns the name: take [another bucket name](#another-bucket-name). |
| Another answer of S3 or none | Run step 4 again later. |
| Another plan than the seven creates | The plan comes from this checkout. Use a clean checkout of a released commit and run step 4 again. |

#### Way back after a first apply that stopped

Only for a first apply that stopped after you typed `apply`. The command cannot go on with it, because it reads no state and no live bucket. Go back to nothing and start again, in this order:

1. **Remove the bucket** (administrator), with `S3_BUCKET`, `AWS_ACCOUNT_ID` and `AWS_REGION` of `.env`:

   ```sh
   aws s3api delete-bucket --bucket <bucket> --expected-bucket-owner <account> --region <region> --profile <admin>
   ```

   - **No output:** Go on. The bucket is removed.
   - **`NoSuchBucket`:** Go on. The create of the bucket failed or an earlier way back removed it.
   - **`BucketNotEmpty`:** Stop. S3 removes only a bucket without an object, without an old version of one and without a delete marker. Leave the state file where it is. When a deployment uses this bucket, the account is not new: take the [owner order](#owner-order), never this option. When only the stopped apply made the bucket and something was written into it since, no command of this repository finishes that apply. Save what you need from the bucket elsewhere, remove every object, old version and delete marker from it and run this step again.
   - **`AccessDenied`:** Stop. The policies of the project user hold no `s3:DeleteBucket`, so use the administrator. When the administrator gets this answer, another account owns the name: take [another bucket name](#another-bucket-name).
2. **Move the state file away** (project profile), after step 1 said to go on:

   ```sh
   if [ -e infra/terraform.tfstate ]; then ln infra/terraform.tfstate "infra/stopped_first_apply_$(date -u +%Y%m%dT%H%M%SZ).tfstate" && rm infra/terraform.tfstate; fi
   ```

   The command does nothing when the stopped apply left no state file. The new name holds the time, so each stopped apply keeps its own record. `ln` fails when the name exists and the state file then stays where it is: run the command again.
3. **Start again** (project profile), as in step 4 of the first storage:

   ```sh
   bash scripts/infrastructure/terraform.sh --new-account apply
   ```

   When this apply stops too, start again at step 1 of this list.

Any other answer to a command of this list means stop: fix its cause and run the same command again.

Nothing in the storage stack stops the removal. `prevent_destroy` in `infra/main.tf` stops only Terraform. The bucket policy of the first apply denies only requests without TLS. So the removal works the same after each setting that the stopped apply wrote.

S3 can refuse the name of a removed bucket for some time. AWS names no limit ([bucket naming rules](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucketnamingrules.html)). The AWS provider keeps trying the create for up to 20 minutes while S3 answers `OperationAborted`. When the create still fails, take the way back again later or take [another bucket name](#another-bucket-name).

**Rollback of a first apply that finished:** steps 1 and 2 of this list. Do this only before any data is in the bucket.

#### Another bucket name

The policies of the project user name the bucket of `.env`. The way back removes the bucket of `.env`. So finish with the old name before you change it, in this order:

1. **Finish the way back with the old name:** its steps 1 and 2. They remove the bucket that this account holds under the old name and keep the state file of the stopped apply as a record. When step 1 answered `AccessDenied` to the administrator, another account owns the name and this account holds nothing under it: do step 2 alone.
2. **Change the name:** set `S3_BUCKET` in `.env` to a name that no account holds.
3. **Apply the project user's policies again** (administrator): step 2 of the first storage. The policies of the first run name the old bucket.
4. **Start again** (project profile): step 4 of the first storage.

### Steps

1. **Detach the old logging bucket from the storage state** (project profile, once), before any storage plan of this code: `terraform -chdir=infra state rm 'aws_s3_bucket.logs[0]' 'aws_s3_bucket_ownership_controls.logs[0]' 'aws_s3_bucket_public_access_block.logs[0]' 'aws_s3_bucket_server_side_encryption_configuration.logs[0]' 'aws_s3_bucket_lifecycle_configuration.logs[0]' 'aws_s3_bucket_policy.logs[0]'`. The stack no longer declares that bucket, so a plan against a state that still holds it plans to destroy it and the next steps refuse that plan. The command changes only the state record: the bucket, its logs and the delivery into it stay as they are. Skip it when `terraform -chdir=infra state list` shows none of the six.

2. **Bring the storage stack to this code** (project profile, once). This code sets fewer tags than the applied one. The prefix sheet refuses a plan that also changes the bucket.

   1. Plan: `bash scripts/infrastructure/terraform.sh --before-data-key plan -out <absolute path of the saved plan>`. When it prints `No changes`, go to step 3. The command fits a bucket with no retention rule. When the bucket already holds one, add its option (`--mlflow-retention`, `--athena-retention` or `--prometheus-history-retention`) to this plan and to its apply ([the retention options](#data-key-cutover)).
   2. Read the plan. It must hold exactly one change: `aws_s3_bucket.data` is updated in place and only loses tags. The tags `Project` and `Environment` stay. Stop here if the plan holds anything else.
   3. Apply that plan: `bash scripts/infrastructure/terraform.sh --before-data-key apply <the saved plan>`.
   4. Run the plan of 2.1 again. It must print `No changes`. If the apply stopped, start again at 2.1.

3. Run the prefix sheet:

   ```sh
   scripts/infrastructure/owner/state_prefix_apply.sh
   ```

   The prefix sheet plans the state protection for the storage stack. The log has no color codes. The sheet reads the JSON of the saved plan and makes these checks:

   - The plan holds exactly two changes, both in place: `aws_s3_bucket_lifecycle_configuration.data` and `aws_s3_bucket_policy.tls`, each with the actions `["update"]`.
   - The plan holds no moved or imported resource and no output change.
   - Inside the two resources, only the state statements of the bucket policy and the two state rules of the lifecycle configuration differ from the state.
   - Each of the two state rules is, whole, the rule that `infra/main.tf` writes: the ID, the filter, the status and every expiration, version and transition field. A retry that holds the policy or the rules as no change gets the same comparison.

   The sheet stops on a failed check. Otherwise it prints the SHA-256 of the saved plan file.

   Type `apply`, a space and the first 12 characters of that SHA-256 when the sheet asks. The sheet applies the plan file only if the file still has the same SHA-256. Then it reads the live bucket.

4. `.venv/bin/python -m scripts.infrastructure.data_key_cutover record pre-key` (project profile, once, before the first move): it reads the storage state, refuses when the state holds a data key and writes the record of the time before the key into the bucket. Without that record `migrate` copies nothing and `backend` initializes no migrated stack. A deployment that was migrated before this record existed runs the same command.

5. Move five stacks with the move sheet, one at a time, in this order. Type `migrate` when the sheet asks:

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

   The iam stack moves last, with the same sheet, in [data key cutover](#data-key-cutover) step 2, because its render needs the key.

6. Commit the five `backend.tf` files: `infra/backend.tf` of the storage stack and `infra/<STACK>/backend.tf` of the other four stacks. Commit `infra/iam/backend.tf` after the move of the iam stack. Leave the OIDC plan role disabled.

### Order of a new account

After the first storage apply, a new account takes the steps of the owner order and of the data key cutover in another order. Only the storage stack has a state before the key exists. The IAM stack needs the key. Every other stack needs the IAM stack.

1. **Protect the state prefix** (project profile), as owner order step 3 describes it:

   ```sh
   scripts/infrastructure/owner/state_prefix_apply.sh
   ```

   Name the administrator that creates the key in step 5, because the wrapper takes the key only from the state administrator.
2. **Record the time before the key** (project profile):

   ```sh
   .venv/bin/python -m scripts.infrastructure.data_key_cutover record pre-key
   ```

3. **Move only the storage stack** (project profile):

   ```sh
   scripts/infrastructure/owner/state_migration.sh storage
   ```

   The move sheet refuses the other stacks, because they have no state yet.
4. **Plan and review the key** (administrator), as [data key cutover](#data-key-cutover) steps 1.2 and 1.3 describe them. Plan the key on its own:

   ```sh
   bash scripts/infrastructure/terraform.sh --admin-profile <admin> --data-key-cutover plan -target=aws_kms_key.data -target=aws_kms_alias.data -out <absolute path of the saved plan>
   ```

   Review that plan and read the key policy that the review prints:

   ```sh
   bash scripts/infrastructure/terraform.sh --admin-profile <admin> review-key <the saved plan>
   ```

5. **Create the key** (administrator): the `apply-key` command of step 1.3, then step 1.4. This is the first step of this order that needs real AWS. The E2E test walks steps 1 to 4 against a stand-in. It then walks steps 8 and 9 on a state with a made-up key.
6. **Prepare and apply the IAM stack, then move it:**
   1. Create the boundaries and run `manage_policies` with `--data-key-arn` (administrator, cutover step 2).
   2. Move a tracked `infra/iam/backend.tf` aside (project profile):

      ```sh
      if [ -e infra/iam/backend.tf ]; then mv infra/iam/backend.tf infra/iam/backend.tf.aside; fi
      ```

      Initialize the stack:

      ```sh
      terraform -chdir=infra/iam init
      ```

      Then plan and apply the IAM stack with the two wrapper commands of cutover step 2.
   3. Move it (project profile):

      ```sh
      DATA_KEY_ARN=<the key ARN> scripts/infrastructure/owner/state_migration.sh iam
      ```

      Cutover step 2 moves the stack before it applies it, because there the stack exists already. Here the apply comes first.
7. **Name the roles in the key policy** (project profile): cutover steps 3.1 and 3.2. KMS refuses a principal that does not exist, so create the Auto Scaling service-linked role first when the account has none.
8. **Turn on the access logs** (project profile). The guard of the access logs admits only their own changes, so this plan takes no retention option. It names the reader, because there is no record of one yet. `role/NAME` is the principal that may read the logs.
   1. Plan:

      ```sh
      bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging role/NAME plan -out <absolute path of the saved plan>
      ```

   2. Check:

      ```sh
      .venv/bin/python -m scripts.infrastructure.access_logging check-plan --access-logging role/NAME <the saved plan>
      ```

   3. Apply:

      ```sh
      bash scripts/infrastructure/terraform.sh --data-key-cutover --access-logging role/NAME apply <the saved plan>
      ```

9. **Add the retention options** (project profile), after the access logs and before step 11, whose last plan may add nothing but the write denies. Leave out an option that you do not want.
   1. Plan:

      ```sh
      bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover plan -out <absolute path of the saved plan>
      ```

   2. Apply:

      ```sh
      bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover apply <the saved plan>
      ```

10. **Apply and move the other stacks**, one at a time in this order. Each one reads what the one before it wrote:

    | Stack | Needs before its first apply |
    | --- | --- |
    | `platform` | the network and the host resources of the IAM stack |
    | `alerts` | the platform output `alerts_topic_arn` |
    | `services` | the platform outputs, the container images in the registries of the platform stack, the key, the project's secrets and the stage `parameters-named` |
    | `jobs` | the services output `host_capacity_binding`, the platform outputs `host_private_ip` and `alerts_topic_arn`, the container images, the key and the same stage |

    Before the `services` stack, create the project's secrets (project profile). The command refuses to run before step 7 is done. It creates what is missing and changes nothing that exists, so after an error run it again. Before it writes anything it shows the state of every secret, also of those that a later step makes and those that you bring. If Parameter Store holds a secret of the project that the command does not list, it names the secret and creates nothing. Delete that secret when nothing uses it. Otherwise add it to the list in `scripts/infrastructure/create_project_secrets.py`:

    ```sh
    .venv/bin/python -m scripts.infrastructure.create_project_secrets
    ```

    Run these five commands for each stack. Move a tracked `infra/<STACK>/backend.tf` aside:

    ```sh
    if [ -e infra/<STACK>/backend.tf ]; then mv infra/<STACK>/backend.tf infra/<STACK>/backend.tf.aside; fi
    ```

    Initialize the stack:

    ```sh
    terraform -chdir=infra/<STACK> init
    ```

    Plan it:

    ```sh
    bash scripts/infrastructure/terraform.sh --<STACK> plan -out <absolute path of the saved plan>
    ```

    Apply that plan:

    ```sh
    bash scripts/infrastructure/terraform.sh --<STACK> apply <the saved plan>
    ```

    Move it:

    ```sh
    DATA_KEY_ARN=<the key ARN> scripts/infrastructure/owner/state_migration.sh <STACK>
    ```

    No jobs apply takes `--before-data-key`.
11. **Finish the cutover:** cutover step 4 for the storage stack only, then steps 5 and 6. Give the plan of cutover step 6 the retention options of step 9 above. Commit the six `backend.tf` files.

**No unprotected state moves:** the first copy of the IAM stack and of each stack of step 10 in the bucket names the data key. The bucket policy protects the state prefix by then. Only the storage state moves before the key, so only its backend is initialized again in step 11. The move from the local state stays necessary, because no tool of this repository starts a stack on the S3 backend.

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
- **The prefix sheet prints `plan shape: refused (aws_s3_bucket.data: update)`:** the storage stack is not on this code yet. Nothing was applied. Do step 2 of the owner order, then run the prefix sheet again.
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

## Data key cutover

One bucket (owner decision B, Dec 15 2026). The data bucket's default encryption stays SSE-S3, because AWS delivers server access logs only to a target whose default is SSE-S3 (the logs go under `data_bucket_logs/` of this bucket). Every writer names the project's customer managed key (`infra/kms.tf`) on each write instead, with S3 Bucket Keys requested where the library allows it and the bucket policy denies a write that does not (`data_key_writes_required`, on by default). Existing object versions stay SSE-S3 and stay readable. The one exception is the delivery of the server access logs under `data_bucket_logs/`, which the bucket policy lets only the log delivery service write, with the default (SSE-S3). No other principal may write that prefix, so nobody else can write SSE-S3.

The order keeps every write working up to step 6: every writer names the key before the requirement turns on. The attended host run after step 6 is the proof of the writers. A writer that still names no key fails there with `AccessDenied` and writes nothing and one storage apply rolls the requirement back (beside step 6). Each step uses only the principals and inputs that the steps before it created, checks its inputs before it changes anything and a rerun of a step that stopped part way finishes it.

**The recorded stage:** how far the cutover got is recorded in the data bucket as `audit/terraform_state/data_key_cutover.json` (with the key and a digest of the bucket and the account) by `.venv/bin/python -m scripts.infrastructure.data_key_cutover record <stage>`. The project user may read and write that prefix already, so the record needs no grant of its own. `plans/state_migration/data_key_cutover.json` in the checkout is a cache of it: every step reads the bucket and refreshes the file. A bucket that cannot be read stops the step and so does a cached file while the bucket holds no record. A stage never goes back and a recorded key is never replaced. No plan variable, environment variable, cached backend or cached record stands in for it:

| Recorded stage | Recorded after | Backends (`state_migration backend` on a migrated stack, `migrate`) | Key apply (`terraform.sh apply-key`) | Key policy update that names the roles | Access logging migration | A storage apply that turns the write denies on |
| --- | --- | --- | --- | --- | --- | --- |
| none | | refused | refused | refused | refused | refused |
| `pre-key` | a storage state that reads back with no data key (owner order step 4) | only with `DATA_KEY_ARN` unset | allowed, with the administrator profile | refused | refused | refused |
| `key` | the administrator's key apply of step 1, from the storage output `data_key_arn`, once the project profile read the key back | only with the recorded key in `DATA_KEY_ARN` | refused | allowed through `review-key-policy` and `apply-key-policy`, when it changes only the key policy of the recorded key and adds the role, service and parameter statements for the recorded deployment | allowed | refused |
| `roles-named` | the key policy update of step 3, from the live key policy, when the live key policy and the storage state's key policy are each the key policy that this checkout renders for the stage `roles-named` and the IAM state holds the roles that it names | only with the recorded key in `DATA_KEY_ARN` | refused | allowed only to add the service and parameter statements | allowed | allowed, when the plan adds exactly the two denies of the recorded key and changes nothing else |
| `services-named` | the live policy and the storage state match the complete service policy and IAM holds each project role | only with the recorded key in `DATA_KEY_ARN` | refused | allowed only to add the parameter statements | allowed | allowed for the two denies alone |
| `parameters-named` | the live policy and the storage state match the policy with the parameter statements and IAM holds each project role. The stored secrets may move to the key ([Parameter Store](#parameter-store)) | only with the recorded key in `DATA_KEY_ARN` | refused | refused | allowed | allowed for the two denies alone |

**What a storage apply is judged by:** `bash scripts/infrastructure/terraform.sh apply <plan>` reads the saved plan itself and runs the guard of each kind of change in it, whatever options the apply is given:

- a plan that creates, replaces, moves, imports or changes `aws_kms_key.data` or `aws_kms_alias.data`, its key policy included, is refused: the key has its own entry point (step 1) and so has the key policy update that names the roles (step 3.1).
- a plan that changes the access logging (the logging setting, the three log statements of the policy and the two lifecycle rules that exist only while the logging is on or a resource of the old logging bucket) is applied only with `--access-logging role/NAME` and only when it is the reviewed logging migration.
- a plan that removes a lifecycle rule of a retention option is refused with the name of the rule and the option.
- a plan that turns the write denies on is applied only at `roles-named` or a later stage and only when its policy is known, its denies name the recorded key and the whole plan is the in-place update of the bucket policy that adds exactly the two denies of `infra/main.tf` to a policy that holds neither name. A replaced statement and any other change of a resource, an output, an attribute or a statement is refused.

**The retention options:** `--mlflow-retention`, `--athena-retention` and `--prometheus-history-retention` render the lifecycle rules for replaced MLflow versions, Athena results and Prometheus blocks. A rule exists only while its option is given, so a full storage plan without the option removes the rule. Give every full storage plan and its apply each option that the applied stack uses. The commands below show all three: give only the ones that the applied stack uses. Switch an option on with a storage plan of its own. The guards of the log target (step 3.4) and of the write denies (step 6) refuse a plan that also adds a retention rule. A plan of the key alone (`-target=aws_kms_key.data`) takes none of them. To end a retention for good, change the guard (`RETENTION_RULES` in `scripts/infrastructure/data_key_cutover.py`) in a reviewed change first.

**What an apply of the jobs or the services stack is judged by:** when the saved plan gives its tasks the data key, the wrapper applies it only at `roles-named` or a later stage and only with the recorded key. Before that the key policy names no role, so KMS would refuse every write of the tasks. The plan itself is allowed at every stage. The platform stack takes the key only for a selected service and refuses its plan and its apply before `services-named`.

**Before the cutover:** the bucket default is SSE-S3, no key exists, no role holds a key grant and no write is denied for its encryption. A migrated stack's `backend.tf` may hold `encrypt = true` or, from the earlier generator, no `encrypt`.

1. **The key** (the administrator creates the key, the project profile records it). The key comes first, before any role exists, in its own apply with the administrator profile. Only this action takes the administrator profile in the storage stack. In this order, from the repository root:
   1. **Check the detach:** `terraform -chdir=infra state list` shows none of the six resources of the old logging bucket. If it shows one, run the command of owner order step 1 first.
   2. **Plan the key on its own** (administrator): `bash scripts/infrastructure/terraform.sh --admin-profile <admin> --data-key-cutover plan -target=aws_kms_key.data -target=aws_kms_alias.data -out <absolute path of the saved plan>`. The wrapper compares the whole argument list after `plan` with this one list: the two targets in this order, then `-out` and one absolute path. It parses no argument, so any other target spelling, order, option, relative path, `-out=` form or second `-out` is refused before anything runs. The render sets `data_key_roles_named = false` and `key_admin_profile = <admin>`, so the provider signs with the administrator profile and the first key policy names only principals that exist before any role: the account root (it administers the key and uses it for nothing), the project user (by its exact ARN) and the administrator.
   3. **Review that plan, then apply it** (administrator): `bash scripts/infrastructure/terraform.sh --admin-profile <admin> review-key <the saved plan>`, read its output, then `bash scripts/infrastructure/terraform.sh --admin-profile <admin> apply-key <the saved plan>`. Give the actions the administrator profile and the saved plan and no other option. Both run the same checks themselves, so a direct call of `data_key_cutover check-key-plan --admin-profile <admin>` or `apply-key --admin-profile <admin>` skips none: the recorded stage `pre-key`, the deployment of `.env`, a verified state administrator on record and the identity of the administrator profile (it must sign in as that administrator), no Terraform argument or variable from the environment, the saved plan's variables (the write denies off, the roles left out of the key policy, the administrator profile, the approved state administrator and logging reader, every other input at the default that the saved plan declares) and the whole plan. A targeted plan is never complete, so completeness alone is not asked for. The plan must be the create of the key and the create of its alias, each field but the key policy as `infra/kms.tf` writes it, with their two outputs. Anything else is refused and so is every other resource or output. The key policy must be the one that this checkout renders for the stage `key`, whole (`scripts/infrastructure/data_key_policy.py`). The renderer reads the key policy table (`infra/kms_key_policy.json`: each statement with its Sid, the kinds of principal that it names, its kms actions, its condition and the stage from which it is in the key policy) and the project role table (`infra/kms_key_roles.json`). It takes the account, region, project, environment and project user of `.env` and the approved state administrator. It takes nothing from the plan, a state or the live key. The guard compares the planned key policy with that rendering statement by statement, in order. Any other key policy is refused with one reason, `not the key policy that this checkout renders`, which names the rendered Sids that differ or are missing and counts the added statements. The first key policy names only the account root, the project user and the administrator. The account root's actions use the key for nothing. The statement that uses the key holds the condition that the use goes only through S3 of the project account. The administrator, the project user and the project roles must be separate identities, compared by kind and name whatever the path: an approved administrator that is the project user or a project role is refused here and by the storage stack's own precondition. The project roles are those of the project role table, every delivery role included whatever its switch. The lakehouse reader and writer are project roles too, named by the same table, never by a plan input. An input of another checkout decides nothing by itself. A plan whose key policy it changes is refused like any other key policy. The comparison of the saved plan's variables does not read the committed defaults. A plan whose inputs are at other defaults that it declares passes it. Such a plan is refused only when its key policy is not the one that this checkout renders. `review-key` prints the key policy of the plan it inspected, under the line `key policy of the saved plan:`. Read it there and go on only when it is the policy you intend. A plan whose key policy cannot be read is refused. After it printed the policy, `review-key` records the SHA-256 of the file in `plans/state_migration/data_key_plan.json`. `apply-key` applies only the file with that SHA-256. No step runs `terraform apply` directly.
   4. **Record the stage** (project profile): `.venv/bin/python -m scripts.infrastructure.data_key_cutover record key`. It reads the key back with the project profile (`DescribeKey` and `GetKeyPolicy`) and records nothing when KMS refuses either: the first key policy must let the project user read the key.
   5. The project user's own `kms` policy (`infra/iam/policies/healthcare_hai_prediction_kms_policy.json`) allows `kms:ListAliases` and `kms:RetireGrant` on the project key for repository grants. It creates and tags no key: the key policy alone lets the project user read the key.

   Before the key exists, every other storage plan takes `--before-data-key`. Every full storage plan also takes the retention options. From the key apply until step 6, every storage plan takes `--data-key-cutover`. A plan without `--data-key-cutover` adds the write denies and the wrapper refuses to apply it before the stage `roles-named`. From that stage on it refuses a plan that adds the denies beside any other change.

   KMS refuses a key policy that names a principal that does not exist before it creates anything. The first key policy names none that a later step creates. A failed apply leaves no key. The apply can run again after step 1.1.
   - **A key created by a failed apply:** the provider records the key in the state as soon as KMS created it. When a later part of the create fails (for example the rotation setting), the state holds `aws_kms_key.data` as tainted and has no `data_key_arn` output. From then on `--before-data-key` refuses, because it reads the key resource from the state. A new plan would replace the tainted key. `prevent_destroy` refuses that plan. Retry in the storage stack folder: `terraform -chdir=infra untaint 'aws_kms_key.data[0]'` (it changes only the state record, with the backend settings of the last init), then plan, review and apply the key again (steps 1.2 to 1.4, with the stage still `pre-key`). The recovery has its own shape, compared field by field: the plan holds the existing key (with its ARN), changes nothing of it or only its rotation settings to those of `infra/kms.tf` and creates the alias on that key. `review-key` refuses a plan with no existing key, a plan that turns the rotation off and a plan that changes any other field, the key policy included. `prevent_destroy` stays on.
   - **State after:** the key, its alias and its first key policy exist and the stage `key` is recorded. No role exists that the key policy could name. The bucket default is SSE-S3 and no write is denied for its encryption. From now on `--before-data-key` refuses, because the storage state holds the key.
2. **The boundaries, then the roles with their key grants** (administrator): the eight permissions boundaries of `infra/iam/boundary/` exist in the account before the IAM apply, because IAM refuses a role that names a boundary that does not exist. Render every boundary that carries the key ARN and create or update them: `.venv/bin/python -m infra.iam.scripts.render_policy --boundary --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --output-directory <new folder>` renders the two delivery boundaries (`delivery`, `code_staging`) and the five family boundaries of the project roles (`role`, `host`, `launch`, `catalog`, `ingest`). The renderer evaluates a scratch copy of the stack without its backend, so it needs no initialized stack folder, no state and no credentials and works before and after the IAM state moves. The renderer refuses a key of another account or region and refuses a boundary that names the key when it is not given. Each of the seven holds the statement `UseTheDataKeyThroughS3`: `kms:Decrypt` and `kms:GenerateDataKey` on that key only, with `kms:ViaService` set to S3 in the project region. The `role`, `launch` and `catalog` boundaries also let their roles use the key through Parameter Store. The `deploy` boundary carries none. The names join the project, the environment, the family and `boundary` with underscores for `role`, `host`, `launch`, `catalog` and `ingest`. They are `<project>_<name>_boundary` for `delivery`, `deploy` and `code_staging`. Then move the IAM state: `DATA_KEY_ARN=<the key ARN> scripts/infrastructure/owner/state_migration.sh iam` (project profile). Commit `infra/iam/backend.tf`. Then plan and apply the IAM stack once through the wrapper: `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> plan -out <absolute path of the saved plan>`, then `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> apply <the saved plan>`. The committed preparation sets `data_key_enabled`, so the render reads the storage output `data_key_arn` and refuses when it is missing. The wrapper refuses `--before-data-key` for the IAM stack.
   - Every `infra.iam.scripts.manage_policies` command now needs `--data-key-arn` from the storage output `data_key_arn`, including plan, apply and export. In a new account, this run adds the `kms` policy that `--before-data-key` left out. The administrator updates the project user’s Logs and KMS policies before the key policy update. Leave the IAM input `data_key_services` empty. Check that the Auto Scaling service-linked role exists before naming it. KMS refuses a missing principal.
   - **State after:** every role that the committed preparation and defaults switch on exists with its boundary. Each role that reads or writes the bucket holds its key grant. The GitHub plan role does not exist while `github_oidc_plan_role_enabled` is off (its default). The Athena workgroup writes its results with SSE-KMS under the key. The key policy does not name the roles yet, so no role can use the key.
3. **The roles in the key policy, then the log target** (project profile). The key policy names the roles first, then one reviewed apply changes the data bucket in place, then the administrator deletes the old logging bucket ([Remove the separate logging bucket](#remove-the-separate-logging-bucket-owner-steps)):
   1. **Name the roles** (the key policy on its own, through its own entry point, so a pending log target change stays out of this plan and each guard admits only its own change): `bash scripts/infrastructure/terraform.sh --data-key-cutover plan -target=aws_kms_key.data -out <absolute path of the saved plan>`, then `bash scripts/infrastructure/terraform.sh review-key-policy <the saved plan>`, read its output, then `bash scripts/infrastructure/terraform.sh apply-key-policy <the saved plan>`. The render names the roles (`data_key_roles_named` at its default, true) and asks GitHub for that subject prefix, so `gh` must be signed in. The plan is the one in-place update of `aws_kms_key.data` that adds the parameter statements and any missing service, reader and writer statements. Give the two actions the saved plan and no other option (they refuse `--admin-profile`). Both run the same checks themselves, so a direct call of `data_key_cutover check-key-policy-plan` or `apply-key-policy` skips none: the recorded stage `key`, `roles-named` or `services-named`, the deployment of `.env`, the identity of the project profile, no Terraform argument or variable from the environment, the saved plan's variables (the write denies off, the roles named, no administrator profile, the approved state administrator and logging reader, the subject prefix that GitHub gives for the repository that `GITHUB_REPOSITORY` names, every other input at the default that the saved plan declares) and the whole plan. A targeted plan is never complete, so completeness alone is not asked for. The plan must be the in-place update of the recorded key (its ARN and key ID equal the record) that changes nothing but its key policy. Nothing else may change: another resource, an output change or a log target change is refused. The policy before the update must be the key policy that this checkout renders for the recorded stage and the planned policy the one that it renders for `parameters-named`, each compared whole as the first key policy is. The service policy adds nine statements to `roles-named` and the parameter policy adds two to that: one for the roles that read a secret of Parameter Store and one for the roles that write one. The IAM output `data_key_service_roles` must match the service and parameter lists and each listed role must exist. The rendering for `roles-named` adds the two role statements. The reader statement names the lakehouse reader and the readers of the project role table. The writer statement names the lakehouse writer, the writers of the table and each delivery role whose switches are on by their committed values (`delivery_switch` in `infra/kms_key_roles.json`). Each role is named by its ARN in the project account (no path). The IAM state only confirms the roles: its output `data_key_roles` must name the same roles with the same uses. The IAM state (`terraform -chdir=infra/iam state pull`) must hold each of them once, at that ARN. A plan or an IAM state that names other roles is refused. So is an administrator that is any role of the table. `review-key-policy` prints the key policy under the line `key policy of the saved plan:` and records the SHA-256 of the file in `plans/state_migration/data_key_policy_plan.json`. `apply-key-policy` applies only the file with that SHA-256. A plan of another file is refused, as is a plan that nobody reviewed. The ordinary storage apply refuses every plan that changes the key policy.
   2. **Record the stage:** `.venv/bin/python -m scripts.infrastructure.data_key_cutover record parameters-named`. It records only when the storage state's key policy is the live key policy and both match the policy that this checkout renders for that stage, including the verified IAM role lists. After an apply that stopped part way, run it again: it records once the live key policy holds the update.
   3. **Plan the log target:** `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover plan -out <absolute path of the saved plan>`. The option `--data-key-cutover` renders `data_key_writes_required = false`, so this apply denies no write for its encryption. The render carries the access logging reader from its record. A pending record counts too, so a plan after an apply that stopped part way keeps the logging setting. It is no approval: the apply still needs `--access-logging`. With no record yet, give the plan `--access-logging role/NAME` as well.
   4. **Check the saved plan:** `.venv/bin/python -m scripts.infrastructure.access_logging check-plan --access-logging role/NAME <the saved plan>`, with the approved reader. It passes only at `key` or a later stage, for a plan made with `data_key_writes_required` false and accepts exactly these changes in place: `aws_s3_bucket_logging.data[0]` (its target becomes the data bucket, the prefix stays `data_bucket_logs/` and every other field stays, the object key format and the grants included), `aws_s3_bucket_policy.tls` (it gains the three statements of the log prefix for the reader and every other statement stays) and `aws_s3_bucket_lifecycle_configuration.data` (it gains the two log rules and every other rule stays). A statement or a rule of the logs that the bucket already holds with other content is refused, not replaced: find out what wrote it and remove it first. It refuses any other change, a create of the key and a plan that destroys a resource of the old logging bucket with the instruction to detach it first. Where access logging was never turned on, there is nothing to detach or check here.
   5. **Apply that plan:** `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover --access-logging role/NAME apply <the saved plan>`. The wrapper finds the logging change in the plan and runs the same check (without `--access-logging` it refuses the plan), applies and marks the reader verified only after the live bucket reads back: it logs into itself under `data_bucket_logs/` and its policy holds the three statements of the log prefix for the reader. After an apply that stopped part way, plan again and repeat from the check.
   - **State after:** the key policy names every role that reads or writes the bucket or a secret and the stage `parameters-named` is recorded. The data bucket logs into itself and the old logging bucket exists outside the state and receives no new logs.
4. **The backends** (each migrated stack with its own profile). `<the key ARN>` is the recorded key.
   - `storage`, `platform`, `services`, `jobs` and `alerts` (project profile), once per stack: `DATA_KEY_ARN=<the key ARN> .venv/bin/python -m scripts.infrastructure.state_migration backend --stack <stack>`
   - `iam` (project profile, as every stack): `DATA_KEY_ARN=<the key ARN> .venv/bin/python -m scripts.infrastructure.state_migration backend --stack iam`.

   The command writes the generated `backend.tf` (with `encrypt = true`) in place of a missing file or of the file that the earlier generator wrote without it and initializes the switched backend again with `-backend-config=kms_key_id=<the key ARN>`. The key must be a key of the project account and region. The command refuses `TF_CLI_ARGS*`, `TF_DATA_DIR` and `TF_WORKSPACE` before it changes the file, because it reads Terraform's cached settings only in the stack folder's own `.terraform` and moves only the default workspace. On a migrated stack it needs the migration record of a switched backend and reports done only from the end state, which it checks on every run. From the recorded stage `key` on, every run needs the recorded key in `DATA_KEY_ARN`: a run without it or with another key, is refused before Terraform initializes anything, also where `.terraform` is gone (a fresh worktree).
   - **State after:** every state and lock write names SSE-KMS with the data key. Writes are still not denied for their encryption.
5. **The writers** (project profile, with the GitHub settings by the owner): every other writer names the key and refuses to write without it.
   - Rebuild the model API image, then render and apply the services stack (MLflow names the key through `MLFLOW_S3_UPLOAD_EXTRA_ARGS` and the Airflow containers, the catalog setup task, the model API, the PostgreSQL backup uploader and the Prometheus history shipper through `DATA_KEY_ARN`) and the jobs stack (every job task definition carries `DATA_KEY_ARN`, which also configures the Feast registry write and the training jobs' DVC remote). The renders read the storage output `data_key_arn`. The services render refuses when it cannot be read and the state does not show a storage stack without a key.
   - Render the owner's DVC remote again: `.venv/bin/python -m scripts.infrastructure.render_project_config --stack dvc`. It writes `sse` and `sse_kms_key_id` of the key into the ignored `.dvc/config.local`.
   - Set the GitHub secret `DATA_KEY_ARN` for the code staging workflow (`.github/workflows/stage_code.yml`). The owner scripts read the key from the storage output (`scripts/infrastructure/owner/code_checkout.sh`). `host_session start`, `refresh` and `session` write the code record with `DATA_KEY_ARN` when it is set, else with the key of the storage output. They refuse before any AWS call when neither gives a key. Any other command that writes through the AWS CLI adapter from the owner's machine takes `DATA_KEY_ARN` from the environment.
   - Put the data key into both Polaris catalogs. Polaris writes Iceberg table metadata (`*.metadata.json`) with its own S3 client, which takes the key only from the catalog's `table-default.s3.sse.type` and `table-default.s3.sse.key` properties. The setup creates a catalog with both and updates an existing catalog at the entity version it read, with its other properties kept. Both commands can run again.
     - AWS catalog, with the host on, this code checked out on it and the services stable: `.venv/bin/python -m scripts.infrastructure.host_session catalog-setup catalog`. The result line reports `"outcome": "updated"` or `created` or `already present`. An HTTP 409 means that the catalog changed under the update: run it again.
     - Local catalog, from the main checkout: `DATA_KEY_ARN="$(terraform -chdir=infra output -raw data_key_arn)" .venv/bin/python -m scripts.lakehouse.catalog up`. It reports `catalog hai_lakehouse updated` or `already present`. Every later `catalog up` and every `catalog job` except a throwaway-catalog check (such as `bronze_e2e`) needs `DATA_KEY_ARN` in the environment. The launcher hands it to the job container and refuses the job without it. A gold publish or a pipeline run in mode `real` through the launcher needs it too.
   - **State after:** every writer in the repository names the key. Nothing records or checks that here: the attended run after step 6 proves it.
6. **The requirement** (project profile): plan and apply the storage stack without `--data-key-cutover`, so `data_key_writes_required` is true: `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention plan -out <absolute path of the saved plan>`, then `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention apply <the saved plan>`. Read the saved plan first: it adds the two statements `DenyWritesThatNameNoAwsKmsEncryption` and `DenyWritesThatNameNoDataKey` to the bucket policy and nothing else. The wrapper applies it only at `roles-named` or a later stage, only when the plan knows the policy and its denies name the recorded key and only when the plan changes nothing else. When the bucket policy already holds a statement with one of the two names, the wrapper refuses the plan: remove that statement with the storage apply of the rollback below and plan again. When it refuses another change, apply that change first with `--data-key-cutover` and plan again.
   - **State after:** a put, the start of a multipart upload or a copy that names no key, SSE-S3 or another key is denied for every principal outside `data_bucket_logs/`.
   - **Proof of the writers:** do the attended host run next. It writes through each writer of step 5 (the captures, the code staging, the lakehouse jobs, MLflow, DVC, both Polaris catalogs, the PostgreSQL backups and the Prometheus history) while the denies are on. A write that succeeds names the key. A writer that names no key gets `AccessDenied` and writes nothing, so no object is stored wrongly. When every writer finished, the cutover is complete.
   - **Rollback:** when a writer is denied and cannot be fixed at once, make one storage apply that removes the two statements: `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover plan -out <absolute path of the saved plan>`, read it (it removes the two statements and nothing else), then `bash scripts/infrastructure/terraform.sh --mlflow-retention --athena-retention --prometheus-history-retention --data-key-cutover apply <the saved plan>`. It needs no stage and denies nothing afterwards. Every writer keeps naming the key. Fix the writer and repeat step 6.

## Service encryption

Complete the key policy upgrade before you select any service or move a secret. The deployment is at the recorded stage `key`, `roles-named` or `services-named`:

- **The IAM state has not moved:** follow [data key cutover](#data-key-cutover) step 2 whole, then steps 3.1 and 3.2.
- **The IAM state is in the bucket:** run only the steps below. Do not run `state_migration.sh iam` again. It refuses a stack whose move is finished.

Run these steps from the repository root, in this order. The administrator applies IAM first. The project profile then updates the key policy and records `parameters-named`.

1. **The boundaries** (administrator): render them with `.venv/bin/python -m infra.iam.scripts.render_policy --boundary --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --output-directory <new folder>`. Update each live boundary that differs from its rendered file and create each one that is missing. Data key cutover step 2 gives their names.
2. **The project user's policies** (administrator): plan with `.venv/bin/python -m infra.iam.scripts.manage_policies plan --admin-profile <admin> --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)"` and read the steps. Then apply that plan with `CONFIRM_IAM_POLICIES=apply-<project-name>-policies .venv/bin/python -m infra.iam.scripts.manage_policies apply --admin-profile <admin> --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --digest <digest>`, with the digest that the plan printed. This updates the Logs and KMS policies. Both commands refuse a key other than the one that the live KMS policy names.
3. **The IAM stack** (administrator): leave the IAM input `data_key_services` empty. Plan with `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> plan -out <absolute path of the saved plan>`, read the plan, then run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> apply <the saved plan>`.
4. **The key policy** (project profile): check that the Auto Scaling service-linked role exists, because KMS refuses a missing principal. Plan with `bash scripts/infrastructure/terraform.sh --data-key-cutover plan -target=aws_kms_key.data -out <absolute path of the saved plan>`. Then run `bash scripts/infrastructure/terraform.sh review-key-policy <the saved plan>`, read its output and run `bash scripts/infrastructure/terraform.sh apply-key-policy <the saved plan>`. Data key cutover step 3.1 gives the checks of these commands.
5. **The record** (project profile): `.venv/bin/python -m scripts.infrastructure.data_key_cutover record parameters-named`. Data key cutover step 3.2 gives what it checks.
6. **The platform stack on this code** (project profile, once, before the first service). This code sets fewer tags than the applied one. The sections below stop at a plan that changes anything beside their own service.
   1. Plan without a service option: `bash scripts/infrastructure/terraform.sh --platform plan -out <absolute path of the saved plan>`. When it prints `No changes`, go to the first service.
   2. Read the plan. It may hold only updates in place that take tags off and the creation of `terraform_data.scratch_key`, which exists only in the state. The tags `Project`, `Environment` and `Name` stay. Stop here if the plan replaces or destroys anything or changes anything else.
   3. Apply that plan: `bash scripts/infrastructure/terraform.sh --platform apply <the saved plan>`.
   4. Run the plan of 6.1 again. It must print `No changes`. If the apply stopped, start again at 6.1.

Each service needs its own attended apply and live check in the order below. Leave the IAM input `data_key_services` empty until the corresponding resource supports it. The IAM plan refuses a selected service while `data_bucket_kms_key_arn` is null. The platform stack has an input of the same name, which the sections below set through `--data-key-service`. This policy update alone changes no service encryption setting.

In the platform stack, `--data-key-service <name>` selects a service: `volumes`, `registry`, `logs` or `alerts`. Every later platform plan and apply keeps the services that the applied state holds on the key, with or without the option. Only `--drop-data-key-service <name>` takes one off. Each plan and apply prints the selection in one line, for example `data_key_services=logs,volumes kept_from_state=logs given=volumes dropped=none`.

### CloudWatch Logs

Every platform log group associates with the project KMS key in place without replacing any log group or changing its seven-day retention. `--data-key-service logs` is the only service option of this section: the platform stack keeps every other service that the applied state holds on the key. Run every command from the repository root with the project profile after stage `services-named` or a later one is recorded.

1. **Plan the log group key association** (project profile): run `bash scripts/infrastructure/terraform.sh --platform --data-key-service logs plan -out <absolute path of the saved plan>`. Inspect the saved plan before applying: each `aws_cloudwatch_log_group.platform` instance must update in place to set `kms_key_id` to the recorded key ARN, retention must stay 7 days and no resource may be replaced or destroyed. Stop here if any log group is replaced, any other resource changes or `kms_key_id` names another key or an alias.
2. **Apply the log group key association** (project profile): run `bash scripts/infrastructure/terraform.sh --platform --data-key-service logs apply <the saved plan>`. If the command is interrupted part way through, rerun step 1 and step 2. Already-associated log groups show no change and the remaining groups finish updating in place.
3. **Wait five minutes and verify live log writes and reads** (project profile): CloudWatch Logs can take up to five minutes for a KMS key association change to take effect across every log group. After five minutes, confirm every project log group reports the recorded key ARN with `aws logs describe-log-groups --log-group-name-prefix <project>_ --query "logGroups[].[logGroupName,kmsKeyId]" --output table --profile <project_profile> --region <region>`. The checks below need the host on and its services stable (`host_session status`). Note the UTC time with `date -u +%Y-%m-%dT%H:%M:%SZ`. It is `<after>` below. Each `log-check` reads one task's own log streams and passes only when it read at least one event that CloudWatch received at or after `<after>`. A missing stream, an empty or malformed reply or a refused read exits 1 with its reason: follow step 4, except for a service that only logged nothing yet (below). Exit 2 means that the command line or the configuration is wrong and that nothing was checked: correct it and run the command again.
   - **`task_execution`:** run `.venv/bin/python -m scripts.infrastructure.host_session catalog-setup check`. It launches the read-only `catalog_setup` task and ends 0 only after it read that task's own result from the task's own stream, so its exit status is the proof.
   - **Services:** for `serving_execution`, run `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service model_api` and `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service streamlit`. For the control-plane services, run one check for each other platform log group: `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service postgres`, `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service redis`, `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service polaris`, `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service mlflow`, `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service openmetadata` and `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --service monitoring`. Leave out a service that is switched off. Each check changes nothing and forces no deployment. A service that logged nothing since `<after>` exits 1 with `no log event`: leave it pending until your next `host_session start` or `host_session refresh`, then run its check again with the same `<after>`. If it still finds no event, follow step 4.
   - **`job_execution`:** this step launches no job. The check stays pending until the next job run that you approve for its own reasons. After that run started, run `.venv/bin/python -m scripts.infrastructure.aws_tasks log-check --after <after> --run-id <run ID> --job <job>` with the run ID that `trigger_dag` printed. For a job of a `pipeline_dag` run, use the run ID of its own stage.
   - **`airflow_launch_task` read:** no step. The launcher reads a job log only for a job that failed, timed out or was cancelled. The read stays pending until then and is not a rollback trigger: a refused read only shortens the failure diagnosis.
4. **Rollback to default CloudWatch encryption** (project profile): if a check of step 3 fails after the five-minute wait, run `bash scripts/infrastructure/terraform.sh --platform --drop-data-key-service logs plan -out <absolute path of the saved plan>`. Every other service stays on the key. Confirm every `aws_cloudwatch_log_group.platform` instance updates in place to clear `kms_key_id` with no replacement, then apply with `bash scripts/infrastructure/terraform.sh --platform --drop-data-key-service logs apply <the saved plan>`. CloudWatch Logs still needs the project KMS key to read events written while keyed after disassociation (until seven-day retention expires them), so keep the project KMS key enabled and keep the key policy unchanged during rollback. Wait up to five minutes and confirm `kmsKeyId` is absent in `aws logs describe-log-groups`. If the rollback is interrupted, run its plan command again. When it refuses with "does not hold on the data key: logs", the state records the last change: confirm that `kmsKeyId` is absent for every log group and the rollback is finished. Otherwise apply the new plan.

### Amazon SNS alerts

`aws_sns_topic.alerts` enables KMS encryption in place without changing its topic ARN, so the email subscription managed by `infra/alerts` stays untouched. `--data-key-service alerts` is the only service option of this section: the platform stack keeps every other service that the applied state holds on the key. Run every command from the repository root with the project profile after stage `services-named` or a later one is recorded and every CloudWatch Logs check passed, except those that its step 3 leaves pending.

1. **Plan the alerts topic key update** (project profile): run `bash scripts/infrastructure/terraform.sh --platform --data-key-service alerts plan -out <absolute path of the saved plan>`. Inspect the saved plan: `aws_sns_topic.alerts` must update in place to set `kms_master_key_id` to the recorded key ARN, `output.alerts_topic_arn` must stay unchanged and no resource may be replaced or destroyed. Stop here if any resource is replaced or destroyed or names another key.
2. **Apply the alerts topic key update** (project profile): run `bash scripts/infrastructure/terraform.sh --platform --data-key-service alerts apply <the saved plan>`. If the command is interrupted before finishing, check `aws sns get-topic-attributes --topic-arn "arn:aws:sns:<region>:<account>:<project>_alerts_<environment>" --query "Attributes.KmsMasterKeyId" --output text --profile <project_profile> --region <region>` and rerun step 1 and step 2. An already-updated topic shows no change.
3. **Verify live encryption, subscriptions and delivery** (project profile): confirm `KmsMasterKeyId` equals the recorded key ARN with `aws sns get-topic-attributes --topic-arn "arn:aws:sns:<region>:<account>:<project>_alerts_<environment>" --query "Attributes.KmsMasterKeyId" --output text --profile <project_profile> --region <region>`. When `ALERT_EMAIL` is set and `run_alert_email` in `infra/alerts/variables.tf` is on, confirm the `infra/alerts` email subscription remains active with `aws sns list-subscriptions-by-topic --topic-arn "arn:aws:sns:<region>:<account>:<project>_alerts_<environment>" --profile <project_profile> --region <region>`. Publish a test message with the project profile (`aws sns publish --topic-arn "arn:aws:sns:<region>:<account>:<project>_alerts_<environment>" --subject "KMS alerts delivery check" --message "Encrypted alerts topic delivery check" --profile <project_profile> --region <region>`). A printed message ID proves that the topic took the message. With a subscription, also confirm it arrives in the subscribed inbox. This check uses the project user's grant in the key policy statement `AlertPublishersUseTheKeyThroughSns`. Delivery from each publisher role (`control_plane_task`, `job_train_task` and `job_write_bronze_task`) stays pending until that role's next real alert arrives. No step forces one.
4. **Rollback to unencrypted alerts delivery** (project profile): if any publisher role fails to publish or messages do not arrive, run `bash scripts/infrastructure/terraform.sh --platform --drop-data-key-service alerts plan -out <absolute path of the saved plan>`. Every other service stays on the key. Confirm `aws_sns_topic.alerts` updates in place to clear `kms_master_key_id` with no other change, then run `bash scripts/infrastructure/terraform.sh --platform --drop-data-key-service alerts apply <the saved plan>`. Confirm `KmsMasterKeyId` is absent in `aws sns get-topic-attributes`. If the rollback is interrupted, run its plan command again. When it refuses with "does not hold on the data key: alerts", the state records the change: confirm that `KmsMasterKeyId` is absent and the rollback is finished. Otherwise apply the new plan.

### Amazon ECR

An existing ECR repository cannot change its encryption in place, so each repository is deleted and created again on the key. The images go with it. The owner script [ecr_recreate.sh](../scripts/infrastructure/owner/ecr_recreate.sh) copies every image first and proves each copy. Run it from the project folder (the repository root) when stage `services-named` or a later one is recorded: `bash scripts/infrastructure/owner/ecr_recreate.sh`. Docker must run and use the containerd image store. The script asks for a confirmation before each deletion step and for each saved plan. It has not run against AWS yet.

Every command uses the project profile. No pusher or puller needs a grant on the key. The commands for the images come from `push_images repush`, which prints one script per phase and refuses a repository that is not the one of its image in the platform inputs or in the saved plan.

| Step | What the script does |
| --- | --- |
| 0 | Reads the settings, the key, the repository URLs, the launch hold, the apply lock, the repositories and the recorded images. It changes nothing before the last read and writes no file that a later run reads. It stops when a repository URL is not the one of its image, when the project profile signs in to another account than the one of the repositories, when a services apply holds the lock, when another change holds the launches or when ECR cannot be read |
| 1 | Saves the repository URLs (the way back does this in its step 2), keeps the digests of the start for the way back and holds new launches with `services_apply hold` |
| 2 | Stops the host with `host_session stop` |
| 3 | Copies every image from ECR by its recorded digest into `plans/ecr_kms/copies`, one archive per digest. It checks every layer of each copy with `push_images copy-check`. A mirror that ECR lacks comes from its source repository by the recorded digest. A built image has no other copy, so the script stops before any deletion when one is not proven |
| 4 | Moves `postgres` alone: deletes its repository, plans and applies it with `--data-key-service registry`, pushes the copy, proves that Docker holds the image under no local name any more and pulls it back from ECR |
| 5 | Deletes the other repositories, each after a new check of its copy |
| 6 | Creates them on the key and pushes every image that ECR does not hold |
| 7 | Checks that every repository is on the key and that ECR holds every recorded digest |
| 8 | Plans the jobs and the services, because only a plan shows which digests the task definitions name. Without a change it starts the host with `host_session start`. With a change, for example a digest that you recorded on the way, it asks for each plan and runs `bash scripts/infrastructure/terraform.sh --jobs apply`, then `aws autoscaling set-desired-capacity` to `1`, then `bash scripts/infrastructure/terraform.sh --services apply` and `host_session refresh` |
| 9 | Asks what you checked and clears the hold with `services_apply resolve` |

- **When the script stops:** fix the cause and run it again. It skips a copy that is proven, a repository that is on the key and an image that ECR holds, so it deletes and pushes nothing twice.
- **When an image gets another digest:** the script stops and prints the `push_images record` command that accepts it. Run that command, then the script. The new digest gets its own copy beside the first one. The three OpenMetadata images never take another digest than their pin.
- **When an image has no repository URL:** the script stops before any change and prints the two commands that create its repository on the key. The check covers every image, also when no URL is known at all. Run the commands, then the script. The way back does the same.
- **When a services apply keeps the lock:** make the services stable first. If the host is off, set the desired capacity to `1` and run `host_session refresh`. Then run `bash scripts/infrastructure/owner/code_checkout_resolve_apply_lock.sh`, which asks for what you checked and for the token.
- **Verify:** confirm that every service pulled its image and is stable and that one bounded job task starts. Remove `plans/ecr_kms/copies` only after the live run passed.

**Rollback to AES256.** Use it when a pull or a service start fails because of the key. It also gives up a move that stopped halfway. The owner script [ecr_recreate_rollback.sh](../scripts/infrastructure/owner/ecr_recreate_rollback.sh) goes back from every point where the move can stop: `bash scripts/infrastructure/owner/ecr_recreate_rollback.sh`. It has not run against AWS yet.

- **Digests:** it returns to the digests recorded when the move began, whose copies were proven before the first deletion. When newer digests are recorded, it shows them, proves the first copies and asks for the word `restore` before it changes anything. In two cases it ends on the recorded digests instead:
  - The image list changed after the move began, so a first digest is missing or no longer fits. The script changes nothing and prints the `mv` command that puts the first record aside. Run it, then the script.
  - You accepted another digest on the way back with `push_images record`.
- **Order:** it holds the launches, stops the host, deletes only the repositories on a key after a check of each copy, creates what is missing and pushes the copies. It adds `--drop-data-key-service registry` only when the Terraform state holds a repository on the key. Then it plans the jobs and the services and applies what names another digest, with the host started before the services.
- **When it stops:** fix the cause and run it again. When ECR stores another digest on the way back, run the printed `push_images record` command first. The move refuses to run while the way back holds the launches and names the way back as the next command.
- **When a services apply keeps the lock:** the script prints both exits and deletes nothing itself. Resolve the lock when the services are stable. When they cannot pull their images and no apply runs any more, delete the lock with the printed command and run the script again.
- **Limit:** between the start of the host and the services apply, a service that names another digest fails to pull and tries again.

### Amazon EBS

An existing EBS volume cannot change its KMS key in place. `aws_ebs_volume.data` carries `prevent_destroy`, so Terraform refuses any plan that replaces it. The owner script [data_volume_swap.sh](../scripts/infrastructure/owner/data_volume_swap.sh) moves the data volume through a snapshot while the host is stopped and keeps the old volume. Run it from the project folder (the repository root) when stage `services-named` or a later one is recorded and the project user holds the right that the steps below give. Run it and its rollback from the same checkout, because that checkout holds the attempt record `plans/data_volume_swap/attempt.txt`, which is not in Git. It asks for the administrator profile and for the confirmation of the saved plan. It has not run against AWS yet.

The administrator profile runs only the snapshot commands and the change of a `Name` tag, because the project user holds neither grant. Every other command uses the project profile.

**Give the project user the right first.** Step 6 creates the data volume from the snapshot with the project profile. The EC2 policy of the project user allows that only for a snapshot in the project's region that carries the tag `Project` with the project's value. Do these steps in this order:

1. **Plan and apply the policies** (administrator): plan with `.venv/bin/python -m infra.iam.scripts.manage_policies plan --admin-profile <admin> --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)"` and read the steps. Then apply that plan with `CONFIRM_IAM_POLICIES=apply-<project-name>-policies .venv/bin/python -m infra.iam.scripts.manage_policies apply --admin-profile <admin> --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --digest <digest>`, with the digest that the plan printed. When the plan shows the EC2 policy as unchanged, the right is there already.
2. **Ask IAM** (project profile, changes nothing): `aws iam simulate-principal-policy --policy-source-arn arn:aws:iam::<account>:user/<project_profile> --action-names ec2:CreateVolume --resource-arns "arn:aws:ec2:<region>::snapshot/*" --context-entries "ContextKeyName=aws:ResourceTag/Project,ContextKeyValues=<project>,ContextKeyType=string" --query "EvaluationResults[0].EvalDecision" --output text --profile <project_profile> --region <region>`. It must print `allowed`. Without the `--context-entries` option it prints `explicitDeny`, because the question then names no tag.
3. **Try the request** (project profile, creates nothing): take the ID of a daily snapshot, because each one carries the tag. Then run `aws ec2 create-volume --dry-run --snapshot-id <snapshot> --availability-zone <zone> --volume-type gp3 --tag-specifications "ResourceType=volume,Tags=[{Key=Project,Value=<project>}]" --profile <project_profile> --region <region>`. `DryRunOperation` means that the request is allowed. `UnauthorizedOperation` means that the request is denied: read the plan of step 1 again. When it shows the EC2 policy as unchanged, look for another denial (see "When step 0 says" below). This does not test the rights on the key.
4. **Run the move:** `bash scripts/infrastructure/owner/data_volume_swap.sh`. Its step 0 asks the question of step 2 again and stops before any change when the answer is not `allowed`.

**A restore from a daily snapshot uses the same right.** The snapshot schedule adds the tag `Project` to each daily snapshot. When the data volume is lost and the Terraform state does not hold it, the project profile creates it again: plan with `bash scripts/infrastructure/terraform.sh --platform --data-key-service volumes --data-volume-snapshot-id <snapshot> plan -out <absolute path of the saved plan>`, read the plan, then run the same command with `apply <the saved plan>` in place of `plan -out` and its path. The administrator profile is not needed.

| Step | What the script does | Profile |
| --- | --- | --- |
| 0 | Reads the settings, the key, the attempt record, the volume IDs in the Terraform state and each volume and the snapshot by its ID. From these facts it picks one phase: start, start again, resume or only check. When they fit no phase, it changes nothing and names the rollback. When a read fails, it changes nothing and asks for a new run. While the new data volume is still to be created, it asks IAM whether the project profile may create a volume from a snapshot with the project tag and stops when the answer is not `allowed` | project |
| 1 | Writes the attempt record with a new 8-character attempt ID and the ID of the old volume, stops the host with `host_session stop` and waits until the volumes are detached | project |
| 2 | Renames the old volume to `<project>_host_data_pre_kms_<attempt>_<environment>`, so that boot cannot find it and its content stays as it is | administrator |
| 3 | Takes `aws_ebs_volume.data` out of the Terraform state. The volume stays in AWS | project |
| 4 | Makes one snapshot of the old volume with the same name, writes its ID into the attempt record and waits until it is completed, for at most one hour. A line every 10 minutes says that it still waits | administrator |
| 5 | Plans both volumes on the key and asks for the confirmation. On a first run the plan must create `aws_ebs_volume.data`, replace `aws_ebs_volume.scratch` and destroy nothing else. On a run that resumes after a stopped apply, the plan holds only what is left: a volume that is already on the key is not in it, except a tainted `aws_ebs_volume.scratch`, which the plan replaces. `aws_ebs_volume.scratch` is created when the old one is already deleted | project |
| 6 | Applies exactly that plan | project |
| 7 | Starts the host with `host_session start` | project |
| 8 | Checks that both volumes are in use, encrypted and on the key and prints the two commands that delete the old volume and its snapshot | project |

- **When the script stops:** fix the cause and run it again. The attempt record names the old volume and the snapshot. The state names the volumes that Terraform holds. A run with a recorded snapshot resumes the attempt and uses only that snapshot. A run without one starts a new attempt. It prints the name of a snapshot that the earlier attempt may have left. Between steps 3 and 6 the state holds no data volume, so the wrapper refuses every platform plan or apply that names no snapshot. Without that refusal the plan would create an empty data volume.
- **When step 0 names the rollback:** the facts fit no phase. The script prints them. Examples are a volume that an apply made and did not record, a new data volume that the state marks as tainted, a snapshot that is gone too early and a rollback that did not finish. Nothing was changed. Run the rollback below and then the script again. If you started the host by hand after a stopped apply, its newer data is on a volume that the rollback keeps under a failed name.
- **When step 0 says that the project profile may not create a volume from a snapshot:** nothing was changed. Do not add the right by hand. Plan the policies first (step 1 above). When the plan changes the EC2 policy, apply it. When it shows the EC2 policy as unchanged, something else denies the request: look for an explicit deny in the user's other policies. Check that the permissions boundary and the policies of the organization allow the request. Then run the script again. With an open attempt the host may be off: the script also names the rollback, which brings the old volume back. When step 0 says that IAM did not answer, fix the cause that the AWS CLI printed and run the script again.
- **When the attempt record is lost or damaged:** without its record, the move goes on in two cases. In both, no volume outside the state may have the boot name or the scratch name. In the first, the Terraform state holds the old volume off the key: the move starts a new attempt as a first run does. In the second, the state holds both volumes on the key, neither is marked as tainted and the data volume does not have the failed name of a rollback: the move only starts the host and checks. In every other case, for example after a rollback that stopped, it changes nothing and names the rollback. With a damaged record, both scripts name the file: correct its line or move the file away. The rollback without a record uses the data volume of the state when it is off the key. Otherwise it lists the volumes that carry a boot name or a `pre_kms` name as a hint and asks for the ID of the old data volume. It accepts only a volume that AWS holds off the key, that has the boot name or the `pre_kms` name of an attempt and that neither the state nor a snapshot speaks against.
- **When a script refuses the name of the old volume:** both scripts check the `Name` tag of the old volume by its ID, also when the attempt record or the state names it. Nothing was changed. Correct the ID in the record or the ID that you typed. When the ID is right, correct the `Name` tag. Then run the script again.
- **When a script does not accept the old volume:** a name does not prove the old volume. Both scripts hear the Terraform state and each snapshot that they know by ID: the recorded one and, in the rollback, the one that the data volume of the state came from while that volume is on the key. Each speaks for the volume, against it or not at all. No snapshot, one that is gone and one of this volume that ended in an error say nothing. One voice against refuses. The state speaks against it when it holds another data volume off the key, also one that AWS is deleting. A snapshot does when it is of another volume. Otherwise one voice for the volume accepts it. When no ID speaks, the scripts refuse while another volume off the key has the boot name or a `pre_kms` name. Each script prints its verdict before any change. The refusal names what speaks against the volume and the hand step for each: a new name for a volume, `-` for the snapshot in the attempt record, `terraform state rm` for the data volume of the state. When the snapshot of the new data volume names a volume that AWS does not hold, the old volume is deleted and there is nothing to go back to.
- **Verify:** confirm that the services read their existing state under `/data` and that the next daily snapshot of the new volume succeeds. Run the two printed deletion commands only after both. The move prints the deletion of the old volume only while it is not attached.
- **Rollback:** when the boot, the mounts or the live check fails, run `bash scripts/infrastructure/owner/data_volume_swap_rollback.sh` ([data_volume_swap_rollback.sh](../scripts/infrastructure/owner/data_volume_swap_rollback.sh)). It stops the host, gives the old volume its boot name again, imports it into the Terraform state, takes the volumes off the key with `--drop-data-key-service volumes` and starts the host. What the host wrote after the swap stays only on the new volume, which is kept as `<project>_host_data_failed_kms_<environment>`. A scratch volume that the state does not hold is kept as `<project>_host_scratch_failed_kms_<environment>`. At its end the script prints one deletion command for each volume with one of these two names, also for those of earlier attempts. It writes the ID of each volume into `plans/data_volume_swap/failed_volumes.txt` before it renames it, so that a later run knows the volume without a search. An ID gets its command while AWS holds the volume, it is not attached and its `Name` tag is still a failed name. An attached volume gets a line and no command. A second run of the rollback before the next swap prints the list again. When this list or the search for these volumes cannot be read, the script says that the rollback is finished and asks for that second run. It does not wait for a volume that AWS deletes. The snapshot keeps the name of its attempt. No later attempt uses it and no script prints its deletion. The script also finishes a rollback that stopped and undoes a swap that stopped halfway. At its end it moves the attempt record to `attempt_<attempt>_back.txt`.

### Host root volume

Enable the launch template root volume on the recorded key only after `services-named` or a later stage is recorded and the EBS data and scratch volumes pass verification.

1. **Select `host_root` in IAM preparation** (administrator): add `"host_root"` to `data_key_services` in `config/aws/iam_preparation.json` and to the same list of the profile `reviewed_preparation` in `config/iam/activation_cases.json`, then run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> plan -out <absolute path of the saved plan>`. Confirm the plan updates `aws_launch_template.host` to set `kms_key_id` on `/dev/xvda` to the recorded key ARN and updates `aws_autoscaling_group.host` to the new template version. Stop here if any other resource is replaced or destroyed.
2. **Apply IAM and replace the host instance** (administrator): run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> apply <the saved plan>`. If the host is running, trigger an instance refresh (or stop and start the host from desired capacity `0` to `1`) so Auto Scaling launches an instance from the new launch template version.
3. **Verify the root volume key** (project profile): read the running instance's root volume ID and check `aws ec2 describe-volumes --volume-ids <root-volume-id> --query "Volumes[].[VolumeId,State,Encrypted,KmsKeyId]" --profile <project_profile> --region <region>`. Confirm `Encrypted` is `true` and `KmsKeyId` equals the recorded key ARN. Then confirm the host joins the ECS cluster cleanly.
4. **Rollback:** remove `"host_root"` from `data_key_services` in `config/aws/iam_preparation.json` and from the same list of the profile `reviewed_preparation` in `config/iam/activation_cases.json`, plan and apply `infra/iam` with `--admin-profile <admin>`, then replace the host instance so Auto Scaling launches a root volume without the customer-managed key.

### Parameter Store

Each secret of the project is a `SecureString` parameter under `/<project>/`. The stack `infra/secrets` moves all of them to the key: its apply writes each secret back once with its own value and the key. A value stays in memory and reaches no plan, state file or log.

- **What stays without the key:** the host launch hold, the services apply lock and the record of the current code run are of type `String`, which has no key. Every pseudonym key version that exists stays on the AWS managed key, because a version is written once and never again. A new version is created on the key.
- **Writers:** Parameter Store puts a secret that is written without a key on the AWS managed key, even one that was on the project key. So every writer takes the key from `DATA_KEY_ARN` and refuses to write without it. In the shell of an owner command that creates or changes a secret, first run `export DATA_KEY_ARN="$(terraform -chdir=infra output -raw data_key_arn)"`. The administrator profile cannot use the key, so run these commands with the project profile. While the secrets are on the AWS managed key, before `parameters-named` or after the rollback, run `export DATA_KEY_ARN=alias/aws/ssm` instead.

Run every command from the repository root.

1. **Let the roles use the key** (administrator, then project profile): run steps 1 to 5 of [Service encryption](#service-encryption) with this code, also when `services-named` is recorded already. In step 3 keep every entry that `data_key_services` already has: an empty list takes the key off the host disk and the budget topic. Stop there if the IAM plan changes the encryption of anything. They add Parameter Store to three boundaries and two statements to the key policy and record `parameters-named`. Before that stage, the commands below leave every secret on the AWS managed key.
2. **Give the writers the key** (project profile): plan with `bash scripts/infrastructure/terraform.sh --services plan -out <absolute path of the saved plan>` and read the plan. The task definition `openmetadata_bootstrap` gains `DATA_KEY_ARN`. Then run `bash scripts/infrastructure/terraform.sh --services apply <the saved plan>`.
3. **Stop the host** (project profile): `.venv/bin/python -m scripts.infrastructure.host_session stop`. The apply refuses while the host or a task runs.
4. **Plan the move** (project profile): run `.venv/bin/python -m scripts.infrastructure.secret_metadata_apply init`, then `.venv/bin/python -m scripts.infrastructure.secret_metadata_apply plan`. The last lines must say `This plan puts every secret on the data key.` Read the plan: each secret is imported or updated in place, `key_id` becomes the recorded key ARN and nothing is created, replaced or destroyed. One exception: the last lines can name secrets that need a second run, because they are on the key already and the state does not hold them yet. For exactly these names `key_id` is `alias/aws/ssm` in this plan and the recorded key ARN in the plan of the second run. Stop here if the plan holds anything else.
5. **Apply the move** (project profile): `CONFIRM_SECRET_METADATA=apply-<project-name>-secret-metadata .venv/bin/python -m scripts.infrastructure.secret_metadata_apply apply --digest <digest>`, with the digest that the plan printed. When the plan or the apply names secrets that need a second run, do steps 4 and 5 once more before you start the host. When the apply stops part way, first do what its report says about each named secret. Then do steps 4 and 5 again: they write only the secrets that are not on the key yet.
6. **Verify the secrets** (project profile): `.venv/bin/python -m scripts.infrastructure.secret_metadata_apply verify`. It reads the key of every secret under `/<project>/` and never a value. It exits 0 only when each one is on the key and lists the pseudonym key versions that stay. It exits 1 and names each other secret that is off the key. Run it again after any later command that creates or changes a secret.
7. **Start the host and prove the readers** (project profile): `.venv/bin/python -m scripts.infrastructure.host_session start --code-run <run ID> --code-sha256 <SHA-256>`, with the staged archive of this code. Each service must become stable, because ECS then read its secrets through the key. Then run `.venv/bin/python -m scripts.infrastructure.host_session catalog-setup check`. The proof for the job roles stays pending until the next job run that you approve for its own reasons.
8. **Rollback to the AWS managed key** (project profile): if a service or a job cannot read its secret, stop the host as in step 3. Then run `.venv/bin/python -m scripts.infrastructure.secret_metadata_apply plan --aws-managed-key`. The last lines must say `This plan puts every secret on the AWS managed key.` Apply it with `CONFIRM_SECRET_METADATA=apply-<project-name>-secret-metadata .venv/bin/python -m scripts.infrastructure.secret_metadata_apply apply --aws-managed-key --digest <digest>` and check it with `.venv/bin/python -m scripts.infrastructure.secret_metadata_apply verify --aws-managed-key`. Each secret is written back once with its own value. An interrupted rollback is run again the same way.
   - Keep the project key enabled and its key policy unchanged. A secret that is still on the key and a pseudonym key version that was created on it can be read only with the key.
   - The recorded stage does not go back. Give every later `plan`, `apply` and `verify` the option `--aws-managed-key` until you want to move the secrets again. Run `export DATA_KEY_ARN=alias/aws/ssm` in your shell before you change a secret by hand. The tasks on the host keep writing with the key, so `verify --aws-managed-key` can name a secret that one of them wrote later.

### Budget alerts

Enable `budget_alerts` last, after `services-named` or a later stage is recorded and the platform services and `host_root` pass live verification. `aws_sns_topic.budget_alerts` updates in place without changing its topic ARN, so its topic policy, cost budget notifications and `infra/alerts` email subscription stay untouched. Keep any already-enabled IAM service entries (such as `"host_root"`) in `data_key_services` inside `config/aws/iam_preparation.json` on every IAM plan and apply. Run every command from the repository root.

1. **Select `budget_alerts` and plan the IAM stack** (administrator): add `"budget_alerts"` to `data_key_services` in `config/aws/iam_preparation.json` and to the same list of the profile `reviewed_preparation` in `config/iam/activation_cases.json` (keeping `"host_root"` if enabled), then run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> plan -out <absolute path of the saved plan>`. Inspect the saved plan: `aws_sns_topic.budget_alerts` must update in place to set `kms_master_key_id` to the recorded key ARN, `aws_sns_topic_policy.budget_alerts` and `aws_budgets_budget.platform` must show no change and nothing may be replaced or destroyed. Stop here if any resource is replaced or destroyed or names another key.
2. **Apply the budget topic key update** (administrator): run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> apply <the saved plan>`. Confirm `aws sns get-topic-attributes --topic-arn "arn:aws:sns:<region>:<account>:<project>_budget_alerts_<environment>" --query "Attributes.KmsMasterKeyId" --output text --profile <project_profile> --region <region>` prints the recorded key ARN and `aws sns list-subscriptions-by-topic --topic-arn "arn:aws:sns:<region>:<account>:<project>_budget_alerts_<environment>" --profile <project_profile> --region <region>` shows the email subscription unchanged. If the apply is interrupted before completion, check `KmsMasterKeyId` and rerun step 1 and step 2. An already-updated topic shows no change.
3. **Prove AWS Budgets delivery live:** AWS Budgets fails silently if it cannot use a topic's KMS key, so confirming `KmsMasterKeyId` alone does not prove delivery. Keep the existing actual-spend notification on `aws_budgets_budget.platform` as the pending live proof and leave `budget_alerts` marked pending until that real AWS Budgets email arrives in the subscribed inbox.
4. **Rollback to unencrypted budget alerts** (administrator): if the AWS Budgets alert does not arrive, remove `"budget_alerts"` from `data_key_services` in `config/aws/iam_preparation.json` and from the same list of the profile `reviewed_preparation` in `config/iam/activation_cases.json` (keeping `"host_root"` if enabled), run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> plan -out <absolute path of the saved plan>`, confirm `aws_sns_topic.budget_alerts` updates in place to clear `kms_master_key_id` with no other change, then run `bash scripts/infrastructure/terraform.sh --iam --admin-profile <admin> apply <the saved plan>`. Confirm `KmsMasterKeyId` is empty in `aws sns get-topic-attributes`. If rollback is interrupted, rerun the rollback plan and apply until `KmsMasterKeyId` is cleared.

## Remove the separate logging bucket (owner steps)

The logging bucket that exists today (`<data bucket name>-logs`, created Dec 11 2026) is not in the code any more. Owner order step 1 takes it out of the storage state and step 3 of the data key cutover moves the delivery to the data bucket. No Terraform plan deletes it and the project profile may not delete a bucket (the `ManageLogBucketSecurity` statement holds no `s3:DeleteBucket`), so the deletion is the administrator's. Start only after the apply of step 3.5 read back, in this order:

1. **Decide about the old logs.** They are not copied: the data bucket policy lets only the log delivery service write the prefix. Keep them by exporting them to a local folder with the administrator path (`aws s3 sync s3://<logging bucket>/data_bucket_logs/ <folder> --profile <admin>`) or discard them (they are at most 30 days old).
2. **Check protections on the old bucket before deleting it.** `aws s3api get-bucket-policy`, `get-object-lock-configuration` and `get-bucket-versioning` with the administrator path. The bucket is not versioned and has no object lock by design. If it has an object lock, a policy that denies `s3:DeleteBucket` or versioning on, stop and ask: those are protections this change did not put there and the removal below does not weaken any of them.
3. **Delete the old bucket** (administrator): `aws s3 rm s3://<logging bucket> --recursive --profile <admin>`, then `aws s3api delete-bucket --bucket <logging bucket> --profile <admin>`. This deletes the old logs and the bucket and nothing else.
4. **Check the new delivery:** after the first delivery (it takes up to a few hours), list `data_bucket_logs/` with the administrator path. The project profile and every role can list but cannot read it.

**Turning the plan role on later:** set the default of `github_oidc_plan_role_enabled` to true in `infra/iam/github_oidc_variables.tf` and its committed value to true in `delivery_switch` of `infra/kms_key_roles.json`, then write the golden files again (`.venv/bin/python -m scripts.infrastructure.data_key_policy golden --write`). The IAM test refuses an IAM default that differs from the table, because the role map of the IAM stack then differs from the golden map. Apply the IAM stack first: it creates the role and its key grant. Then the key policy must name the role. The wrapper admits only the one key policy update of data key cutover step 3 (the two role statements and the service statements added to the first key policy), so a later change of the role statements is refused and needs its own reviewed step, which this guide does not have yet. Turning a switch off goes in the opposite order: the storage stack first, then the IAM stack.

## Rollback

Run every command below from the stack folder (`infra` or `infra/<STACK>`) and write the record paths as absolute paths. First set `RECORD=` to the absolute path of the `plans/state_migration` folder of the repository root, because a relative `plans/...` path resolves inside the stack folder.

- **Stopped before `backend: switched`:** you have nothing to undo. The local state and the stack folder are as they were. A copy that was written stays in the bucket and the next run adopts it. If the copy holds other bytes, an administrator deletes `terraform_state/<STACK>/terraform.tfstate` and the next run copies again.
- **A failed switch:** the migration script removes `backend.tf`, writes the original bytes back to the local file, puts back the backend settings that Terraform cached and checks that a local `terraform state pull` reads the original state. Then it puts `backend.tf` back as it found it (absent or the earlier file byte for byte). It prints `backend: restored` only after both. Any other line starting `backend: restore failed` means that the stack is not recovered. Then copy `$RECORD/<STACK>.local_state.json` to `terraform.tfstate`, remove `.terraform/terraform.tfstate` and `backend.tf` and run `terraform init -reconfigure -input=false -lockfile=readonly`.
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

- A hand-swapped pulled state, which is a state source replaced by hand between the steps. The fingerprint (serial, lineage and counts) and the digest in the record catch a change by accident. They do not catch a change made on purpose by someone who also edits the record.

A wildcard role or an extra principal in the deny exception list of the bucket policy is not an accepted risk. The policy check (`check_policy` in `scripts/infrastructure/state_protection.py`) compares each statement whole with the statement that `infra/main.tf` writes, its principals and conditions included. It refuses any difference.
