# The customer managed key of the data bucket (owner decision, Dec 9 2026; one bucket, owner decision B, Dec 15 2026). Every write to the bucket names it
# (SSE-KMS with this key, S3 Bucket Keys requested), and the bucket policy of main.tf denies a write that does not; the bucket default stays SSE-S3, because
# server access logs are delivered only to a bucket with that default. Object versions that already exist stay SSE-S3 and stay readable (they are not copied, so no
# version ID changes). The key policy names only the project roles, each by its exact ARN, which the IAM stack finds from the S3 statements of every role policy
# (infra/iam/data_key.tf), and gives each role the least it needs. A role's permissions boundary still limits what this policy allows it. The account root is named
# only to administer the key (owner decision C), never to use it, so an IAM policy alone cannot use the key. The project user (state and saved plans) and the
# administrator (the IAM state) are named, because they read and write objects of the bucket too.
# Key-first bootstrap (design 3, owner, Dec 17 2026): the administrator creates the key and its alias before any project role exists, with
# data_key_roles_named off, so the first key policy names only the account root, the project user and the administrator. Once the IAM stack created the
# roles, one in-place update of the key policy by the project profile adds the reader and writer statements.
# Design 4 (owner, Dec 19 2026): the key policy table (infra/kms_key_policy.json) holds the statements of the key policy, in this order: each Sid with the
# kinds of principal that it names (the account root, the administrator, the project user, a reader role and a writer role), its kms actions, its condition
# by name and the stage from which it is in the key policy. This file renders them with one loop and holds no Sid, action or condition of its own. The
# cutover guard (scripts/infrastructure/data_key_cutover.py) renders the same key policy from the same tables (scripts/infrastructure/data_key_policy.py)
# and admits a key policy only when it equals that rendering whole. infra/tests/storage.tftest.hcl compares the key policy of this file with the golden
# files that the renderer writes: after a table edit, run .venv/bin/python -m scripts.infrastructure.data_key_policy golden --write.

locals {
  data_key_arn   = one(aws_kms_key.data[*].arn)
  data_key_alias = "alias/${var.project_name}_data_${var.environment}"
  data_key_role  = "arn:aws:iam::${var.expected_account_id}:role/${var.project_name}_%s_${var.environment}"

  # The roles that read the bucket and the roles that write it, as the IAM stack derives them under its committed inputs (output data_key_roles of infra/iam,
  # which infra/iam/tests/data_key.tftest.hcl compares with the golden role map). Each is a principal by its exact ARN, so KMS refuses the key policy while a
  # named role does not exist: the first key policy leaves them out (data_key_roles_named false, the stage key), and the key policy update names them after
  # the IAM apply (the stage roles-named, docs/terraform_state_migration.md, data key cutover step 3.1). The project role table (infra/kms_key_roles.json) is
  # the one list of their name suffixes, of the names of the lakehouse reader and writer and of the committed values of the IAM switches that create the
  # delivery roles (delivery_switch, the IAM stack's defaults). No input renames or switches a role of the key policy.
  data_key_roles           = jsondecode(file("${path.module}/kms_key_roles.json"))
  data_key_lakehouse       = local.data_key_roles.lakehouse_role
  data_key_reader_suffixes = local.data_key_roles.reader_role
  data_key_writer_suffixes = local.data_key_roles.writer_role
  # The delivery roles that write the bucket, each created while every IAM switch that the table gives it is on (infra/iam/github_oidc.tf, github_active_roles).
  data_key_delivery_writers = {
    for suffix, switches in local.data_key_roles.delivery_writer_role : suffix => alltrue([for name in switches : local.data_key_roles.delivery_switch[name]])
  }
  data_key_reader_arns = concat(
    ["arn:aws:iam::${var.expected_account_id}:role/${local.data_key_lakehouse.reader_role}"],
    [for suffix in local.data_key_reader_suffixes : format(local.data_key_role, suffix)]
  )
  data_key_writer_arns = concat(
    ["arn:aws:iam::${var.expected_account_id}:role/${local.data_key_lakehouse.writer_role}"],
    [for suffix in local.data_key_writer_suffixes : format(local.data_key_role, suffix)],
    [for suffix, created in local.data_key_delivery_writers : format(local.data_key_role, suffix) if created]
  )

  # The principals of each kind of the key policy table, by exact ARN: the project user and the named administrators run Terraform for the state and the
  # saved plans, which sit in the bucket.
  data_key_principals = {
    account_root  = ["arn:aws:iam::${var.expected_account_id}:root"]
    administrator = local.state_admin_arns
    project_user  = [local.state_project_user]
    reader_role   = local.data_key_reader_arns
    writer_role   = local.data_key_writer_arns
  }
  # The conditions of the key policy table by name: the use of the key only through S3 of the project region, by the project account too.
  data_key_via_s3 = { "kms:ViaService" = "s3.${var.aws_region}.amazonaws.com" }
  data_key_conditions = {
    through_s3                = { StringEquals = local.data_key_via_s3 }
    through_s3_in_the_account = { StringEquals = merge(local.data_key_via_s3, { "kms:CallerAccount" = var.expected_account_id }) }
  }
  # The statements of the stage: each statement of the table from its stage on, an Allow of its actions on the key to the principals of its kinds, with its
  # condition. A statement that names no principal (the lifecycle statement while no administrator is approved) is left out.
  data_key_stages    = ["key", "roles-named"]
  data_key_stage     = var.data_key_roles_named ? "roles-named" : "key"
  data_key_statement = jsondecode(file("${path.module}/kms_key_policy.json"))
  data_key_policy_statements = [
    for statement in local.data_key_statement : merge(
      {
        Sid       = statement.sid
        Effect    = "Allow"
        Principal = { AWS = flatten([for kind in statement.principal : local.data_key_principals[kind]]) }
        Action    = statement.action
        Resource  = "*"
      },
      statement.condition == "none" ? {} : { Condition = local.data_key_conditions[statement.condition] }
    )
    if index(local.data_key_stages, statement.from_stage) <= index(local.data_key_stages, local.data_key_stage)
    && length(flatten([for kind in statement.principal : local.data_key_principals[kind]])) > 0
  ]

  # Separate identities: each administrator, the project user, each reader role and each writer role (every delivery role, whatever its switch) as kind/name.
  # IAM names are unique in their kind whatever the path, so an administrator under a path is the identity of that name. No identity may be named twice, so
  # no input gives the project user or a project role the actions of the administrator, or a reader the actions of a writer (infra/kms_key_policy.json).
  data_key_identities = concat(
    [for name in var.terraform_state_admin_principals : "${split("/", name)[0]}/${reverse(split("/", name))[0]}"],
    ["user/${var.aws_profile}"],
    [for name in concat([local.data_key_lakehouse.reader_role], [for suffix in local.data_key_reader_suffixes : "${var.project_name}_${suffix}_${var.environment}"]) : "role/${name}"],
    [
      for name in concat(
        [local.data_key_lakehouse.writer_role],
        [for suffix in concat(local.data_key_writer_suffixes, keys(local.data_key_delivery_writers)) : "${var.project_name}_${suffix}_${var.environment}"]
      ) : "role/${name}"
    ]
  )
  data_key_identities_separate = length(local.data_key_identities) == length(distinct(local.data_key_identities))
  data_key_identities_refusal  = "The administrator principals (terraform_state_admin_principals), the project user (aws_profile) and the project roles are separate IAM identities: name each once, and name no administrator that is the project user or a project role (compared by kind and name, whatever the path)."
}

resource "aws_kms_key" "data" {
  count = var.data_key_enabled ? 1 : 0

  description              = "Encryption of every write to the ${var.data_bucket_name} data bucket (${var.project_name}, ${var.environment}). Existing versions stay SSE-S3."
  key_usage                = "ENCRYPT_DECRYPT"
  customer_master_key_spec = "SYMMETRIC_DEFAULT"
  enable_key_rotation      = true
  rotation_period_in_days  = 365
  deletion_window_in_days  = 30
  multi_region             = false

  policy = jsonencode({ Version = "2012-10-17", Statement = local.data_key_policy_statements })

  # Losing the key makes every object written with it unreadable.
  lifecycle {
    prevent_destroy = true

    precondition {
      condition     = local.data_key_identities_separate
      error_message = local.data_key_identities_refusal
    }
  }
}

resource "aws_kms_alias" "data" {
  count = var.data_key_enabled ? 1 : 0

  name          = local.data_key_alias
  target_key_id = aws_kms_key.data[0].key_id
}
