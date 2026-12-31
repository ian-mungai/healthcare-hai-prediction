# The customer managed key of the data bucket (owner decision, Dec 9 2026; one bucket). Every write to the bucket names it
# (SSE-KMS with this key, S3 Bucket Keys requested), and the bucket policy of main.tf denies a write that does not; the bucket default stays SSE-S3, because
# server access logs are delivered only to a bucket with that default. Object versions that already exist stay SSE-S3 and stay readable (they are not copied, so no
# version ID changes). The key policy names services and the exact ARNs of the roles that the IAM stack finds from the statements of each role policy
# (infra/iam/data_key.tf), and gives each role the least it needs. A role's permissions boundary still limits what this policy allows it. The account root is named
# only to administer the key, never to use it, so an IAM policy alone cannot use the key. The project user (state and saved plans) and the
# administrator (the IAM state) are named, because they read and write objects of the bucket too.
# Key-first bootstrap (design 3, owner, Dec 17 2026): the administrator creates the key and its alias before any project role exists, with
# data_key_roles_named off, so the first key policy names only the account root, the project user and the administrator. Once the IAM stack created the
# roles, one in-place update of the key policy by the project profile adds the bucket and service statements.
# Design 4 (owner, Dec 19 2026): the key policy table (infra/kms_key_policy.json) holds the statements of the key policy, in this order: each Sid with the
# kinds of principal that it names (the account root, the administrator, the project user, bucket roles and services), its kms actions, its condition
# by name and the stage from which it is in the key policy. This file renders them with one loop and uses the Sids, actions and condition names from the table. The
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
  # the IAM apply (the stage parameters-named, docs/terraform_state_migration.md, data key cutover step 3.1). The project role table (infra/kms_key_roles.json) is
  # the one list of their name suffixes, of the suffixes of the lakehouse reader and writer, which take no environment, and of the committed values of the IAM
  # switches that create the delivery roles (delivery_switch, the IAM stack's defaults). No input renames or switches a role of the key policy.
  data_key_roles           = jsondecode(file("${path.module}/kms_key_roles.json"))
  data_key_lakehouse       = local.data_key_roles.lakehouse_role
  data_key_reader_suffixes = local.data_key_roles.reader_role
  data_key_writer_suffixes = local.data_key_roles.writer_role
  # The delivery roles that write the bucket, each created while every IAM switch that the table gives it is on (infra/iam/github_oidc.tf, github_active_roles).
  data_key_delivery_writers = {
    for suffix, switches in local.data_key_roles.delivery_writer_role : suffix => alltrue([for name in switches : local.data_key_roles.delivery_switch[name]])
  }
  data_key_reader_arns = concat(
    ["arn:aws:iam::${var.expected_account_id}:role/${var.project_name}_${local.data_key_lakehouse.reader_role}"],
    [for suffix in local.data_key_reader_suffixes : format(local.data_key_role, suffix)]
  )
  data_key_writer_arns = concat(
    ["arn:aws:iam::${var.expected_account_id}:role/${var.project_name}_${local.data_key_lakehouse.writer_role}"],
    [for suffix in local.data_key_writer_suffixes : format(local.data_key_role, suffix)],
    [for suffix, created in local.data_key_delivery_writers : format(local.data_key_role, suffix) if created]
  )

  # The principals of each kind of the key policy table, by exact ARN: the project user and the named administrators run Terraform for the state and the
  # saved plans, which sit in the bucket.
  data_key_service_suffixes = {
    for kind in ["volume_role", "log_role", "alert_publisher_role", "parameter_reader_role", "parameter_writer_role"] : kind => local.data_key_roles[kind]
  }
  data_key_principals = merge({
    account_root             = { AWS = ["arn:aws:iam::${var.expected_account_id}:root"], Service = [] }
    administrator            = { AWS = local.state_admin_arns, Service = [] }
    project_user             = { AWS = [local.state_project_user], Service = [] }
    reader_role              = { AWS = local.data_key_reader_arns, Service = [] }
    writer_role              = { AWS = local.data_key_writer_arns, Service = [] }
    autoscaling_service_role = { AWS = ["arn:aws:iam::${var.expected_account_id}:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling"], Service = [] }
    logs_service             = { AWS = [], Service = ["logs.${var.aws_region}.amazonaws.com"] }
    budgets_service          = { AWS = [], Service = ["budgets.amazonaws.com"] }
  }, { for kind, suffixes in local.data_key_service_suffixes : kind => { AWS = [for suffix in suffixes : format(local.data_key_role, suffix)], Service = [] } })
  data_key_via   = { for service in ["s3", "ec2", "ecr", "logs", "sns", "ssm"] : service => { StringEquals = { "kms:ViaService" = "${service}.${var.aws_region}.amazonaws.com", "kms:CallerAccount" = var.expected_account_id } } }
  data_key_grant = { Bool = { "kms:GrantIsForAWSResource" = "true" } }
  # Parameter Store names the parameter in the encryption context of every use, so the key serves only the parameters in the project's own folder.
  data_key_conditions = merge({ for service, condition in local.data_key_via : "through_${service}_in_the_account" => condition }, {
    through_s3                       = { StringEquals = { "kms:ViaService" = "s3.${var.aws_region}.amazonaws.com" } }
    grant_for_an_aws_resource        = local.data_key_grant
    grant_through_ec2_in_the_account = merge(local.data_key_via.ec2, local.data_key_grant)
    for_the_project_log_groups       = { ArnLike = { "kms:EncryptionContext:aws:logs:arn" = "arn:aws:logs:${var.aws_region}:${var.expected_account_id}:log-group:${var.project_name}_*_${var.environment}" } }
    for_the_project_parameters       = merge(local.data_key_via.ssm, { ArnLike = { "kms:EncryptionContext:PARAMETER_ARN" = "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter/${var.project_name}/*" } })
    from_the_account_budgets         = { StringEquals = { "aws:SourceAccount" = var.expected_account_id }, ArnLike = { "aws:SourceArn" = "arn:aws:budgets::${var.expected_account_id}:*" } }
  })
  # The statements of the stage: each statement of the table from its stage on, an Allow of its actions on the key to the principals of its kinds, with its
  # condition. A statement that names no principal (the lifecycle statement while no administrator is approved) is left out.
  data_key_stages    = ["key", "roles-named", "services-named", "parameters-named"]
  data_key_stage     = var.data_key_roles_named ? local.data_key_stages[length(local.data_key_stages) - 1] : "key"
  data_key_statement = jsondecode(file("${path.module}/kms_key_policy.json"))
  data_key_statement_principals = {
    for statement in local.data_key_statement : statement.sid => {
      for field in ["AWS", "Service"] : field => flatten([for kind in statement.principal : local.data_key_principals[kind][field]])
      if anytrue([for kind in statement.principal : length(local.data_key_principals[kind][field]) > 0])
    }
  }
  data_key_policy_statements = [
    for statement in local.data_key_statement : merge(
      {
        Sid       = statement.sid
        Effect    = "Allow"
        Principal = local.data_key_statement_principals[statement.sid]
        Action    = statement.action
        Resource  = "*"
      },
      statement.condition == "none" ? {} : { Condition = local.data_key_conditions[statement.condition] }
    )
    if index(local.data_key_stages, statement.from_stage) <= index(local.data_key_stages, local.data_key_stage)
    && length(local.data_key_statement_principals[statement.sid]) > 0
  ]

  # Separate identities: each administrator, the project user, each bucket or service role and each delivery role, whatever its switch.
  # IAM names are unique in their kind whatever the path, so an administrator under a path is the identity of that name. No identity may be named twice, so
  # no input gives the project user or a project role the actions of the administrator, or a reader the actions of a writer (infra/kms_key_policy.json).
  data_key_identities = concat(
    [for name in var.terraform_state_admin_principals : "${split("/", name)[0]}/${reverse(split("/", name))[0]}"],
    ["user/${var.aws_profile}", "role/AWSServiceRoleForAutoScaling"],
    [for name in values(local.data_key_lakehouse) : "role/${var.project_name}_${name}"],
    [for suffix in distinct(concat(local.data_key_reader_suffixes, local.data_key_writer_suffixes, keys(local.data_key_delivery_writers), flatten(values(local.data_key_service_suffixes)))) : "role/${var.project_name}_${suffix}_${var.environment}"]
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
