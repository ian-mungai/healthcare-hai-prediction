provider "aws" {
  profile             = coalesce(var.key_admin_profile, var.aws_profile)
  region              = var.aws_region
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
    }
  }
}

# Server access logging is configured in logging.tf (aws_s3_bucket_logging.data) and is off until the owner turns it on. trivy reads the
# default (off), so its finding stays ignored until that default is true; checkov reads the resource and needs no skip.
#trivy:ignore:AWS-0089
resource "aws_s3_bucket" "data" {
  #checkov:skip=CKV2_AWS_62:Approved acquisition-stage deferral; review when an event consumer is implemented.
  #checkov:skip=CKV_AWS_144:Approved acquisition-stage deferral; review recovery requirements and destination before production.
  #checkov:skip=CKV_AWS_145:Approved SSE-S3 default for access log delivery; with data_key_writes_required on, the bucket policy denies every other write that does not name the data key.
  bucket        = var.data_bucket_name
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket = aws_s3_bucket.data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id

  versioning_configuration {
    status = "Enabled"
  }
}

# The default encryption stays SSE-S3: AWS delivers server access logs only to a target bucket whose default encryption is SSE-S3,
# and the logs go under data_bucket_logs/ of this bucket. Every writer names the data key of kms.tf on each write instead, and the bucket policy below denies a
# write that does not. Object versions written before the key stay SSE-S3 and stay readable: they are not copied.
#trivy:ignore:AWS-0132
resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    bucket_key_enabled = false

    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "abort_incomplete_uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  # Iceberg replaces and deletes its own files, so replaced versions under lakehouse/
  # expire after 30 days. Current lakehouse files and everything outside lakehouse/ never expire.
  rule {
    id     = "expire_replaced_lakehouse_versions"
    status = "Enabled"

    filter {
      prefix = "lakehouse/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    expiration {
      expired_object_delete_marker = true
    }
  }

  # Terraform state lives under terraform_state/<stack>/ (project guide: remote state move). Only replaced versions expire, after 90 days. The
  # current state object never expires, and no other rule covers this prefix.
  dynamic "rule" {
    for_each = var.terraform_state_enabled ? [1] : []

    content {
      id     = "expire_replaced_state_versions"
      status = "Enabled"

      filter {
        prefix = "terraform_state/"
      }

      noncurrent_version_expiration {
        noncurrent_days = 90
      }

      expiration {
        expired_object_delete_marker = true
      }
    }
  }

  # Saved Terraform plans live under terraform_plans/<stack>/<commit>/ and hold values, so they expire quickly: current objects 7 days after they are
  # written and replaced versions 1 day after. S3 lets a rule carry either days or the delete-marker cleanup, so the markers of expired plans stay, as for Athena results. The
  # rule follows the flag of the plans prefix, and no other rule covers this prefix.
  dynamic "rule" {
    for_each = var.terraform_state_enabled ? [1] : []

    content {
      id     = "expire_saved_plans"
      status = "Enabled"

      filter {
        prefix = "terraform_plans/"
      }

      expiration {
        days = 7
      }

      noncurrent_version_expiration {
        noncurrent_days = 1
      }
    }
  }

  # Athena writes query results here, and they hold rows of the Public research data. Current results expire after 7 days, replaced versions after 1 day. S3 lets
  # a rule carry either days or the delete-marker cleanup, so the markers of expired results stay. The prefix is exact: no other key matches it. The rule changes
  # the live lifecycle configuration, so it exists only while the owner sets athena_retention_enabled; a default plan leaves it out.
  dynamic "rule" {
    for_each = var.athena_retention_enabled ? [1] : []

    content {
      id     = "expire_athena_results"
      status = "Enabled"

      filter {
        prefix = "athena/results/"
      }

      expiration {
        days = 7
      }

      noncurrent_version_expiration {
        noncurrent_days = 1
      }
    }
  }

  # Test captures live under ingestion_test/<test_id>/, and no role holds a delete action, so the bucket removes them: current objects
  # expire 7 days after they are written and replaced versions 1 day after. S3 lets a rule carry either days or the delete-marker cleanup, so a second rule clears the
  # markers of expired test objects. The prefix is exact (the tftest checks it), so no other key matches it: raw/ and lakehouse/ current versions never expire.
  rule {
    id     = "expire_ingestion_test_objects"
    status = "Enabled"

    filter {
      prefix = "ingestion_test/"
    }

    expiration {
      days = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  rule {
    id     = "clear_ingestion_test_delete_markers"
    status = "Enabled"

    filter {
      prefix = "ingestion_test/"
    }

    expiration {
      expired_object_delete_marker = true
    }
  }

  # The Postgres backup service writes each dump and each completion marker once under pg_backups/ (restore after a teardown). No role holds a delete
  # action, so the bucket removes them: current objects expire 30 days after they are written and replaced versions 1 day after. S3 lets a rule carry either days or the
  # delete-marker cleanup, so the markers of expired dumps stay, as for Athena results. The prefix is exact: no other key matches it.
  rule {
    id     = "expire_postgres_backups"
    status = "Enabled"

    filter {
      prefix = "pg_backups/"
    }

    expiration {
      days = 30
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # DVC stores each training matrix once, as an object named by its content hash under dvc/, and a push never replaces an
  # object with different content. Only replaced or deleted versions are old, so they expire after 30 days. Current DVC objects never expire.
  rule {
    id     = "expire_replaced_dvc_versions"
    status = "Enabled"

    filter {
      prefix = "dvc/"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    expiration {
      expired_object_delete_marker = true
    }
  }

  # The MLflow server writes each artifact once, under mlflow/. Only replaced or deleted versions are old, so they expire after
  # 30 days. Current artifacts never expire. The rule changes the live lifecycle configuration, so it exists only while the owner
  # sets mlflow_retention_enabled; a default plan leaves the rules above as they are.
  dynamic "rule" {
    for_each = var.mlflow_retention_enabled ? [1] : []

    content {
      id     = "expire_replaced_mlflow_versions"
      status = "Enabled"

      filter {
        prefix = "mlflow/"
      }

      noncurrent_version_expiration {
        noncurrent_days = 30
      }

      expiration {
        expired_object_delete_marker = true
      }
    }
  }

  # The Prometheus history shipper writes each finished metric block once under prometheus/blocks/ and no role holds a delete action, so the bucket removes them: the
  # current objects expire prometheus_history_expire_days after upload (the local retention plus 2, the age counts from the upload and the local retention from the newest
  # block) and a second rule clears the markers, as S3 lets a rule carry either days or the cleanup. The prefix is exact. The rules change the live lifecycle
  # configuration, so they exist only while the owner sets prometheus_history_retention_enabled; a default plan leaves the rules above as they are.
  dynamic "rule" {
    for_each = var.prometheus_history_retention_enabled ? [1] : []

    content {
      id     = "expire_prometheus_blocks"
      status = "Enabled"

      filter {
        prefix = "prometheus/"
      }

      expiration {
        days = var.prometheus_history_expire_days
      }

      noncurrent_version_expiration {
        noncurrent_days = 1
      }
    }
  }

  dynamic "rule" {
    for_each = var.prometheus_history_retention_enabled ? [1] : []

    content {
      id     = "clear_prometheus_delete_markers"
      status = "Enabled"

      filter {
        prefix = "prometheus/"
      }

      expiration {
        expired_object_delete_marker = true
      }
    }
  }

  # Server access logs of the project bucket (logging.tf) live under data_bucket_logs/ and expire 30 days after delivery: current objects after 30 days and the
  # versions that the expiry replaces 1 day later. S3 lets a rule carry either days or the delete-marker cleanup, so a second rule clears the markers. The prefix
  # is exact, and every other rule is under a prefix of its own (the abort of incomplete uploads touches no completed object), so no other rule covers the logs.
  dynamic "rule" {
    for_each = local.logs_in_data_bucket ? [1] : []

    content {
      id     = "expire_access_logs"
      status = "Enabled"

      filter {
        prefix = local.logs_prefix
      }

      expiration {
        days = 30
      }

      noncurrent_version_expiration {
        noncurrent_days = 1
      }
    }
  }

  dynamic "rule" {
    for_each = local.logs_in_data_bucket ? [1] : []

    content {
      id     = "clear_access_log_delete_markers"
      status = "Enabled"

      filter {
        prefix = local.logs_prefix
      }

      expiration {
        expired_object_delete_marker = true
      }
    }
  }
}

# Terraform state sits in this bucket under terraform_state/<stack>/terraform.tfstate, with its lock file beside it. Only the project user
# (the exact state and lock key of each of the six stacks, the iam stack included), the Terraform plan role (through its own role policy, never the iam stack's
# keys) and the named administrator (recovery) may touch the prefix. The Deny below names who may, so a lakehouse, job, feature or Athena principal stays out
# even if a policy of theirs holds a wildcard that reaches the prefix.
locals {
  state_prefix        = "terraform_state"
  state_project_user  = "arn:aws:iam::${var.expected_account_id}:user/${var.aws_profile}"
  state_admin_arns    = [for name in var.terraform_state_admin_principals : "arn:aws:iam::${var.expected_account_id}:${name}"]
  state_ci_roles      = [for name in ["gh_terraform_plan"] : "arn:aws:iam::${var.expected_account_id}:role/${var.project_name}_${name}_${var.environment}"]
  state_user_stacks   = ["storage", "iam", "platform", "services", "jobs", "alerts"]
  state_user_keys     = [for stack in local.state_user_stacks : "${aws_s3_bucket.data.arn}/${local.state_prefix}/${stack}/terraform.tfstate"]
  state_user_lock_key = [for key in local.state_user_keys : "${key}.tflock"]
  # Saved Terraform plans: the plan job writes each plan and its digest here, and the owner's apply path (the project user) reads them. A
  # plan holds values, so nobody else touches the prefix, and the plan role can only put objects: it reads, lists and deletes nothing there.
  plans_prefix  = "terraform_plans"
  plans_objects = ["${aws_s3_bucket.data.arn}/${local.plans_prefix}/*"]
  state_statements = [for statement in [
    {
      Sid       = "ProjectUserUsesItsStateKeys"
      Effect    = "Allow"
      Principal = { AWS = local.state_project_user }
      Action    = ["s3:GetObject", "s3:PutObject"]
      Resource  = local.state_user_keys
    },
    {
      Sid       = "ProjectUserHoldsItsStateLocks"
      Effect    = "Allow"
      Principal = { AWS = local.state_project_user }
      Action    = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource  = local.state_user_lock_key
    },
    {
      Sid       = "DenyStatePrefixToEveryoneElse"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = ["${aws_s3_bucket.data.arn}/${local.state_prefix}/*"]
      Condition = {
        ArnNotLike = { "aws:PrincipalArn" = concat([local.state_project_user], local.state_ci_roles, local.state_admin_arns) }
      }
    },
    {
      Sid       = "DenyIamStateToProjectIdentities"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = ["${aws_s3_bucket.data.arn}/${local.state_prefix}/iam/*"]
      Condition = {
        ArnLike = { "aws:PrincipalArn" = local.state_ci_roles }
      }
    },
    {
      Sid       = "ProjectUserReadsSavedPlans"
      Effect    = "Allow"
      Principal = { AWS = local.state_project_user }
      Action    = ["s3:GetObject"]
      Resource  = local.plans_objects
    },
    {
      Sid       = "DenySavedPlansToEveryoneElse"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = local.plans_objects
      Condition = {
        ArnNotLike = { "aws:PrincipalArn" = concat([local.state_project_user], local.state_ci_roles, local.state_admin_arns) }
      }
    },
    {
      Sid       = "DenySavedPlanWritesExceptThePlanRole"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]
      Resource  = local.plans_objects
      Condition = {
        ArnNotLike = { "aws:PrincipalArn" = local.state_ci_roles }
      }
    },
    {
      Sid       = "DenyThePlanRoleAnythingButSavingPlans"
      Effect    = "Deny"
      Principal = "*"
      NotAction = ["s3:PutObject"]
      Resource  = local.plans_objects
      Condition = {
        ArnLike = { "aws:PrincipalArn" = local.state_ci_roles }
      }
    }
  ] : statement if var.terraform_state_enabled]
}

resource "aws_s3_bucket_policy" "tls" {
  bucket = aws_s3_bucket.data.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource = [
        aws_s3_bucket.data.arn,
        "${aws_s3_bucket.data.arn}/*"
      ]
      Condition = {
        Bool = {
          "aws:SecureTransport" = "false"
        }
      }
    }], local.data_key_write_denies, local.log_statements, local.state_statements)
  })

  lifecycle {
    precondition {
      condition     = local.data_key_identities_separate
      error_message = local.data_key_identities_refusal
    }

    precondition {
      condition     = !var.terraform_state_enabled || length(var.terraform_state_admin_principals) > 0
      error_message = "Name the administrator principal that can recover the state in terraform_state_admin_principals before turning the state prefix on."
    }

    precondition {
      condition     = !var.access_logging_enabled || length(var.access_logging_reader_principals) > 0
      error_message = "Name the owner's administrator path in access_logging_reader_principals before turning access logging on."
    }
  }
}

locals {
  # Every write names the data key. The bucket default is SSE-S3, so a write that names nothing would be stored SSE-S3: both denies
  # refuse it, and so a write that names another encryption, no key (S3 would use the AWS managed aws/s3 key) or another key. They cover a put, the start of a
  # multipart upload and a copy (the three requests that carry the encryption headers; the parts of an upload take the encryption of its start). The log prefix is
  # the one exception: the log delivery service writes it with the default (SSE-S3), and DenyLogPrefixWritesExceptLogDelivery lets nobody else write there.
  data_key_write_denies = [for statement in [
    {
      Sid         = "DenyWritesThatNameNoAwsKmsEncryption"
      Effect      = "Deny"
      Principal   = "*"
      Action      = ["s3:PutObject"]
      NotResource = [local.logs_objects]
      Condition   = { StringNotEquals = { "s3:x-amz-server-side-encryption" = "aws:kms" } }
    },
    {
      Sid         = "DenyWritesThatNameNoDataKey"
      Effect      = "Deny"
      Principal   = "*"
      Action      = ["s3:PutObject"]
      NotResource = [local.logs_objects]
      Condition   = { StringNotEquals = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = local.data_key_arn } }
    }
  ] : statement if var.data_key_writes_required]
}
