mock_provider "aws" {
  override_during = plan

  mock_resource "aws_s3_bucket" {
    defaults = {
      id  = "example-project-ci-bucket"
      arn = "arn:aws:s3:::example-project-ci-bucket"
    }
  }
}

# The mock gives every bucket the id of the project bucket unless a resource is overridden. The logging bucket gets its own id and ARN, so a logging
# destination that points at the project bucket itself (a setting that logs into its own source) is a different value from the logging bucket and fails.
override_resource {
  target          = aws_s3_bucket.logs[0]
  override_during = plan
  values = {
    id  = "example-project-ci-bucket-logs"
    arn = "arn:aws:s3:::example-project-ci-bucket-logs"
  }
}

variables {
  aws_profile         = "example_project_dev"
  environment         = "dev"
  aws_region          = "eu-west-1"
  expected_account_id = "111111111111"
  data_bucket_name    = "example-project-ci-bucket"
  project_name        = "example_project"
}

run "private_versioned_storage" {
  command = plan

  assert {
    condition     = aws_s3_bucket.data.bucket == var.data_bucket_name && !aws_s3_bucket.data.force_destroy
    error_message = "The approved bucket must not allow forced data destruction."
  }

  assert {
    condition     = aws_s3_bucket.data.tags["DataClassification"] == "Public"
    error_message = "The data bucket must carry its own DataClassification tag of Public (decision 158), set on the resource rather than in default_tags."
  }

  assert {
    condition = alltrue([
      aws_s3_bucket_public_access_block.data.block_public_acls,
      aws_s3_bucket_public_access_block.data.block_public_policy,
      aws_s3_bucket_public_access_block.data.ignore_public_acls,
      aws_s3_bucket_public_access_block.data.restrict_public_buckets
    ])
    error_message = "All four public-access blocks must remain enabled."
  }

  assert {
    condition     = one(aws_s3_bucket_ownership_controls.data.rule).object_ownership == "BucketOwnerEnforced"
    error_message = "The bucket must own its objects with ACLs disabled."
  }

  assert {
    condition     = one(aws_s3_bucket_versioning.data.versioning_configuration).status == "Enabled"
    error_message = "Versioning must remain enabled."
  }

  assert {
    condition     = one(one(aws_s3_bucket_server_side_encryption_configuration.data.rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    error_message = "Default encryption must remain enabled."
  }

  assert {
    condition = alltrue([
      jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Effect == "Deny",
      jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Principal == "*",
      jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Action == "s3:*",
      jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Condition.Bool["aws:SecureTransport"] == "false"
    ])
    error_message = "The bucket policy must deny unencrypted transport for every principal and operation."
  }

  assert {
    condition     = toset(keys(output.acquisition_prefixes)) == toset(["raw", "reference", "manifests", "audit"])
    error_message = "Legacy evidence prefixes must remain available during the additive layout transition."
  }

  assert {
    condition = tomap(output.dataset_prefixes) == tomap({
      for category in ["data", "references", "manifests", "audit"] :
      category => "s3://${var.data_bucket_name}/{dataset_id}/${category}/"
    })
    error_message = "Every dataset must have its own data, references, manifests and audit paths."
  }

  assert {
    condition = tomap(output.collection_prefixes) == tomap({
      for category in ["datasets", "references", "manifests", "audit"] :
      category => "s3://${var.data_bucket_name}/{publisher}/{collection}/${category}/"
    })
    error_message = "All collections must share the publisher/collection layout without duplicating reference documents per table."
  }

  assert {
    condition = toset(jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Resource) == toset([
      "arn:aws:s3:::${var.data_bucket_name}", "arn:aws:s3:::${var.data_bucket_name}/*"
    ])
    error_message = "The TLS-only policy must protect both the approved bucket and its objects."
  }
}

# Preparation only: mocked plans cannot verify AWS scheduling, permissions or existing remote rules.
# Guard missing/duplicate/disabled rules, wrong bucket/delay/filter and accidental object expiry or transition.
# Replaced Iceberg file versions under lakehouse/ expire after 30 days; nothing else ever does.
# The provider computes the bucket-wide filter prefix and the expiration days and date only at apply, so a mocked plan
# cannot read them; the saved real plan is checked for them before any apply.
run "lifecycle_cleanup_rules" {
  command = plan

  assert {
    condition = (
      aws_s3_bucket_lifecycle_configuration.data.bucket == aws_s3_bucket.data.id &&
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 6 &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.status == "Enabled"]) &&
      toset([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id]) == toset(["abort_incomplete_uploads", "expire_replaced_lakehouse_versions", "expire_replaced_dvc_versions", "expire_ingestion_test_objects", "clear_ingestion_test_delete_markers", "expire_postgres_backups"])
    )
    error_message = "A default plan must hold exactly five enabled rules on the existing data bucket: incomplete-upload cleanup, replaced lakehouse versions, replaced DVC versions and the two ingestion_test/ rules. The Athena results rule and the MLflow rule stay out until their flags are set."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.abort_incomplete_multipart_upload).days_after_initiation == 7 &&
      length(rule.expiration) == 0 &&
      length(rule.noncurrent_version_expiration) == 0
      if rule.id == "abort_incomplete_uploads"
    ])
    error_message = "The bucket-wide rule may only abort incomplete uploads after seven days; it never expires objects, versions or delete markers."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.filter).prefix == "lakehouse/" &&
      one(rule.noncurrent_version_expiration).noncurrent_days == 30 &&
      one(rule.expiration).expired_object_delete_marker == true &&
      length(rule.abort_incomplete_multipart_upload) == 0
      if rule.id == "expire_replaced_lakehouse_versions"
    ])
    error_message = "Only replaced versions under lakehouse/ may expire, after 30 days; current lakehouse files never expire and orphaned delete markers are removed."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.filter).prefix == "dvc/" &&
      one(rule.noncurrent_version_expiration).noncurrent_days == 30 &&
      one(rule.expiration).expired_object_delete_marker == true &&
      length(rule.abort_incomplete_multipart_upload) == 0
      if rule.id == "expire_replaced_dvc_versions"
    ])
    error_message = "Only replaced versions under dvc/ may expire, after 30 days; current DVC objects never expire and orphaned delete markers are removed."
  }

  # Which rule can expire which key. The bucket-wide upload rule never expires anything, so it is left out: the provider computes its filter at apply.
  assert {
    condition = alltrue([
      for key, expected in {
        "athena/results/abc.csv"                     = ""
        "athena/results/2026/10/30/abc.csv.metadata" = ""
        "athena/results_old/abc.csv"                 = ""
        "athena/other.csv"                           = ""
        "athena/"                                    = ""
        "lakehouse/gold/dim_state/data/a.parquet"    = "expire_replaced_lakehouse_versions"
        "dvc/ab/cdef"                                = "expire_replaced_dvc_versions"
        "raw/a.csv"                                  = ""
        "reference/a.csv"                            = ""
        "manifests/m.json"                           = ""
        "audit/a.json"                               = ""
        "other.txt"                                  = ""
        } : join(",", [
          for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id
          if rule.id != "abort_incomplete_uploads" && startswith(key, one(rule.filter).prefix)
      ]) == expected
    ])
    error_message = "With no flag set, no rule reaches the athena/results/ prefix, and each other rule reaches its own prefix only."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      length(rule.transition) == 0 &&
      length(rule.noncurrent_version_transition) == 0 &&
      length(rule.filter) == 1 &&
      length(one(rule.filter).and) == 0 &&
      length(one(rule.filter).tag) == 0
    ])
    error_message = "Rules must never transition objects and must use a single filter without tag or compound restrictions."
  }
}

# D4 (owner, Nov 12 2026): test captures live under ingestion_test/<test_id>/ and expire. Only this prefix expires current objects, besides the plans and
# Athena results rules. The prefix is exact, so a typing mistake cannot reach raw/ or lakehouse/.
run "ingestion_test_folder_expires_and_nothing_else_does" {
  command = plan

  assert {
    condition = (
      length([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_ingestion_test_objects"]) == 1 &&
      alltrue([
        for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
        rule.status == "Enabled" &&
        one(rule.filter).prefix == "ingestion_test/" &&
        one(rule.expiration).days == 7 &&
        one(rule.noncurrent_version_expiration).noncurrent_days == 1 &&
        length(rule.abort_incomplete_multipart_upload) == 0
        if rule.id == "expire_ingestion_test_objects"
      ])
    )
    error_message = "Test objects expire 7 days after they are written and their replaced versions 1 day after, under the exact prefix ingestion_test/."
  }

  assert {
    condition = (
      length([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "clear_ingestion_test_delete_markers"]) == 1 &&
      alltrue([
        for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
        rule.status == "Enabled" &&
        one(rule.filter).prefix == "ingestion_test/" &&
        one(rule.expiration).expired_object_delete_marker == true &&
        length(rule.noncurrent_version_expiration) == 0 &&
        length(rule.abort_incomplete_multipart_upload) == 0
        if rule.id == "clear_ingestion_test_delete_markers"
      ])
    )
    error_message = "Delete markers of expired test objects are cleared in a second rule, because S3 does not allow that with days in one rule."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      !strcontains(rule.id, "ingestion_test") || one(rule.filter).prefix == "ingestion_test/"
    ])
    error_message = "Every ingestion test rule filters on exactly ingestion_test/."
  }

  assert {
    condition = alltrue([
      for key, expected in {
        "ingestion_test/ingestion_abcd1234/raw/a.csv" = "expire_ingestion_test_objects,clear_ingestion_test_delete_markers"
        "ingestion_test/"                             = "expire_ingestion_test_objects,clear_ingestion_test_delete_markers"
        "ingestion_test"                              = ""
        "ingestion_tests/a.csv"                       = ""
        "raw/ingestion_test/a.csv"                    = ""
        "raw/example/collection/datasets/t/a.csv"     = ""
        "lakehouse/gold/dim_state/data/a.parquet"     = "expire_replaced_lakehouse_versions"
        } : join(",", [
          for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id
          if rule.id != "abort_incomplete_uploads" && startswith(key, one(rule.filter).prefix)
      ]) == expected
    ])
    error_message = "The test rules reach keys under ingestion_test/ only, and no rule reaches raw/ beyond what it did."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      length(rule.expiration) == 0 || one(rule.expiration).expired_object_delete_marker == true
      if rule.id != "abort_incomplete_uploads" && one(rule.filter).prefix != "ingestion_test/" && contains(["raw/", "lakehouse/"], one(rule.filter).prefix)
    ])
    error_message = "No rule expires a current object of raw/ or lakehouse/: only ingestion_test/ does."
  }
}

# The MLflow artifact rule is a live change to the bucket's lifecycle configuration, so it exists only when the owner turns the flag on.
run "mlflow_retention_rule_only_with_its_flag" {
  command = plan

  variables {
    mlflow_retention_enabled = true
  }

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 7 &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.status == "Enabled"]) &&
      toset([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id]) == toset(["abort_incomplete_uploads", "expire_replaced_lakehouse_versions", "expire_replaced_dvc_versions", "expire_ingestion_test_objects", "clear_ingestion_test_delete_markers", "expire_postgres_backups", "expire_replaced_mlflow_versions"])
    )
    error_message = "With mlflow_retention_enabled the plan must add exactly the MLflow rule to the six default rules."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.filter).prefix == "mlflow/" &&
      one(rule.noncurrent_version_expiration).noncurrent_days == 30 &&
      one(rule.expiration).expired_object_delete_marker == true &&
      length(rule.abort_incomplete_multipart_upload) == 0
      if rule.id == "expire_replaced_mlflow_versions"
    ])
    error_message = "Only replaced versions under mlflow/ may expire, after 30 days; current MLflow artifacts never expire and orphaned delete markers are removed."
  }
}

# The Prometheus history rules are a live change to the bucket's lifecycle configuration, so they exist only when the owner turns the flag on. Blocks are written once, so
# only the current objects age out, after prometheus_history_expire_days (the local retention of 15 days plus 2), and their delete markers are cleared.
run "prometheus_history_rules_only_with_their_flag" {
  command = plan

  variables {
    prometheus_history_retention_enabled = true
  }

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 8 &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.status == "Enabled"]) &&
      toset([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id]) == toset(["abort_incomplete_uploads", "expire_replaced_lakehouse_versions", "expire_replaced_dvc_versions", "expire_postgres_backups", "expire_ingestion_test_objects", "clear_ingestion_test_delete_markers", "expire_prometheus_blocks", "clear_prometheus_delete_markers"])
    )
    error_message = "With prometheus_history_retention_enabled the plan must add exactly the two Prometheus rules to the six default rules."
  }

  assert {
    condition = (
      one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_prometheus_blocks"]).filter[0].prefix == "prometheus/" &&
      one(one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_prometheus_blocks"]).expiration).days == 17 &&
      one(one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_prometheus_blocks"]).noncurrent_version_expiration).noncurrent_days == 1 &&
      one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "clear_prometheus_delete_markers"]).filter[0].prefix == "prometheus/" &&
      one(one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "clear_prometheus_delete_markers"]).expiration).expired_object_delete_marker == true
    )
    error_message = "Only prometheus/ objects expire, after 17 days (15 days of local retention plus 2), and the markers they leave are cleared."
  }
}

run "prometheus_history_expiry_below_three_days_is_refused" {
  command = plan

  variables {
    prometheus_history_retention_enabled = true
    prometheus_history_expire_days       = 2
  }

  expect_failures = [var.prometheus_history_expire_days]
}

# The Athena results rule is a live change to the bucket's lifecycle configuration, so it exists only when the owner turns the flag on, like the MLflow rule.
run "athena_results_rule_only_with_its_flag" {
  command = plan

  variables {
    athena_retention_enabled = true
  }

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 7 &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.status == "Enabled"]) &&
      toset([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id]) == toset(["abort_incomplete_uploads", "expire_replaced_lakehouse_versions", "expire_replaced_dvc_versions", "expire_ingestion_test_objects", "clear_ingestion_test_delete_markers", "expire_postgres_backups", "expire_athena_results"])
    )
    error_message = "With athena_retention_enabled the plan must add exactly the Athena results rule to the six default rules."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.filter).prefix == "athena/results/" &&
      one(rule.expiration).days == 7 &&
      one(rule.noncurrent_version_expiration).noncurrent_days == 1 &&
      length(rule.abort_incomplete_multipart_upload) == 0
      if rule.id == "expire_athena_results"
    ])
    error_message = "Athena query results expire after seven days and their replaced versions after one day, under athena/results/ only."
  }

  assert {
    condition = alltrue([
      for key, expected in {
        "athena/results/abc.csv"                     = "expire_athena_results"
        "athena/results/2026/10/30/abc.csv.metadata" = "expire_athena_results"
        "athena/results_old/abc.csv"                 = ""
        "athena/other.csv"                           = ""
        "athena/"                                    = ""
        "lakehouse/gold/dim_state/data/a.parquet"    = "expire_replaced_lakehouse_versions"
        "dvc/ab/cdef"                                = "expire_replaced_dvc_versions"
        "other.txt"                                  = ""
        } : join(",", [
          for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id
          if rule.id != "abort_incomplete_uploads" && startswith(key, one(rule.filter).prefix)
      ]) == expected
    ])
    error_message = "The Athena results rule reaches keys under athena/results/ only, and no other rule reaches that prefix."
  }
}

run "both_retention_flags_add_both_rules" {
  command = plan

  variables {
    athena_retention_enabled = true
    mlflow_retention_enabled = true
  }

  assert {
    condition     = length(aws_s3_bucket_lifecycle_configuration.data.rule) == 8
    error_message = "Both flags add their rule beside the six default rules and nothing else."
  }
}

run "reject_administrator_profile" {
  command = plan

  variables {
    aws_profile = "example_admin"
  }

  expect_failures = [var.aws_profile]
}

run "reject_invalid_bucket" {
  command = plan

  variables {
    data_bucket_name = "invalid_bucket"
  }

  expect_failures = [var.data_bucket_name]
}

run "reject_invalid_account" {
  command = plan

  variables {
    expected_account_id = "invalid"
  }

  expect_failures = [var.expected_account_id]
}

run "accept_alternate_region" {
  command = plan

  variables {
    aws_region = "ap-southeast-2"
  }
}

run "reject_empty_region" {
  command = plan

  variables {
    aws_region = ""
  }

  expect_failures = [var.aws_region]
}

run "reject_malformed_region" {
  command = plan

  variables {
    aws_region = "ap_southeast_2"
  }

  expect_failures = [var.aws_region]
}

run "reject_padded_region" {
  command = plan

  variables {
    aws_region = " eu-west-1 "
  }

  expect_failures = [var.aws_region]
}

run "reject_null_region" {
  command = plan

  variables {
    aws_region = null
  }

  expect_failures = [var.aws_region]
}

run "reject_unsupported_environment" {
  command = plan

  variables {
    environment = "development"
  }

  expect_failures = [var.environment]
}

run "reject_legacy_user_profile" {
  command = plan

  variables {
    aws_profile = "example_project_user"
  }

  expect_failures = [var.aws_profile]
}

# Terraform state of the stacks lives in this bucket under terraform_state/<stack>/. Everything below is off by default.
run "state_prefix_is_off_by_default" {
  command = plan

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 6 &&
      length(jsondecode(aws_s3_bucket_policy.tls.policy).Statement) == 1
    )
    error_message = "With the flag off the lifecycle rules and the bucket policy must stay as they are."
  }
}

run "state_prefix_rule_expires_replaced_versions_only" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      length(aws_s3_bucket_lifecycle_configuration.data.rule) == 8 &&
      alltrue([
        for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
        one(rule.filter).prefix == "terraform_state/" &&
        one(rule.noncurrent_version_expiration).noncurrent_days == 90 &&
        one(rule.expiration).expired_object_delete_marker == true &&
        length(rule.abort_incomplete_multipart_upload) == 0
        if rule.id == "expire_replaced_state_versions"
      ])
    )
    error_message = "Replaced state versions expire after 90 days under terraform_state/ only. Current state objects never expire."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      (length(rule.expiration) == 0 || one(rule.expiration).expired_object_delete_marker == true) &&
      (length(rule.noncurrent_version_expiration) == 0 || one(rule.filter).prefix != "")
      if !contains(["expire_replaced_state_versions", "expire_saved_plans", "expire_ingestion_test_objects", "expire_postgres_backups"], rule.id)
    ])
    error_message = "No other rule may expire a current object, and no other rule may expire versions of the whole bucket."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      !startswith("terraform_state/", one(rule.filter).prefix) || rule.id == "expire_replaced_state_versions" || one(rule.filter).prefix == "terraform_state/"
      if rule.id != "abort_incomplete_uploads"
    ])
    error_message = "No rule except the state rule may cover the state prefix."
  }
}

run "state_keys_belong_to_the_project_user_and_ci_only" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      jsondecode(aws_s3_bucket_policy.tls.policy).Statement[0].Sid == "DenyInsecureTransport" &&
      length([for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement if statement.Sid == "ProjectUserUsesItsStateKeys"]) == 1 &&
      length([
        for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement
        if statement.Sid == "ProjectUserUsesItsStateKeys" &&
        statement.Effect == "Allow" &&
        statement.Principal.AWS == "arn:aws:iam::111111111111:user/example_project_dev" &&
        toset(statement.Action) == toset(["s3:GetObject", "s3:PutObject"]) &&
        length(statement.Resource) == 6 &&
        toset(statement.Resource) == toset([
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/alerts/terraform.tfstate",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/iam/terraform.tfstate",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/jobs/terraform.tfstate",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/platform/terraform.tfstate",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/services/terraform.tfstate",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/storage/terraform.tfstate"
        ])
      ]) == 1 &&
      alltrue([
        for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
        statement.Principal.AWS == "arn:aws:iam::111111111111:user/example_project_dev"
        if statement.Effect == "Allow"
      ])
    )
    error_message = "Exactly one Allow lets the project user get and put the storage, iam, platform, services, jobs and alerts state keys and no other key."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement if statement.Sid == "ProjectUserHoldsItsStateLocks"]) == 1 &&
      length([
        for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement
        if statement.Sid == "ProjectUserHoldsItsStateLocks" &&
        statement.Effect == "Allow" &&
        statement.Principal.AWS == "arn:aws:iam::111111111111:user/example_project_dev" &&
        length(statement.Resource) == 6 &&
        toset(statement.Resource) == toset([
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/alerts/terraform.tfstate.tflock",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/iam/terraform.tfstate.tflock",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/jobs/terraform.tfstate.tflock",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/platform/terraform.tfstate.tflock",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/services/terraform.tfstate.tflock",
          "arn:aws:s3:::example-project-ci-bucket/terraform_state/storage/terraform.tfstate.tflock"
        ]) &&
        toset(statement.Action) == toset(["s3:GetObject", "s3:PutObject", "s3:DeleteObject"])
      ]) == 1
    )
    error_message = "Exactly one Allow lets the project user read, write and delete the lock file of each of the six stacks and nothing else."
  }

  assert {
    condition = jsonencode(jsondecode(aws_s3_bucket_policy.tls.policy)) == jsonencode({
      Version = "2012-10-17"
      Statement = [
        {
          Sid       = "DenyInsecureTransport"
          Effect    = "Deny"
          Principal = "*"
          Action    = "s3:*"
          Resource  = ["arn:aws:s3:::example-project-ci-bucket", "arn:aws:s3:::example-project-ci-bucket/*"]
          Condition = { Bool = { "aws:SecureTransport" = "false" } }
        },
        {
          Sid       = "ProjectUserUsesItsStateKeys"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::111111111111:user/example_project_dev" }
          Action    = ["s3:GetObject", "s3:PutObject"]
          Resource  = [for stack in ["storage", "iam", "platform", "services", "jobs", "alerts"] : "arn:aws:s3:::example-project-ci-bucket/terraform_state/${stack}/terraform.tfstate"]
        },
        {
          Sid       = "ProjectUserHoldsItsStateLocks"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::111111111111:user/example_project_dev" }
          Action    = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
          Resource  = [for stack in ["storage", "iam", "platform", "services", "jobs", "alerts"] : "arn:aws:s3:::example-project-ci-bucket/terraform_state/${stack}/terraform.tfstate.tflock"]
        },
        {
          Sid       = "DenyStatePrefixToEveryoneElse"
          Effect    = "Deny"
          Principal = "*"
          Action    = "s3:*"
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_state/*"]
          Condition = { ArnNotLike = { "aws:PrincipalArn" = ["arn:aws:iam::111111111111:user/example_project_dev", "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev", "arn:aws:iam::111111111111:role/example_admin"] } }
        },
        {
          Sid       = "DenyIamStateToProjectIdentities"
          Effect    = "Deny"
          Principal = "*"
          Action    = "s3:*"
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_state/iam/*"]
          Condition = { ArnLike = { "aws:PrincipalArn" = ["arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"] } }
        },
        {
          Sid       = "ProjectUserReadsSavedPlans"
          Effect    = "Allow"
          Principal = { AWS = "arn:aws:iam::111111111111:user/example_project_dev" }
          Action    = ["s3:GetObject"]
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_plans/*"]
        },
        {
          Sid       = "DenySavedPlansToEveryoneElse"
          Effect    = "Deny"
          Principal = "*"
          Action    = "s3:*"
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_plans/*"]
          Condition = { ArnNotLike = { "aws:PrincipalArn" = ["arn:aws:iam::111111111111:user/example_project_dev", "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev", "arn:aws:iam::111111111111:role/example_admin"] } }
        },
        {
          Sid       = "DenySavedPlanWritesExceptThePlanRole"
          Effect    = "Deny"
          Principal = "*"
          Action    = ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_plans/*"]
          Condition = { ArnNotLike = { "aws:PrincipalArn" = ["arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"] } }
        },
        {
          Sid       = "DenyThePlanRoleAnythingButSavingPlans"
          Effect    = "Deny"
          Principal = "*"
          NotAction = ["s3:PutObject"]
          Resource  = ["arn:aws:s3:::example-project-ci-bucket/terraform_plans/*"]
          Condition = { ArnLike = { "aws:PrincipalArn" = ["arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"] } }
        }
      ]
    })
    error_message = "With the state prefix on, the bucket policy is exactly the transport deny and the eight state and saved plan statements: every resource, action and principal set, and no other statement. state_protection.expected_policy compares the plan and the live bucket with the same policy."
  }
}

run "every_other_principal_is_denied_the_state_prefix" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenyStatePrefixToEveryoneElse" &&
      statement.Effect == "Deny" &&
      statement.Principal == "*" &&
      statement.Action == "s3:*" &&
      join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_state/*" &&
      join(",", sort(tolist(statement.Condition.ArnNotLike["aws:PrincipalArn"]))) == join(",", sort([
        "arn:aws:iam::111111111111:user/example_project_dev",
        "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev",
        "arn:aws:iam::111111111111:role/example_admin"
      ]))
    ])
    error_message = "Only the project user, the Terraform plan role and the named administrator may touch terraform_state/. Every lakehouse, job, feature and Athena principal is denied by name-free exclusion."
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenyIamStateToProjectIdentities" &&
      statement.Effect == "Deny" &&
      join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_state/iam/*" &&
      join(",", tolist(statement.Condition.ArnLike["aws:PrincipalArn"])) == "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"
    ])
    error_message = "The plan role, and not the project user, must be denied the iam stack's state."
  }
}

run "state_needs_a_named_administrator" {
  command = plan

  variables {
    terraform_state_enabled = true
  }

  expect_failures = [aws_s3_bucket_policy.tls]
}

run "state_admin_an_empty_administrator_is_refused" {
  command = plan

  variables {
    terraform_state_admin_principals = [""]
  }

  expect_failures = [var.terraform_state_admin_principals]
}

run "state_admin_an_administrator_with_an_empty_name_is_refused" {
  command = plan

  variables {
    terraform_state_admin_principals = ["role/"]
  }

  expect_failures = [var.terraform_state_admin_principals]
}

run "state_admin_an_administrator_with_an_empty_name_after_a_path_is_refused" {
  command = plan

  variables {
    terraform_state_admin_principals = ["role//"]
  }

  expect_failures = [var.terraform_state_admin_principals]
}

run "state_admin_an_administrator_with_an_empty_first_path_part_is_refused" {
  command = plan

  variables {
    terraform_state_admin_principals = ["user//x"]
  }

  expect_failures = [var.terraform_state_admin_principals]
}

run "state_admin_an_administrator_path_that_ends_in_a_slash_is_refused" {
  command = plan

  variables {
    terraform_state_admin_principals = ["role/x/"]
  }

  expect_failures = [var.terraform_state_admin_principals]
}

run "state_admin_with_a_path_and_a_final_name_is_accepted" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_path/example_admin"]
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenyStatePrefixToEveryoneElse" &&
      jsonencode(statement.Condition.ArnNotLike["aws:PrincipalArn"]) == jsonencode(["arn:aws:iam::111111111111:user/example_project_dev", "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev", "arn:aws:iam::111111111111:role/example_path/example_admin"])
    ])
    error_message = "A role or user path that ends in a name must be accepted."
  }
}

run "access_logging_is_off_by_default" {
  command = plan

  assert {
    condition = (
      length(aws_s3_bucket.logs) == 0 &&
      length(aws_s3_bucket_ownership_controls.logs) == 0 &&
      length(aws_s3_bucket_public_access_block.logs) == 0 &&
      length(aws_s3_bucket_server_side_encryption_configuration.logs) == 0 &&
      length(aws_s3_bucket_lifecycle_configuration.logs) == 0 &&
      length(aws_s3_bucket_policy.logs) == 0 &&
      length(aws_s3_bucket_logging.data) == 0
    )
    error_message = "With the flag off the stack must plan no logging bucket, no setting of it and no logging setting on the project bucket."
  }
}

# The owner apply of access logging reviews the saved plan: exactly these seven resources are added, so a plan that adds an eighth or leaves one out is
# wrong. A test plan cannot list its own resource actions, so the first assert reads the stack's source: the resources whose count is the access logging
# switch, and every resource of logging.tf, are exactly the seven.
run "access_logging_adds_exactly_the_logging_bucket_its_five_settings_and_the_logging_setting" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      length(aws_s3_bucket.logs) == 1 &&
      length(aws_s3_bucket_ownership_controls.logs) == 1 &&
      length(aws_s3_bucket_public_access_block.logs) == 1 &&
      length(aws_s3_bucket_server_side_encryption_configuration.logs) == 1 &&
      length(aws_s3_bucket_lifecycle_configuration.logs) == 1 &&
      length(aws_s3_bucket_policy.logs) == 1 &&
      length(aws_s3_bucket_logging.data) == 1
    )
    error_message = "With the flag on the stack must plan the logging bucket, its ownership controls, public access block, encryption, lifecycle and policy, and the logging setting of the project bucket."
  }

  assert {
    condition = var.access_logging_enabled && join(",", sort([
      for found in concat([
        for name in fileset(path.module, "*.tf") :
        regexall("resource \"([a-z0-9_]+)\" \"([a-z0-9_]+)\" \\{[^{}]*?count\\s*=\\s*var\\.access_logging_enabled", file("${path.module}/${name}"))
      ]...) : "${found[0]}.${found[1]}"
      ])) == join(",", [
      "aws_s3_bucket.logs",
      "aws_s3_bucket_lifecycle_configuration.logs",
      "aws_s3_bucket_logging.data",
      "aws_s3_bucket_ownership_controls.logs",
      "aws_s3_bucket_policy.logs",
      "aws_s3_bucket_public_access_block.logs",
      "aws_s3_bucket_server_side_encryption_configuration.logs",
    ])
    error_message = "The resources the access logging switch creates must be exactly the logging bucket, its ownership controls, public access block, encryption, lifecycle and policy, and the logging setting of the project bucket: an eighth resource changes the owner's reviewed plan."
  }

  assert {
    condition = var.access_logging_enabled && join(",", sort([
      for found in regexall("resource \"([a-z0-9_]+)\" \"([a-z0-9_]+)\" \\{", file("${path.module}/logging.tf")) : "${found[0]}.${found[1]}"
      ])) == join(",", [
      "aws_s3_bucket.logs",
      "aws_s3_bucket_lifecycle_configuration.logs",
      "aws_s3_bucket_logging.data",
      "aws_s3_bucket_ownership_controls.logs",
      "aws_s3_bucket_policy.logs",
      "aws_s3_bucket_public_access_block.logs",
      "aws_s3_bucket_server_side_encryption_configuration.logs",
    ])
    error_message = "logging.tf must declare exactly the seven logging resources, each gated by the switch."
  }

  assert {
    condition     = aws_s3_bucket.logs[0].bucket == "${aws_s3_bucket.data.bucket}-logs" && aws_s3_bucket_logging.data[0].target_bucket == aws_s3_bucket.logs[0].id
    error_message = "The logging bucket is the project bucket name plus -logs, the one name the project profile may create, and the project bucket logs to it."
  }

  assert {
    condition     = aws_s3_bucket.logs[0].id != aws_s3_bucket.data.id && aws_s3_bucket_logging.data[0].target_bucket != aws_s3_bucket.data.id && aws_s3_bucket_logging.data[0].bucket == aws_s3_bucket.data.id
    error_message = "The project bucket must log into the logging bucket, never into itself."
  }
}

# A later routine storage plan that carries no logging inputs would remove the setting, and so stop the delivery of the logs. prevent_destroy on the setting
# makes Terraform refuse such a plan. A test plan against a mock provider cannot plan a destroy, so the assert reads the resource block of logging.tf.
run "the_logging_setting_cannot_be_planned_away" {
  command = plan

  assert {
    condition = length(var.data_bucket_name) > 0 && length(regexall(
      "resource \"aws_s3_bucket_logging\" \"data\" \\{[^{}]*lifecycle \\{[^{}]*prevent_destroy\\s*=\\s*true",
      file("${path.module}/logging.tf")
    )) == 1
    error_message = "aws_s3_bucket_logging.data must carry prevent_destroy, so that a plan without the logging inputs is refused instead of turning the logs off."
  }
}

run "logging_bucket_is_private_encrypted_tls_only_and_expires_logs" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      aws_s3_bucket.logs[0].bucket == "example-project-ci-bucket-logs" &&
      aws_s3_bucket.logs[0].force_destroy == false &&
      aws_s3_bucket.logs[0].tags["DataClassification"] == "Confidential" &&
      aws_s3_bucket_public_access_block.logs[0].block_public_acls &&
      aws_s3_bucket_public_access_block.logs[0].block_public_policy &&
      aws_s3_bucket_public_access_block.logs[0].ignore_public_acls &&
      aws_s3_bucket_public_access_block.logs[0].restrict_public_buckets &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.logs[0].rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256" &&
      one(aws_s3_bucket_ownership_controls.logs[0].rule).object_ownership == "BucketOwnerEnforced"
    )
    error_message = "The logging bucket must be private, encrypted with SSE-S3 (the only kind a log destination supports) and own its objects."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.logs[0].rule :
      one(rule.expiration).days == 30 && length(rule.noncurrent_version_expiration) == 0 && one(rule.filter).prefix == "data_bucket_logs/"
      if rule.id == "expire_access_logs"
    ]) && length(aws_s3_bucket_lifecycle_configuration.logs[0].rule) == 2
    error_message = "Access logs expire 30 days after delivery, and incomplete uploads are aborted."
  }

  assert {
    condition = (
      aws_s3_bucket_logging.data[0].target_prefix == "data_bucket_logs/" &&
      aws_s3_bucket_logging.data[0].bucket == aws_s3_bucket.data.id
    )
    error_message = "The project bucket must deliver its access logs to the logging bucket under data_bucket_logs/."
  }
}

run "log_delivery_is_scoped_to_the_project_bucket" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_admin"]
  }

  override_resource {
    target          = aws_s3_bucket.logs[0]
    override_during = plan
    values = {
      arn = "arn:aws:s3:::example-project-ci-bucket-logs"
    }
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.logs[0].policy).Statement :
      statement.Sid == "AllowLogDeliveryFromTheProjectBucket" &&
      statement.Effect == "Allow" &&
      statement.Principal.Service == "logging.s3.amazonaws.com" &&
      statement.Action == "s3:PutObject" &&
      statement.Resource == "arn:aws:s3:::example-project-ci-bucket-logs/data_bucket_logs/*" &&
      statement.Condition.ArnLike["aws:SourceArn"] == "arn:aws:s3:::example-project-ci-bucket" &&
      statement.Condition.StringEquals["aws:SourceAccount"] == "111111111111"
    ])
    error_message = "The log delivery service may write under data_bucket_logs/ only for the project bucket of this account."
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.logs[0].policy).Statement :
      statement.Sid == "DenyInsecureTransport" && statement.Effect == "Deny" && statement.Condition.Bool["aws:SecureTransport"] == "false"
    ])
    error_message = "The logging bucket must refuse plain HTTP."
  }
}

run "only_the_owner_admin_path_reads_the_logs" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_admin"]
  }

  override_resource {
    target          = aws_s3_bucket.logs[0]
    override_during = plan
    values = {
      arn = "arn:aws:s3:::example-project-ci-bucket-logs"
    }
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.logs[0].policy).Statement :
      statement.Sid == "DenyLogReadsToEveryoneElse" &&
      statement.Effect == "Deny" &&
      statement.Principal == "*" &&
      join(",", sort(tolist(statement.Action))) == "s3:GetObject,s3:GetObjectAttributes,s3:GetObjectTagging,s3:GetObjectVersion" &&
      join(",", tolist(statement.Condition.ArnNotLike["aws:PrincipalArn"])) == "arn:aws:iam::111111111111:role/example_admin"
    ])
    error_message = "Every principal except the named administrator path must be denied reading and listing the logs."
  }
}

run "logging_needs_a_named_reader" {
  command = plan

  variables {
    access_logging_enabled = true
  }

  expect_failures = [aws_s3_bucket_policy.logs]
}

run "logging_reader_a_reader_with_an_empty_name_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = ["role/"]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_a_reader_with_an_empty_name_after_a_path_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = ["role//"]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_a_reader_path_that_ends_in_a_slash_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = ["role/path/"]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_a_reader_with_an_empty_path_part_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = ["role/path//name"]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_an_empty_reader_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = [""]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_a_reader_with_an_empty_first_path_part_is_refused" {
  command = plan

  variables {
    access_logging_reader_principals = ["user//x"]
  }

  expect_failures = [var.access_logging_reader_principals]
}

run "logging_reader_with_a_path_and_a_final_name_is_accepted" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_path/example_admin", "user/example.admin"]
  }

  assert {
    condition     = length(aws_s3_bucket_policy.logs) == 1
    error_message = "A role or user path that ends in a name must be accepted."
  }
}

run "logging_bucket_name_must_fit" {
  command = plan

  variables {
    access_logging_enabled           = true
    access_logging_reader_principals = ["role/example_admin"]
    data_bucket_name                 = "example-project-ci-bucket-name-that-is-already-long-for-a-su"
  }

  expect_failures = [aws_s3_bucket.logs]
}

# D18 saved plans: CI saves each Terraform plan and its digest under terraform_plans/. A plan holds values, so only the plan role writes there, only the project
# user (the owner's apply path) and the named administrator read, and no other principal touches the prefix.
run "saved_plans_are_off_without_the_state_flag" {
  command = plan

  assert {
    condition = jsonencode(jsondecode(aws_s3_bucket_policy.tls.policy)) == jsonencode({
      Version = "2012-10-17"
      Statement = [{
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = ["arn:aws:s3:::example-project-ci-bucket", "arn:aws:s3:::example-project-ci-bucket/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      }]
    })
    error_message = "With the flag off the bucket policy must name no saved plans prefix."
  }
}

run "saved_plans_are_read_by_the_project_user_and_nobody_else_allowed" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement if statement.Sid == "ProjectUserReadsSavedPlans"]) == 1 &&
      alltrue([
        for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
        statement.Effect == "Allow" &&
        statement.Principal.AWS == "arn:aws:iam::111111111111:user/example_project_dev" &&
        join(",", tolist(statement.Action)) == "s3:GetObject" &&
        join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_plans/*"
        if statement.Sid == "ProjectUserReadsSavedPlans"
      ])
    )
    error_message = "The project user, which runs the owner's apply path, reads saved plans and nothing else under that prefix."
  }

  assert {
    condition = jsonencode([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement : statement.Sid if statement.Effect == "Allow"
    ]) == jsonencode(["ProjectUserUsesItsStateKeys", "ProjectUserHoldsItsStateLocks", "ProjectUserReadsSavedPlans"])
    error_message = "No other bucket policy statement may allow an object under terraform_plans/. The plan role gets its write from its own role policy."
  }
}

run "every_other_principal_is_denied_the_saved_plans" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenySavedPlansToEveryoneElse" &&
      statement.Effect == "Deny" &&
      statement.Principal == "*" &&
      statement.Action == "s3:*" &&
      join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_plans/*" &&
      join(",", sort(tolist(statement.Condition.ArnNotLike["aws:PrincipalArn"]))) == join(",", sort([
        "arn:aws:iam::111111111111:user/example_project_dev",
        "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev",
        "arn:aws:iam::111111111111:role/example_admin"
      ]))
    ])
    error_message = "Only the project user, the plan role and the named administrator may touch terraform_plans/. Every lakehouse, job, feature and Athena principal is denied."
  }
}

run "only_the_plan_role_writes_saved_plans" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenySavedPlanWritesExceptThePlanRole" &&
      statement.Effect == "Deny" &&
      statement.Principal == "*" &&
      join(",", sort(tolist(statement.Action))) == "s3:DeleteObject,s3:DeleteObjectVersion,s3:PutObject,s3:PutObjectAcl" &&
      join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_plans/*" &&
      join(",", tolist(statement.Condition.ArnNotLike["aws:PrincipalArn"])) == "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"
    ])
    error_message = "Writes and deletes under terraform_plans/ are denied to every principal except the plan role, the project user and the administrator included."
  }
}

run "the_plan_role_can_only_save_plans" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.tls.policy).Statement :
      statement.Sid == "DenyThePlanRoleAnythingButSavingPlans" &&
      statement.Effect == "Deny" &&
      statement.Principal == "*" &&
      join(",", tolist(statement.NotAction)) == "s3:PutObject" &&
      join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-project-ci-bucket/terraform_plans/*" &&
      join(",", tolist(statement.Condition.ArnLike["aws:PrincipalArn"])) == "arn:aws:iam::111111111111:role/example_project_gh_terraform_plan_dev"
    ])
    error_message = "The plan role puts objects under terraform_plans/ and may not read, list or delete there, so one pull request cannot read another job's plan."
  }
}

# Saved plans (D18, owner answer on retention): a saved plan holds values, so current objects expire after 7 days and replaced versions after 1 day. The rule
# follows the flag of the plans prefix, and every other rule stays as it was.
run "saved_plans_expire_after_seven_days_and_replaced_versions_after_one" {
  command = plan

  variables {
    terraform_state_enabled          = true
    terraform_state_admin_principals = ["role/example_admin"]
  }

  assert {
    condition = (
      length([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_saved_plans"]) == 1 &&
      alltrue([
        for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
        rule.status == "Enabled" &&
        one(rule.filter).prefix == "terraform_plans/" &&
        one(rule.expiration).days == 7 &&
        one(rule.noncurrent_version_expiration).noncurrent_days == 1 &&
        length(rule.abort_incomplete_multipart_upload) == 0
        if rule.id == "expire_saved_plans"
      ])
    )
    error_message = "Saved plans expire 7 days after they are written and their replaced versions 1 day after, under terraform_plans/ only."
  }

  assert {
    condition = (
      toset([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule.id]) == toset([
        "abort_incomplete_uploads", "expire_replaced_lakehouse_versions", "expire_replaced_dvc_versions", "expire_ingestion_test_objects", "clear_ingestion_test_delete_markers", "expire_postgres_backups", "expire_replaced_state_versions", "expire_saved_plans"
      ])
    )
    error_message = "The saved plans rule is added to the existing rules and replaces none."
  }

  assert {
    condition = alltrue([
      for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      one(rule.filter).prefix != "terraform_plans/"
      if rule.id != "expire_saved_plans" && rule.id != "abort_incomplete_uploads"
    ])
    error_message = "No other rule may cover the saved plans prefix."
  }

  assert {
    condition = (
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : one(rule.noncurrent_version_expiration).noncurrent_days == 30 if rule.id == "expire_replaced_lakehouse_versions"]) &&
      alltrue([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : one(rule.noncurrent_version_expiration).noncurrent_days == 90 if rule.id == "expire_replaced_state_versions"])
    )
    error_message = "The lakehouse (30 days) and state (90 days) rules are unchanged."
  }
}

run "saved_plans_rule_is_off_without_the_state_flag" {
  command = plan

  assert {
    condition     = length([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_saved_plans"]) == 0
    error_message = "With the flag off the lifecycle configuration stays as it was."
  }
}

run "postgres_backups_expire_after_thirty_days_under_their_prefix_only" {
  command = plan

  assert {
    condition = (
      length([for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_postgres_backups"]) == 1
      && [for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_postgres_backups"][0].filter[0].prefix == "pg_backups/"
      && [for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_postgres_backups"][0].expiration[0].days == 30
      && [for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_postgres_backups"][0].noncurrent_version_expiration[0].noncurrent_days == 1
      && [for rule in aws_s3_bucket_lifecycle_configuration.data.rule : rule if rule.id == "expire_postgres_backups"][0].status == "Enabled"
    )
    error_message = "Postgres dumps and markers under pg_backups/ expire after 30 days and their replaced versions after 1 day; no other prefix is covered by the rule."
  }
}
