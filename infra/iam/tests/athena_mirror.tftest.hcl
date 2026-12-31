mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = { insecure_value = "ami-0123456789abcdef0" }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = { locations = ["eu-west-1a", "eu-west-1b"] }
  }

  mock_resource "aws_sns_topic" {
    defaults = { arn = "arn:aws:sns:eu-west-1:111111111111:example_project_budget_alerts_dev" }
  }

  mock_resource "aws_autoscaling_group" {
    defaults = { arn = "arn:aws:autoscaling:eu-west-1:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev" }
  }

  mock_resource "aws_iam_policy" {
    defaults = { arn = "arn:aws:iam::111111111111:policy/example_project_athena_reader_dev" }
  }

  mock_resource "aws_athena_workgroup" {
    defaults = { arn = "arn:aws:athena:eu-west-1:111111111111:workgroup/hai_mirror" }
  }
}

override_resource {
  target          = aws_security_group.athena_glue_endpoint[0]
  override_during = plan
  values          = { id = "sg-0000000000000glue0" }
}

override_resource {
  target          = aws_security_group.host
  override_during = plan
  values          = { id = "sg-0000000000000host0" }
}

override_resource {
  target          = aws_launch_template.host
  override_during = plan
  values          = { id = "lt-0123456789abcdef0", latest_version = 1 }
}

override_resource {
  target          = aws_iam_instance_profile.ecs_host
  override_during = plan
  values          = { arn = "arn:aws:iam::111111111111:instance-profile/example_project_ecs_host_dev" }
}

variables {
  aws_profile                = "example_project_dev"
  environment                = "dev"
  admin_profile              = "example_admin"
  aws_region                 = "eu-west-1"
  expected_account_id        = "111111111111"
  github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  data_bucket_name           = "example-project-ci-bucket"
  project_name               = "example_project"
  owner_ip_cidrs             = []
  want_athena_reader = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "QueryThroughTheMirrorWorkgroup"
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:StopQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:GetWorkGroup",
        ]
        Resource = ["arn:aws:athena:eu-west-1:111111111111:workgroup/hai_mirror"]
      },
      {
        Sid    = "ReadMirrorRegistrations"
        Effect = "Allow"
        Action = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
        Resource = [
          "arn:aws:glue:eu-west-1:111111111111:catalog",
          "arn:aws:glue:eu-west-1:111111111111:database/bronze",
          "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
          "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
          "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
          "arn:aws:glue:eu-west-1:111111111111:database/features",
          "arn:aws:glue:eu-west-1:111111111111:table/features/*",
          "arn:aws:glue:eu-west-1:111111111111:database/gold",
          "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
          "arn:aws:glue:eu-west-1:111111111111:database/gold_dictionary",
          "arn:aws:glue:eu-west-1:111111111111:table/gold_dictionary/*",
          "arn:aws:glue:eu-west-1:111111111111:database/silver",
          "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
          "arn:aws:glue:eu-west-1:111111111111:database/silver_dictionary",
          "arn:aws:glue:eu-west-1:111111111111:table/silver_dictionary/*",
        ]
      },
      {
        Sid    = "ReadPublishedLayerFolders"
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_dictionary/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/features/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold_dictionary/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver_dictionary/*",
        ]
      },
      {
        Sid      = "ListPublishedLayerFoldersAndResults"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = ["arn:aws:s3:::example-project-ci-bucket"]
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "lakehouse/bronze/*",
              "lakehouse/bronze_dictionary/*",
              "lakehouse/features/*",
              "lakehouse/gold/*",
              "lakehouse/gold_dictionary/*",
              "lakehouse/silver/*",
              "lakehouse/silver_dictionary/*",
              "athena/results/*",
            ]
          }
        }
      },
      {
        Sid    = "DenyPublishRunsBookkeeping"
        Effect = "Deny"
        Action = ["s3:GetObject"]
        Resource = [
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_dictionary/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/features/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold_dictionary/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver/publish_runs/*",
          "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver_dictionary/publish_runs/*",
        ]
      },
      {
        Sid      = "LocateBucket"
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation"]
        Resource = ["arn:aws:s3:::example-project-ci-bucket"]
      },
      {
        Sid      = "WriteQueryResults"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["arn:aws:s3:::example-project-ci-bucket/athena/results/*"]
      },
    ]
  }
}

run "athena_mirror_defaults_to_off" {
  command = plan

  assert {
    condition = (
      !var.athena_mirror_prepared &&
      output.athena_mirror_contract.prepared == false &&
      length(aws_glue_catalog_database.athena_mirror) == 0 &&
      length(aws_athena_workgroup.athena_mirror) == 0 &&
      length(aws_iam_role.athena_reader) == 0 &&
      length(aws_iam_role_policy.athena_reader) == 0 &&
      length(aws_iam_role_policy.athena_mirror_writer) == 0
    )
    error_message = "The Athena mirror creates no database, workgroup, policy or grant until the switch is set."
  }
}

run "prepared_mirror_has_silver_gold_and_features_databases_and_a_limited_workgroup" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
  }

  assert {
    condition = (
      toset(keys(aws_glue_catalog_database.athena_mirror)) == toset(["silver", "silver_dictionary", "gold", "gold_dictionary", "features", "bronze", "bronze_dictionary"]) &&
      aws_glue_catalog_database.athena_mirror["silver_dictionary"].name == "silver_dictionary" &&
      aws_glue_catalog_database.athena_mirror["gold_dictionary"].name == "gold_dictionary" &&
      aws_glue_catalog_database.athena_mirror["silver"].name == "silver" &&
      aws_glue_catalog_database.athena_mirror["gold"].name == "gold" &&
      aws_glue_catalog_database.athena_mirror["features"].name == "features" &&
      aws_glue_catalog_database.athena_mirror["bronze"].name == "bronze" &&
      aws_glue_catalog_database.athena_mirror["bronze_dictionary"].name == "bronze_dictionary" &&
      alltrue([for database in aws_glue_catalog_database.athena_mirror : database.tags == tomap({ Project = "example_project", Environment = "dev" })])
    )
    error_message = "One Glue database each for the bronze, silver, gold and features layers and for the dictionaries of bronze, silver and gold, named by the tracked config and tagged with only the project and environment. No qualification database exists."
  }

  assert {
    condition = (
      aws_athena_workgroup.athena_mirror[0].name == "hai_mirror" &&
      aws_athena_workgroup.athena_mirror[0].configuration[0].enforce_workgroup_configuration == true &&
      aws_athena_workgroup.athena_mirror[0].configuration[0].bytes_scanned_cutoff_per_query == 1073741824 &&
      aws_athena_workgroup.athena_mirror[0].configuration[0].result_configuration[0].output_location == "s3://example-project-ci-bucket/athena/results/" &&
      aws_athena_workgroup.athena_mirror[0].configuration[0].result_configuration[0].encryption_configuration[0].encryption_option == "SSE_S3"
    )
    error_message = "The workgroup enforces its settings, cancels a query past the configured bytes scanned and writes encrypted results under athena/results/."
  }

  assert {
    condition     = local.athena_mirror_config.workgroup.bytes_scanned_limit >= 10485760 && local.athena_mirror_config.workgroup.bytes_scanned_limit <= 10737418240
    error_message = "The limit must be at least the Athena minimum of 10 MB and at most 10 GiB."
  }
}

run "layer_writer_grants_cover_only_their_own_mirror_database" {
  command = plan
  variables {
    athena_mirror_prepared     = true
    athena_owner_user          = "example_owner"
    job_writer_layers_prepared = true
  }

  assert {
    condition     = toset(keys(aws_iam_role_policy.athena_mirror_writer)) == toset(["silver", "silver_dictionary", "gold", "gold_dictionary", "features"])
    error_message = "Without the bronze writer only the silver, gold and features writers get grants (silver and gold a second one for their dictionaries), never the qualification role or the project user."
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["silver"].role == aws_iam_role.job_write_layer_task["silver"].name &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["silver"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/silver",
        "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
      ])
    )
    error_message = "The silver writer may register tables in the silver mirror database only."
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["gold"].role == aws_iam_role.job_write_layer_task["gold"].name &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["gold"].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["gold"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/gold",
        "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
      ])
    )
    error_message = "The gold writer may read its database and read, create and update tables in it only, with no delete and no other database."
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["features"].role == aws_iam_role.job_write_layer_task["features"].name &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["features"].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["features"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/features",
        "arn:aws:glue:eu-west-1:111111111111:table/features/*",
      ])
    )
    error_message = "The features writer may read its database and read, create and update tables in it only, with no delete and no other database."
  }
}

# Owner decision of Nov 18 2026 ("add the hook for bronze"): the bronze load registers its tables at the end of a committed load, so the bronze writer role gets
# the same four mirror actions as the layer writers, on the bronze mirror database and its tables only, behind both switches. Since Nov 20 2026 it registers the
# dictionary of each table too, with a second inline policy of the same four actions on the bronze_dictionary database, so the writer reaches two databases.
run "bronze_writer_grant_covers_only_the_bronze_mirror_database" {
  command = plan
  variables {
    athena_mirror_prepared          = true
    athena_owner_user               = "example_owner"
    job_writer_layers_prepared      = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-project-ci-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-project-ci-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = toset(keys(aws_iam_role_policy.athena_mirror_writer)) == toset(["silver", "silver_dictionary", "gold", "gold_dictionary", "features", "bronze", "bronze_dictionary"])
    error_message = "The bronze writer joins the three layer writers in the mirror grant with one policy for the bronze database and one for the bronze_dictionary database, and nothing else does."
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["bronze"].role == aws_iam_role.bronze_writer[0].name &&
      aws_iam_role_policy.athena_mirror_writer["bronze"].name == "glue_mirror_registrations" &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze"].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
      ]) &&
      alltrue([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze"].policy).Statement : s.Effect == "Allow"])
    )
    error_message = "The bronze writer may read its database and read, create and update tables in it only, with no delete, no other database and no wildcard."
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["silver"].role == aws_iam_role.job_write_layer_task["silver"].name &&
      { for name, policy in aws_iam_role_policy.athena_mirror_writer : name => jsondecode(policy.policy) } == { for layer in ["bronze", "bronze_dictionary", "features", "gold", "gold_dictionary", "silver", "silver_dictionary"] : layer => {
        Version = "2012-10-17"
        Statement = [
          { Sid = "ReadMirrorDatabase", Effect = "Allow", Action = ["glue:GetDatabase"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}"] },
          { Sid = "RegisterListedTables", Effect = "Allow", Action = ["glue:GetTable", "glue:CreateTable", "glue:UpdateTable"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}", "arn:aws:glue:eu-west-1:111111111111:table/${layer}/*"] },
        ]
      } }
    )
    error_message = "The mirror grants are exactly one per listed layer, each whole: a database read and the table registrations on that layer's own database and tables: a layer writer keeps its own grant and gains no reach into the bronze mirror database."
  }

  assert {
    condition = alltrue([
      for table in keys(local.bronze_table_map.classification.loader_tables) :
      anytrue([for resource in flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze"].policy).Statement : s.Resource]) : startswith("arn:aws:glue:eu-west-1:111111111111:table/bronze/${table}", trimsuffix(resource, "*"))])
    ]) && length(keys(local.bronze_table_map.classification.loader_tables)) == 5
    error_message = "The bronze grant covers the names of the five side tables that a load commits beside the mapped tables (file_metadata, stored_copies, column_map, file_preambles and file_periods)."
  }

  assert {
    condition     = length(aws_iam_role_policy.bronze_writer) == 1
    error_message = "The bronze role keeps its one storage policy beside the mirror grant."
  }
}

# Owner decision of Nov 20 2026: the bronze load also registers the dictionary of each of its tables, in the bronze_dictionary database. The bronze writer role carries a second
# inline policy for it, under its own name so that the applied bronze policy does not change, and the grant reaches that one database and its tables only.
run "bronze_writer_dictionary_grant_covers_only_the_dictionary_mirror_database" {
  command = plan
  variables {
    athena_mirror_prepared          = true
    athena_owner_user               = "example_owner"
    job_writer_layers_prepared      = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-project-ci-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-project-ci-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].role == aws_iam_role.bronze_writer[0].name &&
      aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].name == "glue_mirror_registrations_bronze_dictionary" &&
      aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].role == aws_iam_role_policy.athena_mirror_writer["bronze"].role &&
      aws_iam_role_policy.athena_mirror_writer["bronze"].name == "glue_mirror_registrations" &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
      ]) &&
      alltrue([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].policy).Statement : s.Effect == "Allow"])
    )
    error_message = "The bronze writer may register tables in the bronze_dictionary database only for this policy: the same four actions, no delete, no other database, no wildcard, and the name differs from the bronze policy."
  }

  assert {
    condition = (
      { for name, policy in aws_iam_role_policy.athena_mirror_writer : name => jsondecode(policy.policy) } == { for layer in ["bronze", "bronze_dictionary", "features", "gold", "gold_dictionary", "silver", "silver_dictionary"] : layer => {
        Version = "2012-10-17"
        Statement = [
          { Sid = "ReadMirrorDatabase", Effect = "Allow", Action = ["glue:GetDatabase"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}"] },
          { Sid = "RegisterListedTables", Effect = "Allow", Action = ["glue:GetTable", "glue:CreateTable", "glue:UpdateTable"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}", "arn:aws:glue:eu-west-1:111111111111:table/${layer}/*"] },
        ]
      } }
    )
    error_message = "The mirror grants are exactly one per listed layer, each whole: a database read and the table registrations on that layer's own database and tables: no other writer gains reach into the dictionary database, and the applied bronze grant is unchanged."
  }

  assert {
    condition = (
      output.bronze_inline_policy_chars == (
        length(jsonencode(jsondecode(aws_iam_role_policy.bronze_writer[0].policy))) +
        length(jsonencode(jsondecode(aws_iam_role_policy.job_writer_stage["bronze"].policy))) +
        length(jsonencode(jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze"].policy))) +
        length(jsonencode(jsondecode(aws_iam_role_policy.athena_mirror_writer["bronze_dictionary"].policy)))
      ) &&
      output.bronze_inline_policy_chars <= 10240
    )
    error_message = "The size that the quota guard of the bronze role checks counts the storage policy, the bronze stage read and both Glue mirror grants, the dictionary grant included, and stays inside the 10240 character quota of one role."
  }
}

# Owner decision of Dec 16 2026 (project rule 44): the silver and gold publishes rebuild a dictionary of each table they publish and register it, so each of the two
# writer roles carries a second inline policy of the same four actions, on its own dictionary database only, and writes its own dictionary folder.
run "layer_writer_dictionary_grants_cover_only_their_own_dictionary_database" {
  command = plan
  variables {
    athena_mirror_prepared     = true
    athena_owner_user          = "example_owner"
    job_writer_layers_prepared = true
  }

  assert {
    condition = alltrue([for layer in ["silver", "gold"] :
      aws_iam_role_policy.athena_mirror_writer["${layer}_dictionary"].role == aws_iam_role.job_write_layer_task[layer].name &&
      aws_iam_role_policy.athena_mirror_writer["${layer}_dictionary"].name == "glue_mirror_registrations_${layer}_dictionary" &&
      aws_iam_role_policy.athena_mirror_writer[layer].name == "glue_mirror_registrations" &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["${layer}_dictionary"].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["${layer}_dictionary"].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/${layer}_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/${layer}_dictionary/*",
      ]) &&
      alltrue([for s in jsondecode(aws_iam_role_policy.athena_mirror_writer["${layer}_dictionary"].policy).Statement : s.Effect == "Allow"])
    ])
    error_message = "The silver and gold writers may each register tables in their own dictionary database: the same four actions, no delete, no other database, no wildcard, under a policy name beside the applied one."
  }

  assert {
    condition = (
      { for name, policy in aws_iam_role_policy.athena_mirror_writer : name => jsondecode(policy.policy) } == { for layer in ["features", "gold", "gold_dictionary", "silver", "silver_dictionary"] : layer => {
        Version = "2012-10-17"
        Statement = [
          { Sid = "ReadMirrorDatabase", Effect = "Allow", Action = ["glue:GetDatabase"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}"] },
          { Sid = "RegisterListedTables", Effect = "Allow", Action = ["glue:GetTable", "glue:CreateTable", "glue:UpdateTable"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}", "arn:aws:glue:eu-west-1:111111111111:table/${layer}/*"] },
        ]
      } }
    )
    error_message = "The mirror grants are exactly one per listed layer, each whole: a database read and the table registrations on that layer's own database and tables: no other grant reaches a dictionary database, and the applied silver and gold grants are unchanged."
  }

  assert {
    condition     = length(aws_iam_role.job_write_layer_task) == 3
    error_message = "The dictionaries add no role: they are written by the silver and gold writer roles that exist."
  }
}

run "bronze_writer_grant_needs_the_mirror_switch" {
  command = plan
  variables {
    job_writer_layers_prepared      = true
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-project-ci-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-project-ci-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = length(aws_iam_role_policy.athena_mirror_writer) == 0 && length(aws_iam_role.bronze_writer) == 1
    error_message = "With the mirror off the prepared bronze writer has no Glue grant."
  }
}

run "bronze_writer_grant_needs_the_prepared_bronze_writer" {
  command = plan
  variables {
    athena_mirror_prepared     = true
    athena_owner_user          = "example_owner"
    job_writer_layers_prepared = true
  }

  assert {
    condition = (
      { for name, policy in aws_iam_role_policy.athena_mirror_writer : name => jsondecode(policy.policy) } == { for layer in ["features", "gold", "gold_dictionary", "silver", "silver_dictionary"] : layer => {
        Version = "2012-10-17"
        Statement = [
          { Sid = "ReadMirrorDatabase", Effect = "Allow", Action = ["glue:GetDatabase"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}"] },
          { Sid = "RegisterListedTables", Effect = "Allow", Action = ["glue:GetTable", "glue:CreateTable", "glue:UpdateTable"], Resource = ["arn:aws:glue:eu-west-1:111111111111:catalog", "arn:aws:glue:eu-west-1:111111111111:database/${layer}", "arn:aws:glue:eu-west-1:111111111111:table/${layer}/*"] },
        ]
      } } && length(aws_iam_role.bronze_writer) == 0
    )
    error_message = "The mirror grants are exactly one per listed layer, each whole: a database read and the table registrations on that layer's own database and tables: with no bronze writer role the mirror creates no bronze or bronze_dictionary grant."
  }
}

run "bronze_writer_grant_stands_without_the_layer_writers" {
  command = plan
  variables {
    athena_mirror_prepared          = true
    athena_owner_user               = "example_owner"
    bronze_writer_prepared          = true
    bronze_qualification_collection = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-project-ci-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-project-ci-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition     = toset(keys(aws_iam_role_policy.athena_mirror_writer)) == toset(["bronze", "bronze_dictionary"])
    error_message = "The bronze grants follow the bronze writer switch, not the layer writer switch."
  }
}

run "reader_policy_reads_the_mirror_and_writes_only_its_results" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
  }

  assert {
    condition = (
      length(aws_iam_role.athena_reader) == 1 &&
      aws_iam_role.athena_reader[0].name == "example_project_athena_reader_dev" &&
      aws_iam_role_policy.athena_reader[0].role == aws_iam_role.athena_reader[0].name
    )
    error_message = "A prepared mirror with a named owner creates one reader role that carries the reader policy inline."
  }

  assert {
    condition = alltrue([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement :
      !anytrue([for a in s.Action : endswith(a, "*")]) && !anytrue([for r in s.Resource : r == "*"])
    ])
    error_message = "The reader policy has no wildcard action and no all-resources grant."
  }

  assert {
    condition = toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : [for a in s.Action : a if startswith(a, "glue:")]])) == toset([
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"
    ])
    error_message = "The reader may read and list Glue registrations and nothing else in Glue, so SHOW TABLES works."
  }

  assert {
    condition     = toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : [for r in s.Resource : r if startswith(r, "arn:aws:athena:")]])) == toset(["arn:aws:athena:eu-west-1:111111111111:workgroup/hai_mirror"])
    error_message = "Athena actions are limited to the mirror workgroup."
  }

  assert {
    condition = (
      toset(flatten([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : [for r in s.Resource : r if startswith(r, "arn:aws:glue:") && !endswith(r, ":catalog")]])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:database/silver",
        "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold",
        "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
        "arn:aws:glue:eu-west-1:111111111111:database/features",
        "arn:aws:glue:eu-west-1:111111111111:table/features/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/silver_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/silver_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/gold_dictionary/*",
      ])
    )
    error_message = "Glue reads reach the silver, gold, features, bronze and bronze_dictionary mirror databases and their tables, and no other database."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.athena_reader[0].policy) == var.want_athena_reader
    error_message = "The reader policy is exactly var.want_athena_reader, statement by statement: data reads reach only the seven layer folders and writes reach only the results prefix. Nothing deletes."
  }

  assert {
    condition = (
      length([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : s if s.Effect == "Deny"]) == 1 &&
      [for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : s if s.Effect == "Deny"][0].Action == ["s3:GetObject"] &&
      toset([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : s if s.Effect == "Deny"][0].Resource) == toset([
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/features/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_dictionary/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver_dictionary/publish_runs/*",
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold_dictionary/publish_runs/*",
      ])
    )
    error_message = "One explicit deny keeps the publish_runs bookkeeping table of each layer unreadable, even though its folder sits inside the layer folder."
  }
}

run "reader_policy_names_no_principal_and_no_wider_resource" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.athena_reader[0].policy) == var.want_athena_reader
    error_message = "The reader policy is exactly var.want_athena_reader, statement by statement: the reader policy is an identity policy with Allow and Deny statements only and names no principal."
  }

  assert {
    condition = toset([for r in flatten([for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : s.Resource]) : r]) == toset([
      "arn:aws:athena:eu-west-1:111111111111:workgroup/hai_mirror",
      "arn:aws:glue:eu-west-1:111111111111:catalog",
      "arn:aws:glue:eu-west-1:111111111111:database/silver",
      "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
      "arn:aws:glue:eu-west-1:111111111111:database/gold",
      "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
      "arn:aws:glue:eu-west-1:111111111111:database/features",
      "arn:aws:glue:eu-west-1:111111111111:table/features/*",
      "arn:aws:glue:eu-west-1:111111111111:database/bronze",
      "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
      "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
      "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
      "arn:aws:glue:eu-west-1:111111111111:database/silver_dictionary",
      "arn:aws:glue:eu-west-1:111111111111:table/silver_dictionary/*",
      "arn:aws:glue:eu-west-1:111111111111:database/gold_dictionary",
      "arn:aws:glue:eu-west-1:111111111111:table/gold_dictionary/*",
      "arn:aws:s3:::example-project-ci-bucket",
      "arn:aws:s3:::example-project-ci-bucket/athena/results/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/features/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_dictionary/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver_dictionary/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold_dictionary/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver_dictionary/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold_dictionary/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/silver/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/gold/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/features/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze/publish_runs/*",
      "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_dictionary/publish_runs/*",
    ])
    error_message = "The reader policy reaches exactly the mirror workgroup, the seven mirror databases, the results prefix, the bucket and the seven layer folders with their publish_runs denials."
  }
}

run "reader_access_needs_a_named_owner" {
  command = plan
  variables {
    athena_mirror_prepared = true
  }

  assert {
    condition     = var.athena_owner_user == "" && length(aws_iam_role.athena_reader) == 0 && length(aws_iam_role_policy.athena_reader) == 0
    error_message = "Until the owner names a user, no role or policy gives anyone Athena access."
  }
}

run "reader_role_trusts_only_the_owner_user" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
  }

  assert {
    condition = jsondecode(aws_iam_role.athena_reader[0].assume_role_policy) == {
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Action    = "sts:AssumeRole"
        Principal = { AWS = "arn:aws:iam::111111111111:user/example_owner" }
      }]
    }
    error_message = "The reader role trusts exactly the one user the owner names, with no service, wildcard or other account."
  }

  assert {
    condition     = aws_iam_role.athena_reader[0].max_session_duration == 3600
    error_message = "A reader session lasts one hour."
  }
}

run "reader_role_needs_the_mirror_switch" {
  command = plan
  variables {
    athena_owner_user = "example_owner"
  }

  assert {
    condition     = length(aws_iam_role.athena_reader) == 0 && length(aws_iam_role_policy.athena_reader) == 0
    error_message = "Naming a user creates nothing while the mirror is not prepared."
  }
}

run "reject_wildcard_owner_user" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "*"
  }
  expect_failures = [var.athena_owner_user]
}

run "reject_owner_user_with_a_path" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "team/example_owner"
  }
  expect_failures = [var.athena_owner_user]
}

run "reader_policy_lists_no_uploads_and_stays_small" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
  }

  assert {
    condition = alltrue([
      for path in [
        "lakehouse/gold_e2e/dim_state/data/a.parquet",
        "lakehouse/silver_e2e/hospital/data/a.parquet",
        "lakehouse/features_e2e/feature_matrix_hospital/data/a.parquet",
        "lakehouse/bronze_dictionary_e2e/cms_hospitals_dictionaries/data/a.parquet",
        "lakehouse/bronze_dictionaryx/cms_hospitals_dictionaries/data/a.parquet",
        "lakehouse/bronzer/hospital/data/a.parquet",
        "lakehouse/goldfish/dim_state/data/a.parquet",
        "bronze_objects/sha256/a",
        ] : !anytrue([
          for s in jsondecode(aws_iam_role_policy.athena_reader[0].policy).Statement : anytrue([
            for r in s.Resource : startswith("arn:aws:s3:::example-project-ci-bucket/${path}", trimsuffix(r, "*"))
          ]) if s.Effect == "Allow" && contains(s.Action, "s3:GetObject") && !contains(s.Action, "s3:PutObject")
      ])
    ])
    error_message = "Test namespaces, the qualification dictionary namespace, a folder that only starts with a layer name and the rest of the bucket are not readable. Each layer grant ends at the directory boundary."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.athena_reader[0].policy) == var.want_athena_reader
    error_message = "The reader policy is exactly var.want_athena_reader, statement by statement: listing the bucket needs a prefix limited to the results folder and the seven layer folders."
  }

  assert {
    condition     = length(replace(replace(aws_iam_role_policy.athena_reader[0].policy, " ", ""), "\n", "")) < 10240
    error_message = "The reader policy stays inside the 10240 character limit of an inline role policy."
  }
}

run "glue_endpoint_is_absent_by_default" {
  command = plan
  variables {
    job_endpoints_enabled = true
  }

  assert {
    condition     = length(aws_vpc_endpoint.athena_glue) == 0 && length(aws_security_group.athena_glue_endpoint) == 0
    error_message = "No Glue endpoint exists while the mirror is not prepared."
  }
}

run "glue_endpoint_needs_the_private_endpoints" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
    job_endpoints_enabled  = false
  }

  assert {
    condition     = length(aws_vpc_endpoint.athena_glue) == 0
    error_message = "The Glue endpoint follows the reviewed private endpoint switch."
  }
}

run "glue_endpoint_reaches_only_the_layer_writer_path" {
  command = plan
  variables {
    athena_mirror_prepared = true
    athena_owner_user      = "example_owner"
    job_endpoints_enabled  = true
  }

  assert {
    condition = (
      aws_vpc_endpoint.athena_glue[0].service_name == "com.amazonaws.eu-west-1.glue" &&
      aws_vpc_endpoint.athena_glue[0].vpc_endpoint_type == "Interface" &&
      aws_vpc_endpoint.athena_glue[0].private_dns_enabled == true &&
      aws_vpc_endpoint.athena_glue[0].security_group_ids == toset(["sg-0000000000000glue0"])
    )
    error_message = "One private Glue interface endpoint with private DNS, guarded by its own security group."
  }

  assert {
    condition     = length(aws_vpc_security_group_ingress_rule.athena_glue_from_host) == 0
    error_message = "Without the persistent catalog no group reaches the Glue endpoint: no job group exists, and the host joins only for the catalog ingestion."
  }

  assert {
    condition = (
      length(jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement) == 1 &&
      toset(flatten([for s in jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement : s.Action])) == toset(["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]) &&
      toset(flatten([for s in jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/silver",
        "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold",
        "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
        "arn:aws:glue:eu-west-1:111111111111:database/features",
        "arn:aws:glue:eu-west-1:111111111111:table/features/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/silver_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/silver_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/gold_dictionary/*",
      ])
    )
    error_message = "Without the catalog the endpoint policy allows the four mirror actions on the seven mirror databases and their tables only, nothing else of Glue."
  }

  assert {
    condition = toset(jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement[0].Condition.ArnEquals["aws:PrincipalArn"]) == toset([
      "arn:aws:iam::111111111111:role/example_project_job_write_silver_task_dev",
      "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
      "arn:aws:iam::111111111111:role/example_project_job_write_features_task_dev",
      "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
    ]) && keys(jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement[0].Condition) == ["ArnEquals"]
    error_message = "Only the bronze, silver, gold and features writer roles may use the endpoint for these actions: the dictionary layer is written by the bronze writer and names no role of its own."
  }

  assert {
    condition     = length(aws_iam_role_policy.openmetadata_glue_read) == 0 && length(aws_vpc_security_group_ingress_rule.athena_glue_from_host) == 0
    error_message = "Without a catalog no role reads the mirror for OpenMetadata and the host does not reach the endpoint."
  }
}

# Owner decision of Nov 7 2026: OpenMetadata 2.0.7 has no Iceberg connector, so its Glue connector catalogs the mirror databases (five since the bronze_dictionary layer joined on Nov 20 2026). The catalog task role
# reads the registrations and nothing else of Glue, through the endpoint, from the lakehouse job group or from the host (the metadata host task).
run "catalog_reads_the_mirror_through_the_endpoint" {
  command = plan
  variables {
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    athena_mirror_prepared           = true
    athena_owner_user                = "example_owner"
    job_endpoints_enabled            = true
    openmetadata_prepared            = true
    openmetadata_persistent_prepared = true
  }

  assert {
    condition = (
      aws_iam_role_policy.openmetadata_glue_read[0].role == aws_iam_role.openmetadata_task[0].name &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.openmetadata_glue_read[0].policy).Statement : s.Action])) ==
      toset(["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]) &&
      toset(flatten([for s in jsondecode(aws_iam_role_policy.openmetadata_glue_read[0].policy).Statement : s.Resource])) == toset([
        "arn:aws:glue:eu-west-1:111111111111:catalog",
        "arn:aws:glue:eu-west-1:111111111111:database/silver",
        "arn:aws:glue:eu-west-1:111111111111:table/silver/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold",
        "arn:aws:glue:eu-west-1:111111111111:table/gold/*",
        "arn:aws:glue:eu-west-1:111111111111:database/features",
        "arn:aws:glue:eu-west-1:111111111111:table/features/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze/*",
        "arn:aws:glue:eu-west-1:111111111111:database/bronze_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/bronze_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/silver_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/silver_dictionary/*",
        "arn:aws:glue:eu-west-1:111111111111:database/gold_dictionary",
        "arn:aws:glue:eu-west-1:111111111111:table/gold_dictionary/*",
      ]) &&
      alltrue([for s in jsondecode(aws_iam_role_policy.openmetadata_glue_read[0].policy).Statement : s.Effect == "Allow"])
    )
    error_message = "The catalog task role reads the seven mirror databases and their tables (the three dictionary databases included, owner decisions of Nov 20 and Dec 16 2026) and has no Glue write and no other database."
  }

  assert {
    condition = (
      length(jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement) == 2 &&
      toset(jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement[1].Action) == toset(["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]) &&
      jsondecode(aws_vpc_endpoint.athena_glue[0].policy).Statement[1].Condition == { ArnEquals = { "aws:PrincipalArn" = "arn:aws:iam::111111111111:role/example_project_job_openmetadata_task_dev" } }
    )
    error_message = "The endpoint lets the catalog task role read through it, and only read."
  }

  assert {
    condition = (
      aws_vpc_security_group_ingress_rule.athena_glue_from_host[0].security_group_id == "sg-0000000000000glue0" &&
      aws_vpc_security_group_ingress_rule.athena_glue_from_host[0].referenced_security_group_id == "sg-0000000000000host0" &&
      aws_vpc_security_group_ingress_rule.athena_glue_from_host[0].from_port == 443 &&
      aws_vpc_security_group_ingress_rule.athena_glue_from_host[0].to_port == 443
    )
    error_message = "With the persistent catalog the host reaches the endpoint on 443, because private DNS sends the metadata host task's Glue calls there."
  }
}

run "catalog_glue_read_needs_the_mirror" {
  command = plan
  variables {
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    openmetadata_prepared            = true
  }

  assert {
    condition     = length(aws_iam_role_policy.openmetadata_glue_read) == 0
    error_message = "No Glue read is granted while the mirror databases do not exist."
  }
}
