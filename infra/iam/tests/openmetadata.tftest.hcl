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
  aws_profile                      = "example_project_dev"
  environment                      = "dev"
  admin_profile                    = "example_admin"
  aws_region                       = "eu-west-1"
  expected_account_id              = "111111111111"
  github_oidc_subject_prefix       = "repo:example-owner@111/example-repository@222"
  data_bucket_name                 = "example-project-ci-bucket"
  project_name                     = "example_project"
  owner_ip_cidrs                   = []
  openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
}

run "default_prepares_no_catalog_role" {
  command = plan

  assert {
    condition     = !var.openmetadata_prepared
    error_message = "The catalog switch must default to false."
  }

  assert {
    condition     = length(aws_ssm_document.catalog_forward) == 0
    error_message = "The default plan must hold no catalog forward document, so the grant for it works for nothing."
  }

  assert {
    condition     = !contains(keys(output.job_roles), "openmetadata_task") && length(output.openmetadata_roles) == 0
    error_message = "The default plan must hold no catalog role."
  }
}

run "prepared_role_reads_catalog_metadata_only" {
  command = plan

  variables {
    openmetadata_prepared = true
  }

  assert {
    condition = (
      aws_iam_role.openmetadata_task[0].name == "example_project_job_openmetadata_task_dev" &&
      jsondecode(aws_iam_role.openmetadata_task[0].assume_role_policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Effect    = "Allow"
            Principal = { Service = "ecs-tasks.amazonaws.com" }
            Action    = "sts:AssumeRole"
            Condition = {
              ArnLike      = { "aws:SourceArn" = "arn:aws:ecs:eu-west-1:111111111111:*" }
              StringEquals = { "aws:SourceAccount" = "111111111111" }
            }
          },
        ]
      } &&
      contains(keys(output.openmetadata_roles), "openmetadata_task")
    )
    error_message = "The catalog role is named for the project and trusts ECS tasks only: its trust policy is exactly this one statement."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.openmetadata_task["catalog_read"].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ReadDbtArtifacts"
            Effect   = "Allow"
            Action   = "s3:GetObject"
            Resource = "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/*"
          },
          {
            Sid    = "ReadChainRecords"
            Effect = "Allow"
            Action = "s3:GetObject"
            Resource = [
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/features/*/gold_pins.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/gold/*/silver_pins.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*/silver/claim.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_runs/*/check.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/silver/*/publish/dictionary.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/gold/*/publish/dictionary.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/silver/*/layer_run.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/silver/*/silver_carry.json",
              "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code.tar.gz",
              "arn:aws:s3:::example-project-ci-bucket/raw/ingestion_units/*",
            ]
          },
          {
            Sid       = "ListDbtArtifacts"
            Effect    = "Allow"
            Action    = "s3:ListBucket"
            Resource  = "arn:aws:s3:::example-project-ci-bucket"
            Condition = { StringLike = { "s3:prefix" = ["metadata/dbt/", "metadata/dbt/*"] } }
          },
          {
            Sid       = "ListAcquisitionRecords"
            Effect    = "Allow"
            Action    = "s3:ListBucket"
            Resource  = "arn:aws:s3:::example-project-ci-bucket"
            Condition = { StringLike = { "s3:prefix" = ["raw/ingestion_units/", "raw/ingestion_units/*"] } }
          },
          {
            Sid      = "WriteLineageCheckReport"
            Effect   = "Allow"
            Action   = "s3:PutObject"
            Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/metadata_checks/lineage/*"
          },
          {
            Sid    = "NoWrites"
            Effect = "Deny"
            Action = [
              "s3:DeleteObject",
              "s3:DeleteObjectVersion",
              "s3:PutObjectAcl",
              "s3:PutObjectTagging",
              "s3:AbortMultipartUpload",
            ]
            Resource = "arn:aws:s3:::example-project-ci-bucket/*"
          },
          {
            Sid         = "NoPutOutsideLineageCheckReport"
            Effect      = "Deny"
            Action      = "s3:PutObject"
            NotResource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/metadata_checks/lineage/*"
          },
        ]
      }
    )
    error_message = "The catalog read policy is exactly this document, statement by statement. The catalog role may only get and list objects, with no version read, and put the lineage check report under lakehouse/metadata_checks/lineage/. It holds no other write and no stop, run or parameter action. The catalog role reads the dbt artifacts and eight named records and the unit completion records only: the two pin files that record a chain, the silver launch claim that names its bronze run and the code it bound, the bronze run record, the records of the data dictionaries that the chain's silver and gold runs rebuilt, the silver run's identity record and staged code archive (whose run manifest declares the silver dictionaries) and the completion records of the deployed capture root that name the raw files and their receipts. The Glue connector reads the mirror registrations, so no Iceberg metadata file or data file is readable. The catalog role lists only the dbt artifact prefix and the unit completion record folder of the deployed capture root (raw/), nothing at the bucket root and nothing under the lakehouse, and reads under the lakehouse only the eight named records. The unit completion records of raw/ are the one read of the raw area, and no raw data object is readable. The catalog role carries an explicit deny of deletes on every object and of writes outside the lineage check report folder."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.openmetadata_images[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "PullCatalogImages"
            Effect = "Allow"
            Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"]
            Resource = [
              "arn:aws:ecr:eu-west-1:111111111111:repository/example_project_openmetadata_server_dev",
              "arn:aws:ecr:eu-west-1:111111111111:repository/example_project_openmetadata_ingestion_dev",
              "arn:aws:ecr:eu-west-1:111111111111:repository/example_project_openmetadata_search_dev",
              "arn:aws:ecr:eu-west-1:111111111111:repository/example_project_openmetadata_database_dev",
            ]
          },
        ]
      } &&
      aws_iam_role_policy.openmetadata_images[0].role == aws_iam_role.job["execution"].name
    )
    error_message = "The image policy is exactly this document: the execution role may pull exactly the four catalog image repositories."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.openmetadata_parameter[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "InjectCatalogAdminPassword"
            Effect   = "Allow"
            Action   = "ssm:GetParameters"
            Resource = "arn:aws:ssm:eu-west-1:111111111111:parameter/example_project/openmetadata_admin_password"
          },
        ]
      }
    )
    error_message = "The parameter policy is exactly this document: the execution role may inject exactly the one admin password parameter."
  }

}

run "prepared_forward_document_fixes_port_and_destination" {
  command = plan

  variables {
    openmetadata_prepared = true
  }

  assert {
    condition = (
      aws_ssm_document.catalog_forward[0].name == "example_project_catalog_forward_dev" &&
      aws_ssm_document.catalog_forward[0].document_type == "Session" &&
      jsondecode(aws_ssm_document.catalog_forward[0].content).sessionType == "Port" &&
      jsondecode(aws_ssm_document.catalog_forward[0].content).properties.portNumber == "8585" &&
      !contains(keys(jsondecode(aws_ssm_document.catalog_forward[0].content).parameters), "portNumber")
    )
    error_message = "The catalog forward document fixes the destination port at 8585 and takes no port from the caller."
  }

  assert {
    condition     = can(regex("^\\^[0-9]+\\\\.[0-9]+", jsondecode(aws_ssm_document.catalog_forward[0].content).parameters.host.allowedPattern))
    error_message = "The destination host is limited by a pattern that starts with the first two octets of the platform network."
  }
}
