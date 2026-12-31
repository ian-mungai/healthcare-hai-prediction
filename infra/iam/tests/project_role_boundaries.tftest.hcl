mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }
}

variables {
  aws_region                 = "us-west-2"
  admin_profile              = "example_admin"
  aws_profile                = "example_project_dev"
  expected_account_id        = "111111111111"
  github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  project_name               = "example_project"
  environment                = "dev"
  data_bucket_name           = "example-data-bucket"

  # The five boundaries of the default inputs, whole. A run that changes an input names the statements it changes, whole, in boundary_changes.
  want_boundaries = {
    "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" = {
      Version = "2012-10-17"
      Statement = [
        {
          Sid    = "ProjectLakehouseObjects"
          Effect = "Allow"
          Action = [
            "s3:AbortMultipartUpload",
            "s3:DeleteObject",
            "s3:GetObject",
            "s3:ListMultipartUploadParts",
            "s3:PutObject",
          ]
          Resource = "arn:aws:s3:::example-data-bucket/lakehouse/*"
        },
        {
          Sid    = "ReadSourceAndRecordObjects"
          Effect = "Allow"
          Action = "s3:GetObject"
          Resource = [
            "arn:aws:s3:::example-data-bucket/raw/*",
            "arn:aws:s3:::example-data-bucket/promote/production/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/*",
          ]
        },
        {
          Sid      = "AthenaQueryResults"
          Effect   = "Allow"
          Action   = ["s3:AbortMultipartUpload", "s3:GetObject", "s3:ListMultipartUploadParts", "s3:PutObject"]
          Resource = ["arn:aws:s3:::example-data-bucket/athena/results/*"]
        },
        {
          Sid    = "CatalogDbtFileCopy"
          Effect = "Allow"
          Action = "s3:PutObject"
          Resource = [
            "arn:aws:s3:::example-data-bucket/metadata/dbt/features/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/gold/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/silver/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/catalog.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/run_results.json",
          ]
        },
        {
          Sid      = "ProjectObjectVersions"
          Effect   = "Allow"
          Action   = "s3:GetObjectVersion"
          Resource = "arn:aws:s3:::example-data-bucket/*"
        },
        {
          Sid      = "ProjectBucket"
          Effect   = "Allow"
          Action   = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketVersions"]
          Resource = "arn:aws:s3:::example-data-bucket"
        },
        {
          Sid    = "QueryProjectWorkgroup"
          Effect = "Allow"
          Action = [
            "athena:GetQueryExecution",
            "athena:GetQueryResults",
            "athena:GetWorkGroup",
            "athena:StartQueryExecution",
            "athena:StopQueryExecution",
          ]
          Resource = ["arn:aws:athena:us-west-2:111111111111:workgroup/hai_mirror"]
        },
        {
          Sid    = "ProjectCatalogTables"
          Effect = "Allow"
          Action = [
            "glue:CreateTable",
            "glue:GetDatabase",
            "glue:GetDatabases",
            "glue:GetTable",
            "glue:GetTables",
            "glue:UpdateTable",
          ]
          Resource = [
            "arn:aws:glue:us-west-2:111111111111:catalog",
            "arn:aws:glue:us-west-2:111111111111:database/bronze",
            "arn:aws:glue:us-west-2:111111111111:database/bronze_dictionary",
            "arn:aws:glue:us-west-2:111111111111:database/features",
            "arn:aws:glue:us-west-2:111111111111:database/gold",
            "arn:aws:glue:us-west-2:111111111111:database/gold_dictionary",
            "arn:aws:glue:us-west-2:111111111111:database/silver",
            "arn:aws:glue:us-west-2:111111111111:database/silver_dictionary",
            "arn:aws:glue:us-west-2:111111111111:table/bronze/*",
            "arn:aws:glue:us-west-2:111111111111:table/bronze_dictionary/*",
            "arn:aws:glue:us-west-2:111111111111:table/features/*",
            "arn:aws:glue:us-west-2:111111111111:table/gold/*",
            "arn:aws:glue:us-west-2:111111111111:table/gold_dictionary/*",
            "arn:aws:glue:us-west-2:111111111111:table/silver/*",
            "arn:aws:glue:us-west-2:111111111111:table/silver_dictionary/*",
          ]
        },
        {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
          ]
        },
        {
          Sid    = "WriteBotTokenParameters"
          Effect = "Allow"
          Action = "ssm:PutParameter"
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_bot_ingestion",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_bot_lineage",
          ]
        },
        {
          Sid       = "CreatePseudonymKeyOnce"
          Effect    = "Allow"
          Action    = "ssm:PutParameter"
          Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
          Condition = { StringEquals = { "ssm:Overwrite" = "false" } }
        },
        {
          Sid       = "TagPseudonymKeyAtCreate"
          Effect    = "Allow"
          Action    = "ssm:AddTagsToResource"
          Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/pseudonym_key_v1"]
          Condition = { StringEquals = { "aws:RequestTag/Project" = "example_project" } }
        },
        {
          Sid       = "UseTheDataKeyThroughS3"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
        },
        {
          Sid      = "DenyOrganizationsAccountAndBudgets"
          Effect   = "Deny"
          Action   = ["organizations:*", "account:*", "budgets:*"]
          Resource = "*"
        },
        {
          Sid       = "DenyAllButPassRoleOnProjectRoles"
          Effect    = "Deny"
          NotAction = "iam:PassRole"
          Resource  = "arn:aws:iam::111111111111:role/example_project_*"
        },
        {
          Sid       = "UseTheKeyThroughProjectServices"
          Effect    = "Allow"
          Action    = ["kms:GenerateDataKey*", "kms:Decrypt"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = ["sns.us-west-2.amazonaws.com"] } }
        },
        {
          Sid       = "UseTheKeyThroughParameterStore"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:Encrypt"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "ssm.us-west-2.amazonaws.com" } }
        },
        {
          Sid         = "DenyIamOutsideProjectRoles"
          Effect      = "Deny"
          Action      = "iam:*"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
        {
          Sid         = "DenyAssumeRoleOutsideProject"
          Effect      = "Deny"
          Action      = "sts:AssumeRole"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
      ]
    }
    "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary" = {
      Version = "2012-10-17"
      Statement = [
        {
          Sid    = "InjectProjectParameters"
          Effect = "Allow"
          Action = "ssm:GetParameters"
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
          ]
        },
        {
          Sid      = "PullProjectImages"
          Effect   = "Allow"
          Action   = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
          Resource = "arn:aws:ecr:us-west-2:111111111111:repository/example_project_*"
        },
        {
          Sid      = "WriteProjectLogs"
          Effect   = "Allow"
          Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
          Resource = "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*:log-stream:*"
        },
        {
          Sid    = "JoinProjectCluster"
          Effect = "Allow"
          Action = [
            "ecs:DeregisterContainerInstance",
            "ecs:RegisterContainerInstance",
            "ecs:SubmitAttachmentStateChanges",
            "ecs:SubmitContainerStateChange",
            "ecs:SubmitTaskStateChange",
          ]
          Resource = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"
        },
        {
          Sid      = "ProjectAgentSessions"
          Effect   = "Allow"
          Action   = ["ecs:Poll", "ecs:StartTelemetrySession"]
          Resource = "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*"
        },
        {
          Sid      = "ProjectHostSessionManager"
          Effect   = "Allow"
          Action   = "ssm:UpdateInstanceInformation"
          Resource = "arn:aws:ec2:us-west-2:111111111111:instance/*"
          Condition = {
            StringEquals = { "ssm:resourceTag/Name" = "example_project_host_dev", "ssm:resourceTag/Project" = "example_project" }
          }
        },
        {
          Sid    = "RegionalCallsWithoutResource"
          Effect = "Allow"
          Action = [
            "ec2:DescribeAddresses",
            "ec2:DescribeInstances",
            "ec2:DescribeNetworkInterfaces",
            "ec2:DescribeSnapshots",
            "ec2:DescribeVolumes",
            "ecr:GetAuthorizationToken",
            "ecs:DiscoverPollEndpoint",
            "ssmmessages:CreateControlChannel",
            "ssmmessages:CreateDataChannel",
            "ssmmessages:OpenControlChannel",
            "ssmmessages:OpenDataChannel",
          ]
          Resource  = "*"
          Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
        },
        {
          Sid    = "HostAttachments"
          Effect = "Allow"
          Action = ["ec2:AssociateAddress", "ec2:AttachVolume"]
          Resource = [
            "arn:aws:ec2:us-west-2:111111111111:elastic-ip/*",
            "arn:aws:ec2:us-west-2:111111111111:instance/*",
            "arn:aws:ec2:us-west-2:111111111111:network-interface/*",
          ]
          Condition = {
            StringEquals = { "aws:ResourceTag/Name" = "example_project_host_dev", "aws:ResourceTag/Project" = "example_project" }
          }
        },
        {
          Sid      = "AttachHostAddressInterface"
          Effect   = "Allow"
          Action   = "ec2:AttachNetworkInterface"
          Resource = "arn:aws:ec2:us-west-2:111111111111:network-interface/*"
          Condition = {
            StringEquals = { "aws:ResourceTag/Name" = "example_project_host_address_dev", "aws:ResourceTag/Project" = "example_project" }
          }
        },
        {
          Sid      = "AttachInterfaceToProjectHost"
          Effect   = "Allow"
          Action   = "ec2:AttachNetworkInterface"
          Resource = "arn:aws:ec2:us-west-2:111111111111:instance/*"
          Condition = {
            StringEquals = { "aws:ResourceTag/Name" = "example_project_host_dev", "aws:ResourceTag/Project" = "example_project" }
          }
        },
        {
          Sid      = "AttachAndSnapshotDataVolume"
          Effect   = "Allow"
          Action   = ["ec2:AttachVolume", "ec2:CreateSnapshot"]
          Resource = "arn:aws:ec2:us-west-2:111111111111:volume/*"
          Condition = {
            StringEquals = { "aws:ResourceTag/Name" = "example_project_host_data_dev", "aws:ResourceTag/Project" = "example_project" }
          }
        },
        {
          Sid      = "AttachScratchVolume"
          Effect   = "Allow"
          Action   = "ec2:AttachVolume"
          Resource = "arn:aws:ec2:us-west-2:111111111111:volume/*"
          Condition = {
            StringEquals = { "aws:ResourceTag/Name" = "example_project_host_scratch_dev", "aws:ResourceTag/Project" = "example_project" }
          }
        },
        {
          Sid       = "CreateProjectSnapshots"
          Effect    = "Allow"
          Action    = "ec2:CreateSnapshot"
          Resource  = "arn:aws:ec2:us-west-2::snapshot/*"
          Condition = { StringEquals = { "aws:RequestTag/Project" = "example_project" } }
        },
        {
          Sid       = "TagSnapshotsWhenCreated"
          Effect    = "Allow"
          Action    = "ec2:CreateTags"
          Resource  = "arn:aws:ec2:us-west-2::snapshot/*"
          Condition = { StringEquals = { "ec2:CreateAction" = "CreateSnapshot" } }
        },
        {
          Sid      = "DeleteScheduledSnapshots"
          Effect   = "Allow"
          Action   = "ec2:DeleteSnapshot"
          Resource = "arn:aws:ec2:us-west-2::snapshot/*"
          Condition = {
            StringEquals = {
              "aws:ResourceTag/Name"                            = "example_project_host_data_dev"
              "aws:ResourceTag/Project"                         = "example_project"
              "aws:ResourceTag/aws:dlm:lifecycle-schedule-name" = "daily"
            }
          }
        },
        {
          Sid       = "UseTheDataKeyThroughS3"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
        },
        {
          Sid      = "DenyIamOrganizationsAccountAndBudgets"
          Effect   = "Deny"
          Action   = ["iam:*", "organizations:*", "account:*", "budgets:*"]
          Resource = "*"
        },
        {
          Sid       = "UseTheKeyThroughProjectServices"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKeyWithoutPlaintext", "kms:ReEncrypt*"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = ["ec2.us-west-2.amazonaws.com"] } }
        },
        {
          Sid      = "GrantForHostVolumes"
          Effect   = "Allow"
          Action   = ["kms:CreateGrant"]
          Resource = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = {
            StringEquals = { "kms:ViaService" = ["ec2.us-west-2.amazonaws.com"] }
            Bool         = { "kms:GrantIsForAWSResource" = "true" }
          }
        },
        {
          Sid         = "DenyAssumeRoleOutsideProject"
          Effect      = "Deny"
          Action      = "sts:AssumeRole"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
      ]
    }
    "arn:aws:iam::111111111111:policy/example_project_dev_ingest_boundary" = {
      Version = "2012-10-17"
      Statement = [
        {
          Sid      = "ProjectRawObjects"
          Effect   = "Allow"
          Action   = ["s3:GetObject", "s3:GetObjectVersion"]
          Resource = ["arn:aws:s3:::example-data-bucket/raw/*", "arn:aws:s3:::example-data-bucket/ingestion_test/*"]
        },
        {
          Sid       = "CreateRawObjectsOnce"
          Effect    = "Allow"
          Action    = "s3:PutObject"
          Resource  = ["arn:aws:s3:::example-data-bucket/raw/*", "arn:aws:s3:::example-data-bucket/ingestion_test/*"]
          Condition = { Null = { "s3:if-none-match" = "false" } }
        },
        {
          Sid      = "ReadStoredPayloadVersions"
          Effect   = "Allow"
          Action   = "s3:GetObjectVersion"
          Resource = "arn:aws:s3:::example-data-bucket/*"
        },
        {
          Sid      = "ReadStagedRunInputs"
          Effect   = "Allow"
          Action   = "s3:GetObject"
          Resource = "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*"
        },
        {
          Sid      = "ProjectBucket"
          Effect   = "Allow"
          Action   = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketVersions"]
          Resource = "arn:aws:s3:::example-data-bucket"
        },
        {
          Sid       = "UseTheDataKeyThroughS3"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
        },
        {
          Sid      = "DenyIamOrganizationsAccountAndBudgets"
          Effect   = "Deny"
          Action   = ["iam:*", "organizations:*", "account:*", "budgets:*"]
          Resource = "*"
        },
        {
          Sid         = "DenyAssumeRoleOutsideProject"
          Effect      = "Deny"
          Action      = "sts:AssumeRole"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
      ]
    }
    "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary" = {
      Version = "2012-10-17"
      Statement = [
        {
          Sid       = "RunProjectTaskDefinitions"
          Effect    = "Allow"
          Action    = "ecs:RunTask"
          Resource  = "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_*"
          Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" } }
        },
        {
          Sid      = "ManageProjectClusterTasks"
          Effect   = "Allow"
          Action   = ["ecs:DescribeTasks", "ecs:StopTask", "ecs:TagResource"]
          Resource = "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*"
        },
        {
          Sid      = "DescribeProjectContainerInstances"
          Effect   = "Allow"
          Action   = "ecs:DescribeContainerInstances"
          Resource = "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*"
        },
        {
          Sid       = "ListProjectCluster"
          Effect    = "Allow"
          Action    = ["ecs:ListContainerInstances", "ecs:ListTasks"]
          Resource  = "*"
          Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" } }
        },
        {
          Sid      = "ListProjectClusterInstances"
          Effect   = "Allow"
          Action   = "ecs:ListContainerInstances"
          Resource = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"
        },
        {
          Sid       = "DescribeTaskDefinitionsAndHostGroup"
          Effect    = "Allow"
          Action    = ["autoscaling:DescribeAutoScalingGroups", "ecs:DescribeTaskDefinition"]
          Resource  = "*"
          Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
        },
        {
          Sid       = "PassProjectRolesToTasks"
          Effect    = "Allow"
          Action    = "iam:PassRole"
          Resource  = "arn:aws:iam::111111111111:role/example_project_*"
          Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
        },
        {
          Sid      = "ReadProjectJobLogs"
          Effect   = "Allow"
          Action   = "logs:GetLogEvents"
          Resource = "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*:log-stream:*"
        },
        {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:DeleteParameter", "ssm:GetParameter", "ssm:PutParameter"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
          ]
        },
        {
          Sid    = "ProjectLakehouseRecords"
          Effect = "Allow"
          Action = ["s3:GetObject", "s3:PutObject"]
          Resource = [
            "arn:aws:s3:::example-data-bucket/lakehouse/*",
            "arn:aws:s3:::example-data-bucket/lakehouse/launch_records/*",
          ]
        },
        {
          Sid    = "ReadLaunchRecords"
          Effect = "Allow"
          Action = "s3:GetObject"
          Resource = [
            "arn:aws:s3:::example-data-bucket/drift/*",
            "arn:aws:s3:::example-data-bucket/research/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/features/*/table_inputs.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/gold/*/table_inputs.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/silver/*/table_inputs.json",
          ]
        },
        {
          Sid      = "DeleteCatalogSetupRecords"
          Effect   = "Allow"
          Action   = "s3:DeleteObject"
          Resource = "arn:aws:s3:::example-data-bucket/lakehouse/catalog_setup/*"
        },
        {
          Sid      = "ProjectBucketList"
          Effect   = "Allow"
          Action   = ["s3:ListBucket", "s3:ListBucketVersions"]
          Resource = "arn:aws:s3:::example-data-bucket"
        },
        {
          Sid       = "UseTheDataKeyThroughS3"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
        },
        {
          Sid      = "DenyOrganizationsAccountAndBudgets"
          Effect   = "Deny"
          Action   = ["organizations:*", "account:*", "budgets:*"]
          Resource = "*"
        },
        {
          Sid       = "DenyAllButPassRoleOnProjectRoles"
          Effect    = "Deny"
          NotAction = "iam:PassRole"
          Resource  = "arn:aws:iam::111111111111:role/example_project_*"
        },
        {
          Sid       = "UseTheKeyThroughProjectServices"
          Effect    = "Allow"
          Action    = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = ["logs.us-west-2.amazonaws.com", "ssm.us-west-2.amazonaws.com"] } }
        },
        {
          Sid         = "DenyIamOutsideProjectRoles"
          Effect      = "Deny"
          Action      = "iam:*"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
        {
          Sid         = "DenyAssumeRoleOutsideProject"
          Effect      = "Deny"
          Action      = "sts:AssumeRole"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
      ]
    }
    "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary" = {
      Version = "2012-10-17"
      Statement = [
        {
          Sid    = "ProjectLakehouseObjects"
          Effect = "Allow"
          Action = [
            "s3:AbortMultipartUpload",
            "s3:DeleteObject",
            "s3:GetObject",
            "s3:ListMultipartUploadParts",
            "s3:PutObject",
          ]
          Resource = "arn:aws:s3:::example-data-bucket/lakehouse/*"
        },
        {
          Sid    = "ProjectRecordObjectsRead"
          Effect = "Allow"
          Action = "s3:GetObject"
          Resource = [
            "arn:aws:s3:::example-data-bucket/dvc/*",
            "arn:aws:s3:::example-data-bucket/mlflow/*",
            "arn:aws:s3:::example-data-bucket/drift/*",
            "arn:aws:s3:::example-data-bucket/drift_demo/*",
            "arn:aws:s3:::example-data-bucket/research/*",
            "arn:aws:s3:::example-data-bucket/promote/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/*",
            "arn:aws:s3:::example-data-bucket/raw/*",
            "arn:aws:s3:::example-data-bucket/pg_backups/*",
            "arn:aws:s3:::example-data-bucket/prometheus/blocks/*",
          ]
        },
        {
          Sid    = "ProjectRecordObjectsWrite"
          Effect = "Allow"
          Action = ["s3:AbortMultipartUpload", "s3:ListMultipartUploadParts", "s3:PutObject"]
          Resource = [
            "arn:aws:s3:::example-data-bucket/dvc/*",
            "arn:aws:s3:::example-data-bucket/mlflow/*",
            "arn:aws:s3:::example-data-bucket/drift/*",
          ]
        },
        {
          Sid    = "ProjectRecordObjectsCreateOnce"
          Effect = "Allow"
          Action = "s3:PutObject"
          Resource = [
            "arn:aws:s3:::example-data-bucket/promote/*",
            "arn:aws:s3:::example-data-bucket/research/*",
            "arn:aws:s3:::example-data-bucket/drift_demo/*",
            "arn:aws:s3:::example-data-bucket/pg_backups/*",
            "arn:aws:s3:::example-data-bucket/prometheus/blocks/*",
          ]
          Condition = { Null = { "s3:if-none-match" = "false" } }
        },
        {
          Sid      = "ProjectObjectVersions"
          Effect   = "Allow"
          Action   = "s3:GetObjectVersion"
          Resource = "arn:aws:s3:::example-data-bucket/*"
        },
        {
          Sid      = "ProjectBucket"
          Effect   = "Allow"
          Action   = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketVersions"]
          Resource = "arn:aws:s3:::example-data-bucket"
        },
        {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
          ]
        },
        {
          Sid       = "ListProjectClusterState"
          Effect    = "Allow"
          Action    = ["ecs:ListServices", "ecs:ListTasks"]
          Resource  = "*"
          Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" } }
        },
        {
          Sid      = "ListProjectClusterInstances"
          Effect   = "Allow"
          Action   = "ecs:ListContainerInstances"
          Resource = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"
        },
        {
          Sid    = "DescribeProjectClusterState"
          Effect = "Allow"
          Action = ["ecs:DescribeContainerInstances", "ecs:DescribeServices", "ecs:DescribeTasks"]
          Resource = [
            "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*",
            "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/*",
            "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
          ]
          Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" } }
        },
        {
          Sid       = "EcrToken"
          Effect    = "Allow"
          Action    = "ecr:GetAuthorizationToken"
          Resource  = "*"
          Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
        },
        {
          Sid      = "PullProjectImages"
          Effect   = "Allow"
          Action   = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
          Resource = "arn:aws:ecr:us-west-2:111111111111:repository/example_project_*"
        },
        {
          Sid      = "WriteProjectLogs"
          Effect   = "Allow"
          Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
          Resource = "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*:log-stream:*"
        },
        {
          Sid       = "UseTheDataKeyThroughS3"
          Effect    = "Allow"
          Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
        },
        {
          Sid      = "DenyIamOrganizationsAccountAndBudgets"
          Effect   = "Deny"
          Action   = ["iam:*", "organizations:*", "account:*", "budgets:*"]
          Resource = "*"
        },
        {
          Sid       = "UseTheKey"
          Effect    = "Allow"
          Action    = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
          Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
          Condition = { StringEquals = { "kms:ViaService" = ["logs.us-west-2.amazonaws.com", "sns.us-west-2.amazonaws.com", "ssm.us-west-2.amazonaws.com"] } }
        },
        {
          Sid         = "DenyAssumeRoleOutsideProject"
          Effect      = "Deny"
          Action      = "sts:AssumeRole"
          NotResource = "arn:aws:iam::111111111111:role/example_project_*"
        },
      ]
    }
  }
}

# Every project role carries the exact boundary of its role family, created by the administrator from infra/iam/boundary/. The delivery roles of
# github_oidc.tf have their own test. The helper module tests/boundary_requests decides every grant of every role policy, by action, resource and
# conditions, against the boundary the role carries, and a set of representative requests that each boundary must allow or refuse.
run "default_roles" {
  command = plan

  assert {
    condition = output.project_role_boundaries == {
      "example_project_control_plane_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_ecs_host_dev"               = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_job_execution_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_try_writer_dev"         = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_polaris_task_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_snapshots_dev"              = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_task_execution_dev"         = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_reader" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_writer" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
    }
    error_message = "Each default project role carries exactly the boundary of its family: ${jsonencode(output.project_role_boundaries)}"
  }

  # tests/fixtures/iam_role_families.json is what scripts/infrastructure/policy_cases.py reads as the family of each role: the plan holds it to Terraform's own map.
  assert {
    condition     = output.project_role_family == jsondecode(file("../../tests/fixtures/iam_role_families.json"))
    error_message = "tests/fixtures/iam_role_families.json differs from project_role_family: ${jsonencode(output.project_role_family)}"
  }

  # No input sits in the project's own parameter folder here, so the folder comes from the project name alone, as it does in the render of the administrator.
  assert {
    condition = toset(flatten([
      for statement in jsondecode(output.project_boundary_policies["arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"]).Statement :
      flatten([statement.Resource]) if try(statement.Sid, "") == "ReadProjectParameters"
      ])) == toset([
      "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
      "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
    ])
    error_message = "The role boundary reads the parameters of the project's folder and of the folder of the parameter names: ${jsonencode(output.project_boundary_policies)}"
  }

  # With no alerts topic and no publisher keys, no statement keeps an empty resource list and no boundary names a topic or an API key.
  assert {
    condition = alltrue([
      for arn, text in output.project_boundary_policies : alltrue([for statement in jsondecode(text).Statement : try(length(flatten([statement.Resource])) > 0, true)])
    ]) && toset(keys(output.project_boundary_policies)) == toset(keys(var.want_boundaries)) && alltrue([for arn, text in output.project_boundary_policies : jsondecode(text) == var.want_boundaries[arn]])
    error_message = "A boundary keeps a statement for an input that is not set: ${jsonencode(output.project_boundary_policies)}"
  }
}

# The publisher keys are named in the ingest boundary only while the grant exists: the three ARNs are an input, and the switch is off.
run "publisher_keys_off" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = false
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  assert {
    condition = (
      length(aws_iam_role_policy.job_publisher_keys) == 0 &&
      toset(keys(output.project_boundary_policies)) == toset(keys(var.want_boundaries)) && alltrue([for arn, text in output.project_boundary_policies : jsondecode(text) == var.want_boundaries[arn]])
    )
    error_message = "The ingest boundary names no key while the publisher may read none: ${jsonencode(output.project_boundary_policies)}"
  }
}

run "default_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.default_roles.project_boundary_policies
    role_policies   = run.default_roles.project_role_policies
    role_boundaries = run.default_roles.project_role_boundaries
    requests        = []
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A default role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }
}

run "prepared_roles" {
  command = plan

  variables {
    job_endpoints_enabled       = true
    airflow_launch_prepared     = true
    athena_mirror_prepared      = true
    bronze_writer_prepared      = true
    drift_prepared              = true
    job_writer_e2e_prepared     = true
    job_writer_layers_prepared  = true
    model_api_prepared          = true
    evidently_ui_prepared       = true
    host_catalog_setup_prepared = true
    host_code_fetch_prepared    = true
    prometheus_history_prepared = true
    publisher_job_enabled       = true
    publisher_keys_enabled      = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
    restore_after_teardown_prepared  = true
    openmetadata_prepared            = true
    openmetadata_persistent_prepared = true
    serve_prepared                   = true
    training_prepared                = true
    owner_ip_cidrs                   = ["192.0.2.10/32"]
    host_ingress_ports               = [8443]
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    model_api_registry_key           = "lakehouse/feast/registry.pb"
    model_api_manifest_prefix        = "serving/deployments"
    athena_owner_user                = "example_owner"
    bronze_qualification_collection  = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }
  assert {
    condition = output.project_role_boundaries == {
      "example_project_airflow_launch_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary"
      "example_project_athena_reader_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_control_plane_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_ecs_host_dev"                = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_evidently_ui_task_dev"       = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_host_catalog_setup_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary"
      "example_project_host_code_fetch_task_dev"    = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_drift_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_execution_dev"           = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_openmetadata_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_publisher_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_ingest_boundary"
      "example_project_job_serve_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_train_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_try_writer_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_write_bronze_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_e2e_task_dev"      = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_job_write_features_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_gold_task_dev"     = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_job_write_silver_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_mlflow_task_dev"             = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_mlflow_user_task_dev"        = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_model_api_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_openmetadata_host_task_dev"  = "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary"
      "example_project_polaris_task_dev"            = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_postgres_backup_task_dev"    = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_postgres_restore_task_dev"   = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_prometheus_history_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_prometheus_restore_task_dev" = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_serving_execution_dev"       = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_snapshots_dev"               = "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary"
      "example_project_streamlit_task_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "example_project_task_execution_dev"          = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_reader"  = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
      "healthcare_hai_prediction_lakehouse_writer"  = "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary"
    }
    error_message = "Each prepared project role carries exactly the boundary of its family: ${jsonencode(output.project_role_boundaries)}"
  }

  assert {
    condition     = length(output.project_boundary_size) == 5 && alltrue([for size in values(output.project_boundary_size) : size <= 6144])
    error_message = "Each family boundary fits the 6,144 characters IAM allows for one managed policy: ${jsonencode(output.project_boundary_size)}"
  }
}

# The size bound holds in every environment that the stack supports: a boundary renders the environment into each policy name, so it is longest in prod.
run "boundary_sizes_in_production" {
  command = plan

  variables {
    environment = "prod"
    aws_profile = "example_project_prod"
  }

  assert {
    condition     = length(output.project_boundary_size) == 5 && alltrue([for size in values(output.project_boundary_size) : size <= 6144])
    error_message = "Each family boundary fits the 6,144 characters IAM allows for one managed policy in production: ${jsonencode(output.project_boundary_size)}"
  }
}

run "prepared_role_grants_and_requests" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.prepared_roles.project_boundary_policies
    role_policies   = run.prepared_roles.project_role_policies
    role_boundaries = run.prepared_roles.project_role_boundaries
    requests = [
      {
        label    = "training writes a DVC object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = true
      },
      {
        label    = "training reads a DVC object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = true
      },
      {
        label    = "training creates a promotion receipt once"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = { "s3:if-none-match" = ["*"] }
        allowed  = true
      },
      {
        label    = "training overwrites a promotion receipt"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training reads a promotion receipt"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/promote/m1/receipt.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "MLflow stores an artifact"
        role     = "example_project_mlflow_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/mlflow/1/artifacts/model.pkl"
        context  = {}
        allowed  = true
      },
      {
        label    = "drift creates a drift record"
        role     = "example_project_job_drift_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/drift/m1/record.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "drift deletes a drift record"
        role     = "example_project_job_drift_task_dev"
        action   = "s3:DeleteObject"
        resource = "arn:aws:s3:::example-data-bucket/drift/m1/record.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "serving writes a deployment record"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/m1.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "serving deletes a deployment record"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:DeleteObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/m1.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "OpenMetadata reads a dbt artifact"
        role     = "example_project_job_openmetadata_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "OpenMetadata writes a dbt file of no layer"
        role     = "example_project_job_openmetadata_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/other/manifest.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training writes a lakehouse object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/lakehouse/silver/x.parquet"
        context  = {}
        allowed  = true
      },
      {
        label    = "training reads a source object"
        role     = "example_project_job_train_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/cms/hospitals/original.csv"
        context  = {}
        allowed  = false
      },
      {
        label    = "training writes outside every granted prefix"
        role     = "example_project_job_train_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/other/x.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "training changes a project role policy"
        role     = "example_project_job_train_task_dev"
        action   = "iam:PutRolePolicy"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "training assumes a role outside the project"
        role     = "example_project_job_train_task_dev"
        action   = "sts:AssumeRole"
        resource = "arn:aws:iam::111111111111:role/administrator"
        context  = {}
        allowed  = false
      },
      {
        label    = "launch passes a project role to ECS tasks"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = { "iam:PassedToService" = ["ecs-tasks.amazonaws.com"] }
        allowed  = true
      },
      {
        label    = "launch passes a project role to another service"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = { "iam:PassedToService" = ["lambda.amazonaws.com"] }
        allowed  = false
      },
      {
        label    = "launch passes a role outside the project"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:PassRole"
        resource = "arn:aws:iam::111111111111:role/administrator"
        context  = { "iam:PassedToService" = ["ecs-tasks.amazonaws.com"] }
        allowed  = false
      },
      {
        label    = "launch changes the trust of a project role"
        role     = "example_project_airflow_launch_task_dev"
        action   = "iam:UpdateAssumeRolePolicy"
        resource = "arn:aws:iam::111111111111:role/example_project_job_train_task_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "launch runs a project task on the project cluster"
        role     = "example_project_airflow_launch_task_dev"
        action   = "ecs:RunTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_job_train:3"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = true
      },
      {
        label    = "launch runs a project task on another cluster"
        role     = "example_project_airflow_launch_task_dev"
        action   = "ecs:RunTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_job_train:3"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "launch reads a dbt artifact"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the gold writer stores an Athena result"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/athena/results/q1.csv"
        context  = {}
        allowed  = true
      },
      {
        label    = "the gold writer writes a DVC object"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/dvc/files/md5/0a/1b2c"
        context  = {}
        allowed  = false
      },
      {
        label    = "the publisher reads one of its three API keys"
        role     = "example_project_job_publisher_task_dev"
        action   = "secretsmanager:GetSecretValue"
        resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-AbCdEf"
        context  = {}
        allowed  = true
      },
      {
        label    = "the publisher reads the Jev key"
        role     = "example_project_job_publisher_task_dev"
        action   = "secretsmanager:GetSecretValue"
        resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:jev_api_key-AbCdEf"
        context  = {}
        allowed  = false
      },
      {
        label    = "the Athena reader reads a source object"
        role     = "example_project_athena_reader_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/cms/hospitals/original.csv"
        context  = {}
        allowed  = false
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A prepared role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a representative request wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# Every input that plans a role policy beyond the prepared_roles run is on here: the layer run grants, the features image grants, the model API prediction
# writes, the monitoring grant, the alerts topic (the notices, the Grafana alerts and the host state reads) and the raw source root. The other flags of the stack plan no role policy (the Marquez port opens security group rules, the fence requests attach
# nothing, github_oidc_enabled creates the delivery roles that have their own test). The launch role names every family it may start, because the staged
# request and bronze record policies are planned only for some of them. The other list and map variables plan no role policy: the
# defaults of openmetadata_bot_token_names already name all three callers, and github_oidc_deploy_services, host_task_ports, host_ingress_ports,
# owner_ip_cidrs and budget_alert_percentages change only delivery roles, security group rules or budget alerts. The features writer's Feast policy,
# the gold writer's dbt copy and the four family policies are planned only here, so every grant of every project role must sit inside the boundary of its family.
run "every_grant_roles" {
  command = plan

  variables {
    job_endpoints_enabled       = true
    airflow_launch_prepared     = true
    airflow_launch_families     = ["bronze", "bronze_stage", "drift", "features", "gold", "metadata", "promote", "publisher", "serve", "silver", "source_objects", "train"]
    alerts_topic_arn            = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    source_raw_root_enabled     = true
    athena_mirror_prepared      = true
    bronze_writer_prepared      = true
    drift_prepared              = true
    job_writer_e2e_prepared     = true
    job_writer_layers_prepared  = true
    job_layer_runs_prepared     = true
    airflow_lineage_prepared    = true
    job_lineage_prepared        = true
    job_features_image_prepared = true
    model_api_prepared          = true
    model_api_prediction_writes = true
    monitoring_enabled          = true
    evidently_ui_prepared       = true
    host_catalog_setup_prepared = true
    host_code_fetch_prepared    = true
    prometheus_history_prepared = true
    publisher_job_enabled       = true
    publisher_keys_enabled      = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
    restore_after_teardown_prepared  = true
    openmetadata_prepared            = true
    openmetadata_persistent_prepared = true
    serve_prepared                   = true
    training_prepared                = true
    owner_ip_cidrs                   = ["192.0.2.10/32"]
    host_ingress_ports               = [8443]
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
    openmetadata_admin_password_name = "/example_project/openmetadata_admin_password"
    model_api_registry_key           = "lakehouse/feast/registry.pb"
    model_api_manifest_prefix        = "serving/deployments"
    athena_owner_user                = "example_owner"
    bronze_qualification_collection  = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
  }

  assert {
    condition = (
      length(aws_iam_role_policy.job_writer_features_feast) == 1 &&
      length([for policy in output.project_role_policies : policy if policy.role == "example_project_airflow_launch_task_dev" && jsondecode(policy.policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "ReadLayerRunLineageRecords"
            Effect = "Allow"
            Action = "s3:GetObject"
            Resource = [
              "arn:aws:s3:::example-data-bucket/metadata/dbt/silver/*/table_inputs.json",
              "arn:aws:s3:::example-data-bucket/metadata/dbt/gold/*/table_inputs.json",
              "arn:aws:s3:::example-data-bucket/metadata/dbt/features/*/table_inputs.json",
            ]
          },
          {
            Sid      = "ListResearchRecordNames"
            Effect   = "Allow"
            Action   = "s3:ListBucket"
            Resource = "arn:aws:s3:::example-data-bucket"
            Condition = {
              StringLike = {
                "s3:prefix" = flatten([
                  for kind in ["research", "canary", "notice", "notice_final"] :
                  [for run in ["research_????????", "research_????????_?", "research_????????_??"] : "research/${run}/${kind}_HAI_?.json"]
                ])
              }
            }
          },
        ]
      }]) == 1 &&
      length(aws_iam_role_policy.job_writer_layer_upload) == 2 &&
      length(aws_iam_role_policy.model_api_prediction_writes) == 1 &&
      length(aws_iam_role_policy.task_execution_monitoring) == 1 &&
      length(aws_iam_role_policy.host_state_read) == 1 &&
      toset(keys(aws_iam_policy.bronze_writer)) == toset(["owner_notice", "pseudonym_key", "run_record_writes", "run_records_read", "source_lists", "source_objects_raw", "source_objects_root"]) &&
      output.project_role_boundaries["example_project_job_write_features_task_dev"] == "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" &&
      output.project_role_boundaries["example_project_job_write_gold_task_dev"] == "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" &&
      length([for policy in output.project_role_policies : policy if policy.role == "example_project_job_write_features_task_dev" && jsondecode(policy.policy) == {
        Version = "2012-10-17"
        Statement = [
          { Sid = "FeastRegistryObject", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = ["arn:aws:s3:::example-data-bucket/lakehouse/feast/registry.pb"] },
          { Sid = "RedisPasswordParameter", Effect = "Allow", Action = ["ssm:GetParameter"], Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"] },
          { Sid = "ReadProductionRecords", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::example-data-bucket/promote/production/*"] },
          { Sid = "ListProductionRecords", Effect = "Allow", Action = ["s3:ListBucket"], Resource = "arn:aws:s3:::example-data-bucket", Condition = { StringLike = { "s3:prefix" = ["promote/production/*"] } } },
          { Sid = "ListPromotionLeases", Effect = "Allow", Action = ["s3:ListBucket"], Resource = "arn:aws:s3:::example-data-bucket", Condition = { StringLike = { "s3:prefix" = ["promote/models/*/"] } } },
          {
            Sid    = "ReadFeaturesRunRecords"
            Effect = "Allow"
            Action = ["s3:GetObject"]
            Resource = [
              "arn:aws:s3:::example-data-bucket/lakehouse/layer_runs/features/*/online_hold.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/layer_runs/features/*/online_release.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/layer_runs/features/*/feast_materialize.json",
              "arn:aws:s3:::example-data-bucket/lakehouse/layer_runs/features/*/feast_apply.json",
            ]
          },
          {
            Sid      = "ListFeaturesRunRecords"
            Effect   = "Allow"
            Action   = ["s3:ListBucket"]
            Resource = "arn:aws:s3:::example-data-bucket"
            Condition = {
              StringLike = {
                "s3:prefix" = [
                  "lakehouse/layer_runs/features/*/online_hold.json",
                  "lakehouse/layer_runs/features/*/online_release.json",
                  "lakehouse/layer_runs/features/*/feast_materialize.json",
                ]
              }
            }
          },
        ]
      }]) == 1 &&
      length([for policy in output.project_role_policies : policy if policy.role == "example_project_job_write_gold_task_dev" && jsondecode(policy.policy) == {
        Version = "2012-10-17"
        Statement = [{
          Sid    = "LayerRunObjects"
          Effect = "Allow"
          Action = ["s3:PutObject"]
          Resource = [
            "arn:aws:s3:::example-data-bucket/lakehouse/layer_runs/gold/*",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/catalog.json",
            "arn:aws:s3:::example-data-bucket/metadata/dbt/run_results.json",
          ]
        }]
      }]) == 1
    )
    error_message = "The extra grants are planned: the features Feast policy, the gold and features run uploads, the prediction writes and the monitoring grant: ${jsonencode(output.project_role_boundaries)}"
  }

  # The four policies that the family lists gate: the staged requests and the bronze record of the launch role, and the bronze and serving requests of the
  # broker. Read the names of the count resources, not their ids.
  assert {
    condition = (
      length(aws_iam_role_policy.airflow_launch_requests) == 1 &&
      length(aws_iam_role_policy.airflow_launch_bronze_record) == 1 &&
      aws_iam_role_policy.airflow_launch_requests[0].name == "airflow_launch_requests" &&
      aws_iam_role_policy.airflow_launch_bronze_record[0].name == "airflow_launch_bronze_record" &&
      length([for policy in output.project_role_policies : policy if policy.role == "example_project_airflow_launch_task_dev" && jsondecode(policy.policy) == {
        Version   = "2012-10-17"
        Statement = [{ Sid = "ReadBronzeRunRecords", Effect = "Allow", Action = "s3:GetObject", Resource = "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/*/check.json" }]
      }]) == 1
    )
    error_message = "The family policies are not all planned: the launch role's staged requests and bronze record and the broker's bronze and serving requests: ${jsonencode(output.project_role_boundaries)}"
  }
}

run "every_grant_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.every_grant_roles.project_boundary_policies
    role_policies   = run.every_grant_roles.project_role_policies
    role_boundaries = run.every_grant_roles.project_role_boundaries
    requests = [
      {
        label    = "the Airflow launch role reads the silver lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/silver/silver_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the Airflow launch role reads the gold lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/gold/gold_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the Airflow launch role reads the features lineage record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/features/features_abcdef01/table_inputs.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer reads the Redis password with GetParameters"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer reads the Redis password with GetParameter"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = true
      },
      {
        label    = "the features writer writes the Redis password"
        role     = "example_project_job_write_features_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/redis_password"
        context  = {}
        allowed  = false
      },
      {
        label    = "the gold writer copies the fixed dbt manifest for the catalog task"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/dbt/manifest.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "the gold writer cannot write another metadata folder"
        role     = "example_project_job_write_gold_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/metadata/other/file.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the host state exporter lists the services of the project cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:ListServices"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = true
      },
      {
        label    = "the host state exporter lists the services of another cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:ListServices"
        resource = "*"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "the host state exporter describes a task of another cluster"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:DescribeTasks"
        resource = "arn:aws:ecs:us-west-2:111111111111:task/other/0123456789abcdef"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/other"] }
        allowed  = false
      },
      {
        label    = "the host state exporter stops a task"
        role     = "example_project_control_plane_task_dev"
        action   = "ecs:StopTask"
        resource = "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/0123456789abcdef"
        context  = { "ecs:cluster" = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"] }
        allowed  = false
      },
      {
        label    = "the bronze writer publishes its notice to the project alerts topic"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "sns:Publish"
        resource = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
        context  = {}
        allowed  = true
      },
      {
        label    = "the bronze writer publishes to another topic"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "sns:Publish"
        resource = "arn:aws:sns:us-west-2:111111111111:other_alerts_dev"
        context  = {}
        allowed  = false
      },
      {
        label    = "the launch role reads the bronze run record"
        role     = "example_project_airflow_launch_task_dev"
        action   = "s3:GetObject"
        resource = "arn:aws:s3:::example-data-bucket/lakehouse/bronze_runs/run1/check.json"
        context  = {}
        allowed  = true
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A role grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a representative request wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# The boundaries take names from the same inputs as the grants: every such input moves here, so each grant must still sit inside its boundary and the
# default place must be refused. The alerts topic does not move: its validation binds it to this project, environment, account and region. The
# Glue databases and the Athena workgroup move with the names that a new set takes.
run "moved_input_roles" {
  command = plan

  variables {
    glue_name_format                      = "example_project_%s_dev"
    athena_mirror_prepared                = true
    airflow_launch_prepared               = true
    airflow_launch_families               = ["bronze", "drift", "promote", "publisher", "serve", "train"]
    airflow_launch_record_prefix          = "example/records/"
    alerts_topic_arn                      = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
    drift_prepared                        = true
    model_api_prepared                    = true
    model_api_registry_key                = "registry/feast.pb"
    model_api_manifest_prefix             = "serving/releases"
    openmetadata_prepared                 = true
    openmetadata_persistent_prepared      = true
    openmetadata_admin_password_name      = "/example_project/openmetadata_admin_password"
    openmetadata_bot_token_names          = { lineage = "/example_bots/lineage_token", ingestion = "/example_bots/ingestion_token" }
    aws_polaris_reader_client_id_name     = "/review_reader_id"
    aws_polaris_reader_client_secret_name = "/custom_catalog/reader_secret"
    bronze_writer_prepared                = true
    bronze_qualification_collection       = "cms/hospitals"
    bronze_live_locations = {
      bronze            = "s3://example-data-bucket/lakehouse/bronze/"
      bronze_dictionary = "s3://example-data-bucket/lakehouse/bronze_dictionary/"
    }
    pseudonym_key_prefix             = "/pk_"
    job_endpoints_enabled            = true
    serve_prepared                   = true
    training_prepared                = true
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
  }

  assert {
    condition     = length(aws_iam_role_policy.serve_task) > 0 && length(aws_iam_role_policy.model_api_read) == 1 && length(aws_iam_role_policy.openmetadata_host_task) == 1
    error_message = "The moved grants are planned."
  }
}

run "moved_input_role_grants" {
  command = plan

  module {
    source = "./tests/boundary_requests"
  }

  variables {
    boundaries      = run.moved_input_roles.project_boundary_policies
    role_policies   = run.moved_input_roles.project_role_policies
    role_boundaries = run.moved_input_roles.project_role_boundaries
    requests = [
      {
        label    = "the bronze writer changes a table of the moved Glue database"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "glue:UpdateTable"
        resource = "arn:aws:glue:us-west-2:111111111111:table/example_project_bronze_dev/example"
        context  = {}
        allowed  = true
      },
      {
        label    = "the bronze writer changes a table of the Glue database of the short name"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "glue:UpdateTable"
        resource = "arn:aws:glue:us-west-2:111111111111:table/bronze/example"
        context  = {}
        allowed  = false
      },
      {
        label    = "serving writes a record under the moved deployment prefix"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/releases/active/m1.json"
        context  = {}
        allowed  = true
      },
      {
        label    = "serving writes a record under the former deployment prefix"
        role     = "example_project_job_serve_task_dev"
        action   = "s3:PutObject"
        resource = "arn:aws:s3:::example-data-bucket/serving/deployments/active/m1.json"
        context  = {}
        allowed  = false
      },
      {
        label    = "the catalog bootstrap writes a moved bot token"
        role     = "example_project_openmetadata_host_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/example_bots/lineage_token"
        context  = {}
        allowed  = true
      },
      {
        label    = "the catalog bootstrap writes a third parameter beside the bot tokens"
        role     = "example_project_openmetadata_host_task_dev"
        action   = "ssm:PutParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/example_bots/other_token"
        context  = {}
        allowed  = false
      },
      {
        label    = "a role reads the one-component parameter that an input names"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id"
        context  = {}
        allowed  = true
      },
      {
        label    = "a role reads a parameter below the one-component name"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id/child"
        context  = {}
        allowed  = false
      },
      {
        label    = "a role reads a parameter that only starts like the one-component name"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameters"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_reader_id2"
        context  = {}
        allowed  = false
      },
      {
        label    = "the bronze writer reads a pseudonym key under a one-component prefix"
        role     = "example_project_job_write_bronze_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/pk_v1"
        context  = {}
        allowed  = true
      },
      {
        label    = "a role reads a parameter of a folder no input names"
        role     = "example_project_job_train_task_dev"
        action   = "ssm:GetParameter"
        resource = "arn:aws:ssm:us-west-2:111111111111:parameter/other_project/token"
        context  = {}
        allowed  = false
      },
    ]
  }

  assert {
    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 && output.grants_checked > 0
    error_message = "A grant that follows a moved input is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary (${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."
  }

  assert {
    condition     = length(output.wrong_requests) == 0
    error_message = "The attached boundary decides a request on a moved input wrongly: ${jsonencode(output.wrong_requests)}"
  }
}

# A name of one component is its own parameter, not a folder. A prefix input is a parameter path too, so it keeps its leading slash and names at least
# one component: a root prefix would allow every parameter of the account.
run "one_component_name" {
  command = plan

  variables {
    host_launch_hold_parameter_name = "/hold_only"
    boundary_changes = {
      "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/hold_only",
          ]
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary" = {
        InjectProjectParameters = {
          Sid    = "InjectProjectParameters"
          Effect = "Allow"
          Action = "ssm:GetParameters"
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/hold_only",
          ]
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:DeleteParameter", "ssm:GetParameter", "ssm:PutParameter"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/hold_only",
          ]
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/hold_only",
          ]
        }
      }
    }
  }

  assert {
    condition = toset(keys(output.project_boundary_policies)) == toset(keys(var.want_boundaries)) && alltrue([
      for arn, text in output.project_boundary_policies :
      jsondecode(text) == { Version = "2012-10-17", Statement = [for statement in var.want_boundaries[arn].Statement : try(var.boundary_changes[arn][statement.Sid], statement)] }
    ])
    error_message = "A one-component name is its own parameter."
  }
}

run "an_empty_pseudonym_prefix_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = ""
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_root_pseudonym_prefix_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = "/"
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_pseudonym_prefix_without_a_leading_slash_is_refused" {
  command = plan

  variables {
    pseudonym_key_prefix = "pk_"
  }

  expect_failures = [var.pseudonym_key_prefix]
}

run "a_one_component_pseudonym_prefix_is_a_wildcard_of_its_own_names" {
  command = plan

  variables {
    pseudonym_key_prefix = "/pk_"
    boundary_changes = {
      "arn:aws:iam::111111111111:policy/example_project_dev_catalog_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/pk_*",
          ]
        }
        CreatePseudonymKeyOnce = {
          Sid       = "CreatePseudonymKeyOnce"
          Effect    = "Allow"
          Action    = "ssm:PutParameter"
          Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/pk_v1"]
          Condition = { StringEquals = { "ssm:Overwrite" = "false" } }
        }
        TagPseudonymKeyAtCreate = {
          Sid       = "TagPseudonymKeyAtCreate"
          Effect    = "Allow"
          Action    = "ssm:AddTagsToResource"
          Resource  = ["arn:aws:ssm:us-west-2:111111111111:parameter/pk_v1"]
          Condition = { StringEquals = { "aws:RequestTag/Project" = "example_project" } }
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_host_boundary" = {
        InjectProjectParameters = {
          Sid    = "InjectProjectParameters"
          Effect = "Allow"
          Action = "ssm:GetParameters"
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/pk_*",
          ]
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_launch_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:DeleteParameter", "ssm:GetParameter", "ssm:PutParameter"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/pk_*",
          ]
        }
      }
      "arn:aws:iam::111111111111:policy/example_project_dev_role_boundary" = {
        ReadProjectParameters = {
          Sid    = "ReadProjectParameters"
          Effect = "Allow"
          Action = ["ssm:GetParameter", "ssm:GetParameters"]
          Resource = [
            "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/*",
            "arn:aws:ssm:us-west-2:111111111111:parameter/pk_*",
          ]
        }
      }
    }
  }

  assert {
    condition = toset(keys(output.project_boundary_policies)) == toset(keys(var.want_boundaries)) && alltrue([
      for arn, text in output.project_boundary_policies :
      jsondecode(text) == { Version = "2012-10-17", Statement = [for statement in var.want_boundaries[arn].Statement : try(var.boundary_changes[arn][statement.Sid], statement)] }
    ])
    error_message = "A one-component prefix allows the parameters that start with it and never the whole parameter store."
  }
}

# A configured ARN enters a boundary only when it names the project's own resource in the project's account and region: the alerts topic of this project and
# environment, and the three publisher secrets.
run "an_alerts_topic_of_another_account_is_refused" {
  command = plan

  variables {
    # A fake account ID of another owner (twelve 2s), built at run time like the fake IDs of scripts/quality/run_checks_e2e.py; the privacy scan exempts only the synthetic 111111111111.
    alerts_topic_arn = "arn:aws:sns:us-west-2:${join("", [for digit in range(12) : "2"])}:example_project_alerts_dev"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "an_alerts_topic_of_another_region_is_refused" {
  command = plan

  variables {
    alerts_topic_arn = "arn:aws:sns:us-east-1:111111111111:example_project_alerts_dev"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "an_alerts_topic_of_another_project_or_environment_is_refused" {
  command = plan

  variables {
    alerts_topic_arn = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_prod"
  }

  expect_failures = [var.alerts_topic_arn]
}

run "a_publisher_secret_of_another_account_is_refused" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      # A fake account ID of another owner (twelve 2s), built at run time like the fake IDs of scripts/quality/run_checks_e2e.py; the privacy scan exempts only the synthetic 111111111111.
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:${join("", [for digit in range(12) : "2"])}:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

run "a_publisher_secret_of_another_region_is_refused" {
  command = plan

  variables {
    publisher_job_enabled  = true
    publisher_keys_enabled = true
    publisher_secret_arns = {
      bls_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????"
      census_api_key = "arn:aws:secretsmanager:us-east-1:111111111111:secret:census_api_key-??????"
      hud_api_key    = "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????"
    }
  }

  expect_failures = [var.publisher_secret_arns]
}

# A boundary grows with the names it takes from the inputs. No input limit keeps every family under the 6,144 characters of one managed policy (each of the
# parameter names may sit in its own folder of up to 512 characters), so the plan refuses any input set whose family boundary is over the limit. These inputs
# are each valid alone and at their longest; together they are over the limit in every environment.
run "maximum_length_inputs_are_refused_by_the_size_limit_in_dev" {
  command = plan

  variables {
    model_api_registry_key                = join("", [for index in range(501) : "r"])
    model_api_manifest_prefix             = join("", [for index in range(202) : "m"])
    airflow_launch_record_prefix          = "${join("", [for index in range(255) : "l"])}/"
    aws_polaris_reader_client_id_name     = "/${join("", [for index in range(501) : "a"])}/reader_id"
    aws_polaris_reader_client_secret_name = "/${join("", [for index in range(497) : "b"])}/reader_secret"
    polaris_root_secret_name              = "/${join("", [for index in range(499) : "c"])}/root_secret"
  }

  expect_failures = [output.project_boundary_size]
}

run "maximum_length_inputs_are_refused_by_the_size_limit_in_prod" {
  command = plan

  variables {
    environment                           = "prod"
    aws_profile                           = "example_project_prod"
    model_api_registry_key                = join("", [for index in range(501) : "r"])
    model_api_manifest_prefix             = join("", [for index in range(202) : "m"])
    airflow_launch_record_prefix          = "${join("", [for index in range(255) : "l"])}/"
    aws_polaris_reader_client_id_name     = "/${join("", [for index in range(501) : "a"])}/reader_id"
    aws_polaris_reader_client_secret_name = "/${join("", [for index in range(497) : "b"])}/reader_secret"
    polaris_root_secret_name              = "/${join("", [for index in range(499) : "c"])}/root_secret"
  }

  expect_failures = [output.project_boundary_size]
}

# One check where the names enter the boundaries: every name the boundaries take from the inputs is plain printable ASCII, whatever feature is off, so the
# plan's size count and the administrator's count (whose JSON escapes non-ASCII characters) always agree.
run "a_non_ascii_drift_admin_password_name_is_refused_while_drift_is_off" {
  command = plan

  variables {
    drift_mlflow_admin_password_name = "/\u00e9t\u00e9"
  }

  expect_failures = [output.project_boundary_size]
}

run "a_non_ascii_catalog_admin_password_name_is_refused_while_the_catalog_is_off" {
  command = plan

  variables {
    openmetadata_admin_password_name = "/\u00e9t\u00e9"
  }

  expect_failures = [output.project_boundary_size]
}

run "a_plain_ascii_drift_admin_password_name_plans_while_drift_is_off" {
  command = plan

  variables {
    drift_mlflow_admin_password_name = "/cafe"
  }
}
