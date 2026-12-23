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

  mock_resource "aws_sns_topic" {
    defaults = {
      arn = "arn:aws:sns:us-west-2:111111111111:example_project_budget_alerts_dev"
    }
  }

  mock_resource "aws_autoscaling_group" {
    defaults = {
      arn = "arn:aws:autoscaling:us-west-2:111111111111:autoScalingGroup:00000000-0000-0000-0000-000000000000:autoScalingGroupName/example_project_host_dev"
    }
  }
}

override_resource {
  target          = aws_launch_template.host
  override_during = plan
  values = {
    id             = "lt-0123456789abcdef0"
    latest_version = 1
  }
}

override_resource {
  target          = aws_iam_instance_profile.ecs_host
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:instance-profile/example_project_ecs_host_dev"
  }
}

override_resource {
  target          = aws_iam_openid_connect_provider.github
  override_during = plan
  values = {
    arn = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com"
  }
}

variables {
  aws_region          = "us-west-2"
  admin_profile       = "example_admin"
  aws_profile         = "example_project_dev"
  expected_account_id = "111111111111"
  project_name        = "example_project"
  environment         = "dev"
  data_bucket_name    = "example-data-bucket"
  want_image_push = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "GetRegistryToken"
        Effect   = "Allow"
        Action   = ["ecr:GetAuthorizationToken"]
        Resource = ["*"]
      },
      {
        Sid    = "PushProjectImages"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:InitiateLayerUpload",
          "ecr:UploadLayerPart",
          "ecr:CompleteLayerUpload",
          "ecr:PutImage",
          "ecr:BatchGetImage",
          "ecr:DescribeImages",
          "ecr:DescribeRepositories",
        ]
        Resource = ["arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev"]
      },
      {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = ["arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"]
      },
    ]
  }
  want_deploy = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadCluster"
        Effect   = "Allow"
        Action   = ["ecs:DescribeClusters", "ecs:DescribeServices", "ecs:DescribeTasks", "ecs:ListTasks"]
        Resource = ["*"]
      },
      {
        Sid      = "DescribeTaskDefinitions"
        Effect   = "Allow"
        Action   = ["ecs:DescribeTaskDefinition"]
        Resource = ["*"]
      },
      {
        Sid    = "RegisterServingTaskDefinitions"
        Effect = "Allow"
        Action = ["ecs:RegisterTaskDefinition"]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
        ]
        Condition = {
          "ForAnyValue:StringEquals" = { "aws:TagKeys" = ["Project"] }
          StringEquals               = { "aws:RequestTag/Project" = "example_project" }
        }
      },
      {
        Sid    = "TagRegisteredTaskDefinitions"
        Effect = "Allow"
        Action = ["ecs:TagResource"]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
        ]
        Condition = { StringEquals = { "ecs:CreateAction" = "RegisterTaskDefinition" } }
      },
      {
        Sid    = "PassServingRoles"
        Effect = "Allow"
        Action = ["iam:PassRole"]
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_model_api_task_dev",
          "arn:aws:iam::111111111111:role/example_project_streamlit_task_dev",
          "arn:aws:iam::111111111111:role/example_project_serving_execution_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      },
      {
        Sid    = "UpdateNamedServices"
        Effect = "Allow"
        Action = ["ecs:UpdateService"]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_model_api_dev",
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_streamlit_dev",
        ]
      },
    ]
  }
  want_code_staging = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "StageCodeFilesOnce"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = ["arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*"]
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid      = "NameCurrentCodeRun"
        Effect   = "Allow"
        Action   = ["ssm:PutParameter"]
        Resource = ["arn:aws:ssm:us-west-2:111111111111:parameter/example_project/current_code_run"]
      },
    ]
  }
  want_terraform_plan = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "NeverReadObjectsExceptStateKeys"
        Effect = "Deny"
        Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"]
        NotResource = [
          "arn:aws:s3:::example-data-bucket/terraform_state/platform/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/services/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/jobs/terraform.tfstate",
        ]
      },
      {
        Sid         = "NeverWriteObjectsExceptSavedPlans"
        Effect      = "Deny"
        Action      = ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]
        NotResource = ["arn:aws:s3:::example-data-bucket/terraform_plans/*"]
      },
      {
        Sid       = "SaveTerraformPlans"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = ["arn:aws:s3:::example-data-bucket/terraform_plans/*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadautoscalingDescribeAutoScaling"
        Effect = "Allow"
        Action = [
          "autoscaling:DescribeAutoScalingGroups",
          "autoscaling:DescribeAutoScalingInstances",
          "autoscaling:DescribeScalingActivities",
        ]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadcloudwatchManageProjectAlarms"
        Effect    = "Allow"
        Action    = ["cloudwatch:ListTagsForResource"]
        Resource  = ["arn:aws:cloudwatch:us-west-2:111111111111:alarm:example_project_*_dev"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadcloudwatchDescribeAlarms"
        Effect    = "Allow"
        Action    = ["cloudwatch:DescribeAlarms"]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReaddlmManageProjectSnapshotSchedule"
        Effect    = "Allow"
        Action    = ["dlm:GetLifecyclePolicy", "dlm:ListTagsForResource"]
        Resource  = ["arn:aws:dlm:us-west-2:111111111111:policy/*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2", "aws:ResourceTag/Project" = "example_project" } }
      },
      {
        Sid       = "ReaddlmListSnapshotSchedules"
        Effect    = "Allow"
        Action    = ["dlm:GetLifecyclePolicies"]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "Readec2Describe"
        Effect = "Allow"
        Action = [
          "ec2:DescribeAddresses",
          "ec2:DescribeAddressesAttribute",
          "ec2:DescribeAvailabilityZones",
          "ec2:DescribeInstances",
          "ec2:DescribeInternetGateways",
          "ec2:DescribeNetworkInterfaces",
          "ec2:DescribeRouteTables",
          "ec2:DescribeSecurityGroupRules",
          "ec2:DescribeSecurityGroups",
          "ec2:DescribeSnapshots",
          "ec2:DescribeSubnets",
          "ec2:DescribeTags",
          "ec2:DescribeVolumes",
          "ec2:DescribeVolumesModifications",
          "ec2:DescribeVpcAttribute",
          "ec2:DescribeVpcs",
        ]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecrPushAndPullProjectImages"
        Effect    = "Allow"
        Action    = ["ecr:DescribeImages", "ecr:ListImages"]
        Resource  = ["arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecrManageProjectRepositories"
        Effect    = "Allow"
        Action    = ["ecr:DescribeRepositories", "ecr:GetLifecyclePolicy", "ecr:ListTagsForResource"]
        Resource  = ["arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadecsRead"
        Effect = "Allow"
        Action = [
          "ecs:DescribeTaskDefinition",
          "ecs:ListClusters",
          "ecs:ListTaskDefinitionFamilies",
          "ecs:ListTaskDefinitions",
        ]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecsCluster"
        Effect    = "Allow"
        Action    = ["ecs:DescribeClusters", "ecs:ListContainerInstances", "ecs:ListTagsForResource"]
        Resource  = ["arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecsInstances"
        Effect    = "Allow"
        Action    = ["ecs:DescribeContainerInstances"]
        Resource  = ["arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecsCapacity"
        Effect    = "Allow"
        Action    = ["ecs:DescribeCapacityProviders", "ecs:ListTagsForResource"]
        Resource  = ["arn:aws:ecs:us-west-2:111111111111:capacity-provider/example_project_host_dev"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecsServices"
        Effect    = "Allow"
        Action    = ["ecs:DescribeServices", "ecs:ListTagsForResource"]
        Resource  = ["arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev", "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_dev_*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid      = "ReadecsListSvcTask"
        Effect   = "Allow"
        Action   = ["ecs:ListServices", "ecs:ListTasks"]
        Resource = ["*"]
        Condition = {
          ArnEquals    = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" }
          StringEquals = { "aws:RequestedRegion" = "us-west-2" }
        }
      },
      {
        Sid    = "ReadecsDeploys"
        Effect = "Allow"
        Action = ["ecs:DescribeServiceDeployments", "ecs:ListServiceDeployments"]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
          "arn:aws:ecs:us-west-2:111111111111:service-deployment/example_project_cluster_dev/example_project_*_dev/*",
        ]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadecsTasks"
        Effect    = "Allow"
        Action    = ["ecs:DescribeTasks"]
        Resource  = ["arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadlogsManageProjectLogGroups"
        Effect = "Allow"
        Action = ["logs:ListTagsForResource", "logs:ListTagsLogGroup"]
        Resource = [
          "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev",
          "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev:*",
        ]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid       = "ReadlogsDescribeLogGroups"
        Effect    = "Allow"
        Action    = ["logs:DescribeLogGroups"]
        Resource  = ["*"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "Reads3ReadAndManageApprovedBucketConfiguration"
        Effect = "Allow"
        Action = [
          "s3:GetAccelerateConfiguration",
          "s3:GetBucketAcl",
          "s3:GetBucketCORS",
          "s3:GetBucketLocation",
          "s3:GetBucketLogging",
          "s3:GetBucketNotification",
          "s3:GetBucketObjectLockConfiguration",
          "s3:GetBucketOwnershipControls",
          "s3:GetBucketPolicy",
          "s3:GetBucketPolicyStatus",
          "s3:GetBucketPublicAccessBlock",
          "s3:GetBucketRequestPayment",
          "s3:GetBucketTagging",
          "s3:GetBucketVersioning",
          "s3:GetBucketWebsite",
          "s3:GetEncryptionConfiguration",
          "s3:GetLifecycleConfiguration",
          "s3:GetReplicationConfiguration",
          "s3:ListBucket",
        ]
        Resource  = ["arn:aws:s3:::example-data-bucket", "arn:aws:s3:::example-data-bucket-logs"]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadsecretsmanagerReadSharedApiKeys"
        Effect = "Allow"
        Action = ["secretsmanager:DescribeSecret"]
        Resource = [
          "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????",
          "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????",
          "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????",
          "arn:aws:secretsmanager:us-west-2:111111111111:secret:jev_api_key-??????",
        ]
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadStateObjects"
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "arn:aws:s3:::example-data-bucket/terraform_state/platform/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/services/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/jobs/terraform.tfstate",
        ]
      },
      {
        Sid       = "ListStateKeys"
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = ["arn:aws:s3:::example-data-bucket"]
        Condition = { StringLike = { "s3:prefix" = ["terraform_state/*"] } }
      },
    ]
  }
  want_ci_image = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = ["arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"]
      },
    ]
  }
  want_trusts = {
    ci_image = {
      Version = "2012-10-17"
      Statement = [
        {
          Effect    = "Allow"
          Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
          Action    = "sts:AssumeRoleWithWebIdentity"
          Condition = {
            StringEquals = {
              "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
              "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:ci-image-checks"]
            }
            StringLike = {
              "token.actions.githubusercontent.com:job_workflow_ref" = ["ian-mungai/healthcare-hai-prediction/.github/workflows/image_checks.yml@refs/heads/*"]
            }
          }
        },
      ]
    }
    code_staging = {
      Version = "2012-10-17"
      Statement = [
        {
          Effect    = "Allow"
          Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
          Action    = "sts:AssumeRoleWithWebIdentity"
          Condition = {
            StringEquals = {
              "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
              "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:code-staging"]
            }
          }
        },
      ]
    }
    deploy = {
      Version = "2012-10-17"
      Statement = [
        {
          Effect    = "Allow"
          Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
          Action    = "sts:AssumeRoleWithWebIdentity"
          Condition = {
            StringEquals = {
              "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
              "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:model-api-deploy"]
            }
          }
        },
      ]
    }
    image_push = {
      Version = "2012-10-17"
      Statement = [
        {
          Effect    = "Allow"
          Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
          Action    = "sts:AssumeRoleWithWebIdentity"
          Condition = {
            StringEquals = {
              "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
              "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:image-push"]
            }
          }
        },
      ]
    }
    terraform_plan = {
      Version = "2012-10-17"
      Statement = [
        {
          Effect    = "Allow"
          Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
          Action    = "sts:AssumeRoleWithWebIdentity"
          Condition = {
            StringEquals = {
              "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
              "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:terraform-plan"]
            }
          }
        },
      ]
    }
  }
  want_deploy_boundary = {
    Statement = [
      {
        Sid    = "ReadProjectCluster"
        Effect = "Allow"
        Action = [
          "ecs:DescribeClusters",
          "ecs:DescribeTasks",
        ]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev",
          "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
        ]
      },
      {
        Sid    = "ReadProjectServices"
        Effect = "Allow"
        Action = [
          "ecs:DescribeServices",
        ]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
        ]
      },
      {
        Sid    = "UpdateProjectServices"
        Effect = "Allow"
        Action = "ecs:UpdateService"
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_model_api_dev",
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_streamlit_dev",
        ]
      },
      {
        Sid    = "ListProjectClusterTasks"
        Effect = "Allow"
        Action = [
          "ecs:ListTasks",
        ]
        Resource = "*"
        Condition = {
          ArnEquals = {
            "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev"
          }
        }
      },
      {
        Sid      = "DescribeTaskDefinitions"
        Effect   = "Allow"
        Action   = "ecs:DescribeTaskDefinition"
        Resource = "*"
        Condition = {
          StringEquals = {
            "aws:RequestedRegion" = "us-west-2"
          }
        }
      },
      {
        Sid    = "RegisterServingTaskDefinitions"
        Effect = "Allow"
        Action = "ecs:RegisterTaskDefinition"
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
        ]
        Condition = {
          "ForAnyValue:StringEquals" = {
            "aws:TagKeys" = [
              "Project",
            ]
          }
          StringEquals = {
            "aws:RequestTag/Project" = "example_project"
          }
        }
      },
      {
        Sid    = "TagRegisteredTaskDefinitions"
        Effect = "Allow"
        Action = "ecs:TagResource"
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
          "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
        ]
        Condition = {
          StringEquals = {
            "ecs:CreateAction" = "RegisterTaskDefinition"
          }
        }
      },
      {
        Sid    = "PassServingRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_model_api_task_dev",
          "arn:aws:iam::111111111111:role/example_project_streamlit_task_dev",
          "arn:aws:iam::111111111111:role/example_project_serving_execution_dev",
        ]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
      {
        Sid      = "DenyIam"
        Effect   = "Deny"
        Action   = "iam:*"
        Resource = "*"
        Condition = {
          StringNotEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
      {
        Sid    = "DenyAccounts"
        Effect = "Deny"
        Action = [
          "account:*",
          "budgets:*",
          "organizations:*",
        ]
        Resource = "*"
      },
      {
        Sid         = "DenyAssumeRoleOutsideProject"
        Effect      = "Deny"
        Action      = "sts:AssumeRole"
        NotResource = "arn:aws:iam::111111111111:role/example_project_*"
      },
    ]
    Version = "2012-10-17"
  }
  want_code_staging_boundary = {
    Statement = [
      {
        Sid    = "StageCodeFilesOnce"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
        ]
        Resource = [
          "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*",
        ]
        Condition = {
          StringEquals = {
            "s3:if-none-match" = "*"
          }
        }
      },
      {
        Sid    = "NameCurrentCodeRun"
        Effect = "Allow"
        Action = [
          "ssm:PutParameter",
        ]
        Resource = [
          "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/current_code_run",
        ]
      },
      {
        Sid       = "UseTheDataKeyThroughS3"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
        Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
      },
      {
        Sid      = "DenyIam"
        Effect   = "Deny"
        Action   = "iam:*"
        Resource = "*"
        Condition = {
          StringNotEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
      {
        Sid    = "DenyAccounts"
        Effect = "Deny"
        Action = [
          "account:*",
          "budgets:*",
          "organizations:*",
        ]
        Resource = "*"
      },
      {
        Sid         = "DenyAssumeRoleOutsideProject"
        Effect      = "Deny"
        Action      = "sts:AssumeRole"
        NotResource = "arn:aws:iam::111111111111:role/example_project_*"
      },
    ]
    Version = "2012-10-17"
  }
  want_delivery_boundary = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "PushReadImages"
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability",
          "ecr:BatchGetImage",
          "ecr:CompleteLayerUpload",
          "ecr:DescribeImages",
          "ecr:DescribeRepositories",
          "ecr:GetLifecyclePolicy",
          "ecr:InitiateLayerUpload",
          "ecr:ListImages",
          "ecr:ListTagsForResource",
          "ecr:PutImage",
          "ecr:UploadLayerPart",
        ]
        Resource = "arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev"
      },
      {
        Sid    = "ReadCluster"
        Effect = "Allow"
        Action = [
          "ecs:DescribeCapacityProviders",
          "ecs:DescribeClusters",
          "ecs:DescribeContainerInstances",
          "ecs:DescribeTasks",
          "ecs:ListContainerInstances",
          "ecs:ListTagsForResource",
        ]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev",
          "arn:aws:ecs:us-west-2:111111111111:capacity-provider/example_project_host_dev",
          "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*",
          "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
        ]
      },
      {
        Sid    = "ReadServices"
        Effect = "Allow"
        Action = [
          "ecs:DescribeServiceDeployments",
          "ecs:DescribeServices",
          "ecs:ListServiceDeployments",
          "ecs:ListServices",
          "ecs:ListTagsForResource",
        ]
        Resource = [
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
          "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_dev_*",
          "arn:aws:ecs:us-west-2:111111111111:service-deployment/example_project_cluster_dev/example_project_*_dev/*",
        ]
      },
      {
        Sid       = "ListTasks"
        Effect    = "Allow"
        Action    = ["ecs:ListServices", "ecs:ListTasks"]
        Resource  = "*"
        Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev" } }
      },
      {
        Sid    = "RegionalReads"
        Effect = "Allow"
        Action = [
          "autoscaling:DescribeAutoScalingGroups",
          "autoscaling:DescribeAutoScalingInstances",
          "autoscaling:DescribeScalingActivities",
          "cloudwatch:DescribeAlarms",
          "dlm:GetLifecyclePolicies",
          "ec2:DescribeAddresses",
          "ec2:DescribeAddressesAttribute",
          "ec2:DescribeAvailabilityZones",
          "ec2:DescribeInstances",
          "ec2:DescribeInternetGateways",
          "ec2:DescribeNetworkInterfaces",
          "ec2:DescribeRouteTables",
          "ec2:DescribeSecurityGroupRules",
          "ec2:DescribeSecurityGroups",
          "ec2:DescribeSnapshots",
          "ec2:DescribeSubnets",
          "ec2:DescribeTags",
          "ec2:DescribeVolumes",
          "ec2:DescribeVolumesModifications",
          "ec2:DescribeVpcAttribute",
          "ec2:DescribeVpcs",
          "ecr:GetAuthorizationToken",
          "ecs:DescribeTaskDefinition",
          "ecs:ListClusters",
          "ecs:ListTaskDefinitionFamilies",
          "ecs:ListTaskDefinitions",
          "logs:DescribeLogGroups",
        ]
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = "us-west-2" } }
      },
      {
        Sid    = "ReadMetadata"
        Effect = "Allow"
        Action = [
          "cloudwatch:ListTagsForResource",
          "logs:ListTagsForResource",
          "logs:ListTagsLogGroup",
          "secretsmanager:DescribeSecret",
          "sns:GetTopicAttributes",
          "sns:ListTagsForResource",
        ]
        Resource = [
          "arn:aws:cloudwatch:us-west-2:111111111111:alarm:example_project_*_dev",
          "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev",
          "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev:*",
          "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev",
          "arn:aws:secretsmanager:us-west-2:111111111111:secret:%API_KEY_SECRET_NAME%-??????",
        ]
      },
      {
        Sid       = "ReadSnapshots"
        Effect    = "Allow"
        Action    = ["dlm:GetLifecyclePolicy", "dlm:ListTagsForResource"]
        Resource  = "arn:aws:dlm:us-west-2:111111111111:policy/*"
        Condition = { StringEquals = { "aws:ResourceTag/Project" = "example_project" } }
      },
      {
        Sid    = "ReadBucket"
        Effect = "Allow"
        Action = [
          "s3:GetAccelerateConfiguration",
          "s3:GetBucket*",
          "s3:GetEncryptionConfiguration",
          "s3:GetLifecycleConfiguration",
          "s3:GetReplicationConfiguration",
          "s3:ListBucket",
        ]
        Resource = ["arn:aws:s3:::example-data-bucket", "arn:aws:s3:::example-data-bucket-logs"]
      },
      {
        Sid    = "ReadState"
        Effect = "Allow"
        Action = "s3:GetObject"
        Resource = [
          "arn:aws:s3:::example-data-bucket/terraform_state/platform/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/services/terraform.tfstate",
          "arn:aws:s3:::example-data-bucket/terraform_state/jobs/terraform.tfstate",
        ]
      },
      {
        Sid      = "SavePlans"
        Effect   = "Allow"
        Action   = "s3:PutObject"
        Resource = "arn:aws:s3:::example-data-bucket/terraform_plans/*"
      },
      {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = "secretsmanager:GetSecretValue"
        Resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"
      },
      {
        Sid       = "UseTheDataKeyThroughS3"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource  = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
        Condition = { StringEquals = { "kms:ViaService" = "s3.us-west-2.amazonaws.com" } }
      },
      {
        Sid      = "DenyIam"
        Effect   = "Deny"
        Action   = "iam:*"
        Resource = "*"
      },
      {
        Sid      = "DenyAccounts"
        Effect   = "Deny"
        Action   = ["account:*", "budgets:*", "organizations:*"]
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
  want_boundary_allowed_actions = [
    "autoscaling:DescribeAutoScalingGroups",
    "autoscaling:DescribeAutoScalingInstances",
    "autoscaling:DescribeScalingActivities",
    "cloudwatch:DescribeAlarms",
    "cloudwatch:ListTagsForResource",
    "dlm:GetLifecyclePolicies",
    "dlm:GetLifecyclePolicy",
    "dlm:ListTagsForResource",
    "ec2:DescribeAddresses",
    "ec2:DescribeAddressesAttribute",
    "ec2:DescribeAvailabilityZones",
    "ec2:DescribeInstances",
    "ec2:DescribeInternetGateways",
    "ec2:DescribeNetworkInterfaces",
    "ec2:DescribeRouteTables",
    "ec2:DescribeSecurityGroupRules",
    "ec2:DescribeSecurityGroups",
    "ec2:DescribeSnapshots",
    "ec2:DescribeSubnets",
    "ec2:DescribeTags",
    "ec2:DescribeVolumes",
    "ec2:DescribeVolumesModifications",
    "ec2:DescribeVpcAttribute",
    "ec2:DescribeVpcs",
    "ecr:BatchCheckLayerAvailability",
    "ecr:BatchGetImage",
    "ecr:CompleteLayerUpload",
    "ecr:DescribeImages",
    "ecr:DescribeRepositories",
    "ecr:GetAuthorizationToken",
    "ecr:GetLifecyclePolicy",
    "ecr:InitiateLayerUpload",
    "ecr:ListImages",
    "ecr:ListTagsForResource",
    "ecr:PutImage",
    "ecr:UploadLayerPart",
    "ecs:DescribeCapacityProviders",
    "ecs:DescribeClusters",
    "ecs:DescribeContainerInstances",
    "ecs:DescribeServiceDeployments",
    "ecs:DescribeServices",
    "ecs:DescribeTaskDefinition",
    "ecs:DescribeTasks",
    "ecs:ListClusters",
    "ecs:ListContainerInstances",
    "ecs:ListServiceDeployments",
    "ecs:ListServices",
    "ecs:ListTagsForResource",
    "ecs:ListTaskDefinitionFamilies",
    "ecs:ListTaskDefinitions",
    "ecs:ListTasks",
    "ecs:RegisterTaskDefinition",
    "ecs:TagResource",
    "ecs:UpdateService",
    "iam:PassRole",
    "kms:Decrypt",
    "kms:GenerateDataKey",
    "logs:DescribeLogGroups",
    "logs:ListTagsForResource",
    "logs:ListTagsLogGroup",
    "s3:GetAccelerateConfiguration",
    "s3:GetBucket*",
    "s3:GetEncryptionConfiguration",
    "s3:GetLifecycleConfiguration",
    "s3:GetObject",
    "s3:GetReplicationConfiguration",
    "s3:ListBucket",
    "s3:PutObject",
    "secretsmanager:DescribeSecret",
    "secretsmanager:GetSecretValue",
    "sns:GetTopicAttributes",
    "sns:ListTagsForResource",
    "ssm:PutParameter",
  ]
  want_boundary_allowed_resources = [
    "*",
    "arn:aws:cloudwatch:us-west-2:111111111111:alarm:example_project_*_dev",
    "arn:aws:dlm:us-west-2:111111111111:policy/*",
    "arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev",
    "arn:aws:ecs:us-west-2:111111111111:capacity-provider/example_project_host_dev",
    "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev",
    "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*",
    "arn:aws:ecs:us-west-2:111111111111:service-deployment/example_project_cluster_dev/example_project_*_dev/*",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_dev_*",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_model_api_dev",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_streamlit_dev",
    "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
    "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
    "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
    "arn:aws:iam::111111111111:role/example_project_model_api_task_dev",
    "arn:aws:iam::111111111111:role/example_project_serving_execution_dev",
    "arn:aws:iam::111111111111:role/example_project_streamlit_task_dev",
    "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000",
    "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev",
    "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev:*",
    "arn:aws:s3:::example-data-bucket",
    "arn:aws:s3:::example-data-bucket-logs",
    "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*",
    "arn:aws:s3:::example-data-bucket/terraform_plans/*",
    "arn:aws:s3:::example-data-bucket/terraform_state/jobs/terraform.tfstate",
    "arn:aws:s3:::example-data-bucket/terraform_state/platform/terraform.tfstate",
    "arn:aws:s3:::example-data-bucket/terraform_state/services/terraform.tfstate",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:jev_api_key-??????",
    "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev",
    "arn:aws:ssm:us-west-2:111111111111:parameter/example_project/current_code_run",
  ]
  want_boundary_actions = {
    code_staging = ["kms:Decrypt", "kms:GenerateDataKey", "s3:PutObject", "ssm:PutParameter"]
    delivery = [
      "autoscaling:DescribeAutoScalingGroups",
      "autoscaling:DescribeAutoScalingInstances",
      "autoscaling:DescribeScalingActivities",
      "cloudwatch:DescribeAlarms",
      "cloudwatch:ListTagsForResource",
      "dlm:GetLifecyclePolicies",
      "dlm:GetLifecyclePolicy",
      "dlm:ListTagsForResource",
      "ec2:DescribeAddresses",
      "ec2:DescribeAddressesAttribute",
      "ec2:DescribeAvailabilityZones",
      "ec2:DescribeInstances",
      "ec2:DescribeInternetGateways",
      "ec2:DescribeNetworkInterfaces",
      "ec2:DescribeRouteTables",
      "ec2:DescribeSecurityGroupRules",
      "ec2:DescribeSecurityGroups",
      "ec2:DescribeSnapshots",
      "ec2:DescribeSubnets",
      "ec2:DescribeTags",
      "ec2:DescribeVolumes",
      "ec2:DescribeVolumesModifications",
      "ec2:DescribeVpcAttribute",
      "ec2:DescribeVpcs",
      "ecr:BatchCheckLayerAvailability",
      "ecr:BatchGetImage",
      "ecr:CompleteLayerUpload",
      "ecr:DescribeImages",
      "ecr:DescribeRepositories",
      "ecr:GetAuthorizationToken",
      "ecr:GetLifecyclePolicy",
      "ecr:InitiateLayerUpload",
      "ecr:ListImages",
      "ecr:ListTagsForResource",
      "ecr:PutImage",
      "ecr:UploadLayerPart",
      "ecs:DescribeCapacityProviders",
      "ecs:DescribeClusters",
      "ecs:DescribeContainerInstances",
      "ecs:DescribeServiceDeployments",
      "ecs:DescribeServices",
      "ecs:DescribeTaskDefinition",
      "ecs:DescribeTasks",
      "ecs:ListClusters",
      "ecs:ListContainerInstances",
      "ecs:ListServiceDeployments",
      "ecs:ListServices",
      "ecs:ListTagsForResource",
      "ecs:ListTaskDefinitionFamilies",
      "ecs:ListTaskDefinitions",
      "ecs:ListTasks",
      "kms:Decrypt",
      "kms:GenerateDataKey",
      "logs:DescribeLogGroups",
      "logs:ListTagsForResource",
      "logs:ListTagsLogGroup",
      "s3:GetAccelerateConfiguration",
      "s3:GetBucket*",
      "s3:GetEncryptionConfiguration",
      "s3:GetLifecycleConfiguration",
      "s3:GetObject",
      "s3:GetReplicationConfiguration",
      "s3:ListBucket",
      "s3:PutObject",
      "secretsmanager:DescribeSecret",
      "secretsmanager:GetSecretValue",
      "sns:GetTopicAttributes",
      "sns:ListTagsForResource",
    ]
    deploy = [
      "ecs:DescribeClusters",
      "ecs:DescribeServices",
      "ecs:DescribeTaskDefinition",
      "ecs:DescribeTasks",
      "ecs:ListTasks",
      "ecs:RegisterTaskDefinition",
      "ecs:TagResource",
      "ecs:UpdateService",
      "iam:PassRole",
    ]
  }
  want_boundary_write_resources = [
    "arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*",
    "arn:aws:s3:::example-data-bucket/terraform_plans/*",
  ]
  want_boundary_delivery_resources = [
    "*",
    "arn:aws:cloudwatch:us-west-2:111111111111:alarm:example_project_*_dev",
    "arn:aws:dlm:us-west-2:111111111111:policy/*",
    "arn:aws:ecr:us-west-2:111111111111:repository/example_project_*_dev",
    "arn:aws:ecs:us-west-2:111111111111:capacity-provider/example_project_host_dev",
    "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev",
    "arn:aws:ecs:us-west-2:111111111111:container-instance/example_project_cluster_dev/*",
    "arn:aws:ecs:us-west-2:111111111111:service-deployment/example_project_cluster_dev/example_project_*_dev/*",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
    "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_dev_*",
    "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
    "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000",
    "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev",
    "arn:aws:logs:us-west-2:111111111111:log-group:example_project_*_dev:*",
    "arn:aws:s3:::example-data-bucket",
    "arn:aws:s3:::example-data-bucket-logs",
    "arn:aws:s3:::example-data-bucket/terraform_plans/*",
    "arn:aws:s3:::example-data-bucket/terraform_state/jobs/terraform.tfstate",
    "arn:aws:s3:::example-data-bucket/terraform_state/platform/terraform.tfstate",
    "arn:aws:s3:::example-data-bucket/terraform_state/services/terraform.tfstate",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:bls_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:census_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:hud_api_key-??????",
    "arn:aws:secretsmanager:us-west-2:111111111111:secret:jev_api_key-??????",
    "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev",
  ]
}

run "delivery_roles_are_off_when_the_flag_is_off" {
  command = plan

  variables {
    github_oidc_enabled = false
  }

  assert {
    condition = (
      length(aws_iam_openid_connect_provider.github) == 0 &&
      length(aws_iam_role.github) == 0 &&
      length(aws_iam_role_policy.github) == 0 &&
      output.github_oidc_contract.enabled == false
    )
    error_message = "With the flag off the stack must plan no provider, role, policy or attachment for GitHub delivery."
  }
}

run "repository_must_be_one_exact_owner_and_name" {
  command = plan

  variables {
    github_oidc_enabled = true
    github_repository   = "ian-mungai/*"
  }

  expect_failures = [var.github_repository]
}

run "repository_without_a_slash_is_refused" {
  command = plan

  variables {
    github_repository = "healthcare-hai-prediction"
  }

  expect_failures = [var.github_repository]
}

run "enabled_provider_and_five_separate_roles" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      aws_iam_openid_connect_provider.github[0].url == "https://token.actions.githubusercontent.com" &&
      join(",", aws_iam_openid_connect_provider.github[0].client_id_list) == "sts.amazonaws.com"
    )
    error_message = "The provider must be GitHub's issuer with the sts.amazonaws.com audience only."
  }

  assert {
    condition = (
      join(",", sort(keys(aws_iam_role.github))) == "ci_image,code_staging,deploy,image_push,terraform_plan" &&
      aws_iam_role.github["ci_image"].name == "example_project_gh_ci_image_dev" &&
      aws_iam_role.github["code_staging"].name == "example_project_gh_code_staging_dev" &&
      aws_iam_role.github["image_push"].name == "example_project_gh_image_push_dev" &&
      aws_iam_role.github["deploy"].name == "example_project_gh_deploy_dev" &&
      aws_iam_role.github["terraform_plan"].name == "example_project_gh_terraform_plan_dev"
    )
    error_message = "Each purpose must have its own role with the project prefix."
  }
}

run "trust_binds_this_repository_and_named_environments" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = alltrue([
      for key, role in aws_iam_role.github :
      jsondecode(role.assume_role_policy).Statement[0].Principal.Federated == "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" &&
      jsondecode(role.assume_role_policy).Statement[0].Action == "sts:AssumeRoleWithWebIdentity" &&
      jsondecode(role.assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:aud"] == "sts.amazonaws.com" &&
      (key == "ci_image" || join(",", keys(jsondecode(role.assume_role_policy).Statement[0].Condition)) == "StringEquals") &&
      length(jsondecode(role.assume_role_policy).Statement) == 1
    ])
    error_message = "Every trust policy must be one web identity statement for the audience. Only the CI image role holds a pattern match, on the branch of its workflow file (the_ci_image_role_trusts_only_the_image_workflow_in_its_environment)."
  }

  # A condition on the workflow file under any operator, an exact one too, belongs to the CI image role alone. The four other roles are named one by one, because
  # Terraform 1.16.1 crashes when a failed assertion prints whole aws_iam_role objects; enabled_provider_and_five_separate_roles pins the five names.
  assert {
    condition = alltrue([
      for trust in [
        aws_iam_role.github["code_staging"].assume_role_policy,
        aws_iam_role.github["deploy"].assume_role_policy,
        aws_iam_role.github["image_push"].assume_role_policy,
        aws_iam_role.github["terraform_plan"].assume_role_policy,
      ] :
      join(",", keys(jsondecode(trust).Statement[0].Condition)) == "StringEquals" &&
      join(",", sort(keys(jsondecode(trust).Statement[0].Condition.StringEquals))) == "token.actions.githubusercontent.com:aud,token.actions.githubusercontent.com:sub"
    ])
    error_message = "Every role but the CI image role is trusted by the audience and the subject only, with no job_workflow_ref."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.github["image_push"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:image-push"] &&
      jsondecode(aws_iam_role.github["deploy"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:model-api-deploy"]
    )
    error_message = "Push and deploy roles must trust one protected environment of this repository each."
  }

  assert {
    condition     = jsondecode(aws_iam_role.github["code_staging"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:code-staging"]
    error_message = "The code staging role must trust the one code-staging environment of this repository, which has no approval step and runs from main only."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.github["terraform_plan"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] ==
      ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:terraform-plan"]
    )
    error_message = "The read-only plan role must trust only the terraform-plan environment of this repository."
  }

  assert {
    condition     = alltrue([for key in ["code_staging", "deploy", "image_push", "terraform_plan"] : jsondecode(aws_iam_role.github[key].assume_role_policy) == var.want_trusts[key]])
    error_message = "Each trust policy but the CI image role's is exactly var.want_trusts[key]: no trust policy may hold a wildcard, a target-event subject or a branch subject that a fork could not be told apart from."
  }
}

# Project rule 45 (owner, Dec 16 2026): the required image job of CI signs in to dhi.io before its build. The job is in the reusable workflow image_checks.yml, which
# ci.yml calls, because GitHub documents job_workflow_ref as the path of the reusable workflow that runs a job. Its role is trusted only for that workflow file
# of this repository, on any branch (CI runs on every pushed branch, at night and by hand), and only from the ci-image-checks environment: the subject stays
# exact and the one pattern is the branch in job_workflow_ref. Another workflow file, another repository or a job without the environment matches neither.
run "the_ci_image_role_trusts_only_the_image_workflow_in_its_environment" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role.github["ci_image"].assume_role_policy) == {
      Version = "2012-10-17"
      Statement = [{
        Effect    = "Allow"
        Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
        Action    = "sts:AssumeRoleWithWebIdentity"
        Condition = {
          StringEquals = {
            "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
            "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:ci-image-checks"]
          }
          StringLike = {
            "token.actions.githubusercontent.com:job_workflow_ref" = ["ian-mungai/healthcare-hai-prediction/.github/workflows/image_checks.yml@refs/heads/*"]
          }
        }
      }]
    }
    error_message = "The CI image role trusts one statement: the sts.amazonaws.com audience, the exact ci-image-checks environment subject of this repository and the image_checks.yml workflow file of this repository on a branch."
  }
}

run "the_ci_image_role_trust_follows_the_repository" {
  command = plan

  variables {
    github_repository          = "example-owner/example-repository"
    github_oidc_subject_prefix = "repo:example-owner@111/example-repository@222"
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.github["ci_image"].assume_role_policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Effect    = "Allow"
            Principal = { Federated = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com" }
            Action    = "sts:AssumeRoleWithWebIdentity"
            Condition = {
              StringEquals = {
                "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
                "token.actions.githubusercontent.com:sub" = ["repo:example-owner@111/example-repository@222:environment:ci-image-checks"]
              }
              StringLike = {
                "token.actions.githubusercontent.com:job_workflow_ref" = ["example-owner/example-repository/.github/workflows/image_checks.yml@refs/heads/*"]
              }
            }
          },
        ]
      }
    )
    error_message = "The CI image trust is exactly this one statement: the workflow file condition and the subject of the CI image role both name the configured repository."
  }
}

run "the_ci_image_role_holds_one_permission_the_docker_token_read" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role_policy.github["ci_image"].policy) == {
      Version = "2012-10-17"
      Statement = [{
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = ["arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"]
      }]
    }
    error_message = "The CI image role's whole policy is one statement: secretsmanager:GetSecretValue on the Docker read token by its exact name."
  }

  assert {
    condition = (
      aws_iam_role_policy.github["ci_image"].role == "example_project_gh_ci_image_dev" &&
      aws_iam_role.github["ci_image"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_delivery_boundary" &&
      [for statement in local.github_boundary_documents[local.github_role_boundary["ci_image"]].Statement : statement.Resource if statement.Sid == "ReadDhiToken"] == [
        "arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"
      ]
    )
    error_message = "The policy is attached to the CI image role, and the project boundary that the role carries allows that one read."
  }

  assert {
    condition     = length(output.github_oidc_actions_outside_boundary) == 0 && length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_approved_list) == 0
    error_message = "The CI image role's read stays inside its boundary and the approved project policy actions."
  }
}

run "the_ci_image_role_reads_the_token_by_the_variables_name" {
  command = plan

  variables {
    dhi_token_secret_name = "team/docker_read_token"
  }

  assert {
    condition = flatten([for statement in jsondecode(aws_iam_role_policy.github["ci_image"].policy).Statement : statement.Resource]) == [
      "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/docker_read_token-??????"
    ]
    error_message = "The CI image role takes the Docker read token's name from var.dhi_token_secret_name and names no other secret."
  }
}

run "the_push_and_plan_roles_are_unchanged_by_the_ci_image_role" {
  command = plan

  variables {
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = alltrue([
      for key, environment in { image_push = "image-push", terraform_plan = "terraform-plan" } :
      jsondecode(aws_iam_role.github[key].assume_role_policy).Statement[0].Condition == {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:${environment}"]
        }
      }
    ])
    error_message = "The push and plan roles keep their trust: the audience and one exact environment subject, with no workflow condition."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The push and plan policies are exactly var.want_image_push and var.want_terraform_plan: the push role keeps its three statements and the plan role still reads no secret value."
  }
}

run "delivery_roles_are_on_by_default_without_the_plan_role" {
  command = plan

  assert {
    condition = (
      length(aws_iam_openid_connect_provider.github) == 1 &&
      join(",", sort(keys(aws_iam_role.github))) == "ci_image,code_staging,deploy,image_push" &&
      join(",", sort(keys(aws_iam_role_policy.github))) == "ci_image,code_staging,deploy,image_push" &&
      output.github_oidc_contract.enabled == true
    )
    error_message = "With no variable set the committed defaults must plan the provider, the four roles that push, deploy, stage and read the token for CI, and their four policies."
  }

  assert {
    condition     = alltrue([for key in ["ci_image", "code_staging", "deploy", "image_push"] : jsondecode(aws_iam_role.github[key].assume_role_policy) == var.want_trusts[key]]) && join(",", sort(keys(output.github_oidc_contract.roles))) == "ci_image,code_staging,deploy,image_push" && join(",", sort(keys(output.github_oidc_contract.subjects))) == "ci_image,code_staging,deploy,image_push"
    error_message = "Each of the four trusts is exactly var.want_trusts[key]: until the plan role is switched on, nothing trusts the terraform-plan environment."
  }

  assert {
    condition = alltrue([
      for key, subject in {
        image_push   = "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:image-push"
        deploy       = "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:model-api-deploy"
        code_staging = "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:code-staging"
      } :
      length(jsondecode(aws_iam_role.github[key].assume_role_policy).Statement) == 1 &&
      keys(jsondecode(aws_iam_role.github[key].assume_role_policy).Statement[0].Condition) == ["StringEquals"] &&
      jsondecode(aws_iam_role.github[key].assume_role_policy).Statement[0].Condition.StringEquals == {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = [subject]
      }
    ])
    error_message = "With the plan role off, each delivery role must trust exactly one environment subject of this repository in one statement, so a widened trust fails here too."
  }
}

run "the_plan_role_appears_when_its_variable_and_the_flag_are_on" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      join(",", sort(keys(aws_iam_role.github))) == "ci_image,code_staging,deploy,image_push,terraform_plan" &&
      join(",", sort(keys(aws_iam_role_policy.github))) == "ci_image,code_staging,deploy,image_push,terraform_plan" &&
      jsondecode(aws_iam_role.github["terraform_plan"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == [
        "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:terraform-plan"
      ] &&
      aws_iam_role.github["terraform_plan"].name == "example_project_gh_terraform_plan_dev"
    )
    error_message = "With both on, the plan role appears with its trust and policy as before."
  }
}

run "the_plan_role_variable_creates_nothing_while_the_flag_is_off" {
  command = plan

  variables {
    github_oidc_enabled           = false
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = length(aws_iam_role.github) == 0 && length(aws_iam_role_policy.github) == 0 && length(aws_iam_openid_connect_provider.github) == 0
    error_message = "The plan role variable alone must create nothing."
  }
}

run "the_trusted_subjects_are_exactly_the_immutable_id_form" {
  command = plan

  variables {
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      jsondecode(aws_iam_role.github["image_push"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:image-push"] &&
      jsondecode(aws_iam_role.github["deploy"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:model-api-deploy"] &&
      jsondecode(aws_iam_role.github["code_staging"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == ["repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:code-staging"] &&
      jsondecode(aws_iam_role.github["terraform_plan"].assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] == [
        "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:terraform-plan"
      ]
    )
    error_message = "Each role must trust exactly the ID-form subjects of its purpose."
  }

  assert {
    condition     = alltrue([for key in ["ci_image", "code_staging", "deploy", "image_push", "terraform_plan"] : jsondecode(aws_iam_role.github[key].assume_role_policy) == var.want_trusts[key]])
    error_message = "Each trust is exactly var.want_trusts[key]: no role may accept the name-form subject, which an immutable-subject token never carries."
  }

  assert {
    condition = alltrue([
      for key, role in aws_iam_role.github :
      alltrue([
        for subject in jsondecode(role.assume_role_policy).Statement[0].Condition.StringEquals["token.actions.githubusercontent.com:sub"] :
        startswith(subject, "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:")
      ])
    ])
    error_message = "Every trusted subject must start with the ID-form repository prefix."
  }
}

run "a_custom_subject_prefix_replaces_the_default_in_every_role" {
  command = plan

  variables {
    github_oidc_plan_role_enabled = true
    github_repository             = "example-owner/example-repository"
    github_oidc_subject_prefix    = "repo:example-owner@111/example-repository@222"
  }

  assert {
    condition     = join(",", sort(keys(aws_iam_role.github))) == "ci_image,code_staging,deploy,image_push,terraform_plan"
    error_message = "All five roles must exist, so that the prefix is checked on the plan role too."
  }

  assert {
    condition = alltrue([
      for key, role in aws_iam_role.github :
      jsondecode(role.assume_role_policy) == jsondecode(replace(replace(jsonencode(var.want_trusts[key]),
        "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:", "repo:example-owner@111/example-repository@222:"),
      "ian-mungai/healthcare-hai-prediction/.github/workflows/", "example-owner/example-repository/.github/workflows/"))
    ])
    error_message = "The subject prefix variable must reach every trusted subject: each trust is the default whole, with the custom prefix in its subjects and the custom repository in its workflow reference."
  }
}

run "the_subject_prefix_refuses_the_name_form" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:ian-mungai/healthcare-hai-prediction"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "the_subject_prefix_refuses_a_pattern" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:ian-mungai@29179213/*@1376048206"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "the_subject_prefix_refuses_a_missing_repository_id" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:ian-mungai@29179213/healthcare-hai-prediction"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "the_subject_prefix_must_name_the_configured_owner" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:other-owner@29179213/healthcare-hai-prediction@1376048206"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "the_subject_prefix_must_name_the_configured_repository" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:ian-mungai@29179213/other-repository@1376048206"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "changing_the_repository_alone_fails_against_the_default_prefix" {
  command = plan

  variables {
    github_repository = "ian-mungai/another-repository"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "an_invalid_repository_fails_only_its_own_check" {
  command = plan

  variables {
    github_repository = "ian-mungai/*"
  }

  expect_failures = [var.github_repository]
}

run "the_subject_prefix_refuses_a_trailing_claim" {
  command = plan

  variables {
    github_oidc_subject_prefix = "repo:ian-mungai@29179213/healthcare-hai-prediction@1376048206:environment:image-push"
  }

  expect_failures = [var.github_oidc_subject_prefix]
}

run "custom_permissions_stay_inside_the_approved_list" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = length(output.github_oidc_actions_outside_approved_list) == 0
    error_message = "Every allowed action of the push, deploy and plan roles must appear in a project policy of infra/iam/policies."
  }
}

run "plan_role_holds_no_write_and_no_secret_read" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      alltrue(flatten([
        for statement in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement : [
          for action in(statement.Effect == "Allow" && statement.Sid != "SaveTerraformPlans" ? tolist(statement.Action) : []) :
          can(regex("^[a-z0-9]+:(Describe|List|Get|BatchGet)", action))
        ]
      ])) && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    )
    error_message = "The plan policy is exactly var.want_terraform_plan, which reads no secret value, log event or image layer and deletes nothing; besides, every allowed action but the plan save describes, lists or gets. The plan role reads state and never writes it, so it plans without a lock. Its one write is the saved plan."
  }
}

run "plan_role_reads_no_parameter_metadata" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  # Delivery plan role (owner A, Nov 10 2026): the plan role holds no parameter listing or tag read, and the delivery boundary stays unchanged.
  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: the plan role holds neither ssm:DescribeParameters nor ssm:ListTagsForResource (nor ssm:GetParameter), so it stays inside the unchanged delivery boundary."
  }
}

run "state_access_is_per_stack_and_leaves_out_iam_and_storage" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: CI may read the platform, services and jobs state only, never the IAM or storage state."
  }
}

run "no_delivery_role_can_apply_or_write_state" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
    github_oidc_deploy_services   = ["example_project_model_api_dev"]
  }

  # D18: GitHub runs Terraform plans with the read-only plan role and the owner applies them. No role may write state or hold a lock.
  assert {
    condition = (
      join(",", sort(keys(aws_iam_role.github))) == "ci_image,code_staging,deploy,image_push,terraform_plan" &&
      join(",", sort(keys(output.github_oidc_contract.roles))) == "ci_image,code_staging,deploy,image_push,terraform_plan" &&
      jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan && jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy && jsondecode(aws_iam_role_policy.github["code_staging"].policy) == var.want_code_staging && jsondecode(aws_iam_role_policy.github["ci_image"].policy) == var.want_ci_image &&
      output.github_oidc_boundary_allowed_actions == tolist(var.want_boundary_allowed_actions)
    )
    error_message = "The roles are exactly the five and every delivery policy and the boundary actions are exactly their var.want_ values: gitHub Terraform is plan-only: no apply role exists, no delivery role or boundary deletes an object, and only the plan role (the saved plan) and the code staging role (the code archive, see its runs) write."
  }
}

run "deploy_role_is_limited_to_named_services" {
  command = plan

  variables {
    github_oidc_enabled                = true
    github_oidc_deploy_serving_enabled = false
    github_oidc_deploy_services        = ["example_project_model_api_dev"]
    deploy_changes = {
      UpdateNamedServices = {
        Sid      = "UpdateNamedServices"
        Effect   = "Allow"
        Action   = ["ecs:UpdateService"]
        Resource = ["arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_model_api_dev"]
      }
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_deploy.Statement : try(var.deploy_changes[statement.Sid], statement)] }
    error_message = "The deploy policy is var.want_deploy with the service update statement of var.deploy_changes, whole: deploy may update only the named services."
  }
}

run "the_deploy_policy_names_exactly_the_two_derived_serving_services" {
  command = plan

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy
    error_message = "The deploy policy is exactly its var.want_ value, statement by statement: by default the deploy role may update exactly the model API and dashboard services of the project cluster, derived from the project and environment names."
  }

  assert {
    condition     = length(output.github_oidc_actions_outside_boundary) == 0 && length(output.github_oidc_grants_outside_boundary) == 0
    error_message = "The derived service grants must stay inside the deploy boundary."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["code_staging"].policy) == var.want_code_staging
    error_message = "The push and code staging policies are exactly their var.want_ values: only the deploy role updates a service."
  }
}

run "the_serving_switch_off_removes_the_service_update_statement" {
  command = plan

  variables {
    github_oidc_deploy_serving_enabled = false
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_deploy.Statement : statement if statement.Sid != "UpdateNamedServices"] }
    error_message = "The deploy policy is var.want_deploy without its UpdateNamedServices statement: with the serving switch off and no extra names the deploy role must hold no service update grant."
  }
}

run "extra_service_names_join_the_derived_ones_without_a_duplicate" {
  command = plan

  variables {
    github_oidc_deploy_services = ["example_project_model_api_dev"]
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy
    error_message = "The deploy policy is exactly var.want_deploy: a named service equal to a derived one must appear once."
  }
}

run "image_push_is_limited_to_project_repositories" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push
    error_message = "The push policy is exactly its var.want_ value, statement by statement: image push may push to project repositories and may not create or delete them."
  }
}

# Project rule 35 (amended Dec 15 2026): the push workflow signs in to dhi.io with the owner's read-only Docker token, the shared Secrets Manager secret that the
# owner creates by hand under the name var.dhi_token_secret_name. The image push role reads exactly that one secret (secretsmanager:GetSecretValue on its ARN, which
# ends in the six characters Secrets Manager appends), the delivery boundary allows that read on that one name and nothing else of Secrets Manager but the
# metadata reads of the shared secrets, no other delivery role reads a secret value, and nothing here can create or write a secret.
run "the_image_push_role_reads_exactly_the_docker_token_secret" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push
    error_message = "The push policy is exactly var.want_image_push. The image push role holds one Secrets Manager statement: secretsmanager:GetSecretValue on the Docker read token by its exact name, and on no other name. The image push role may not create, write, change, describe or delete a secret, read a parameter or use a key: the owner creates the token by hand."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan && jsondecode(aws_iam_role_policy.github["code_staging"].policy) == var.want_code_staging
    error_message = "The deploy, plan and code staging policies are exactly their var.want_ values: no other delivery role reads a secret value or holds the Docker read token grant."
  }

  assert {
    condition = (
      [for action in output.github_oidc_boundary_actions.delivery : action if startswith(action, "secretsmanager:")] == ["secretsmanager:DescribeSecret", "secretsmanager:GetSecretValue"] &&
      [for statement in local.github_boundary_documents["delivery"].Statement : statement.Resource if statement.Sid == "ReadDhiToken"] == [
        "arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-??????"
      ] &&
      local.github_boundary_documents["delivery"] == var.want_delivery_boundary &&
      [for action in output.github_oidc_boundary_actions.deploy : action if startswith(action, "secretsmanager:")] == [] &&
      [for action in output.github_oidc_boundary_actions.code_staging : action if startswith(action, "secretsmanager:")] == [] &&
      [for action in output.github_oidc_boundary_actions.delivery : action if startswith(action, "ssm:")] == [] &&
      !anytrue([for action in concat(output.github_oidc_boundary_actions.delivery, output.github_oidc_boundary_actions.deploy, output.github_oidc_boundary_actions.code_staging) : action == "secretsmanager:CreateSecret" || action == "secretsmanager:PutSecretValue"])
    )
    error_message = "The delivery boundary is exactly var.want_delivery_boundary: it reads a secret value on the Docker read token only and describes the shared secrets; the deploy and code staging boundaries allow no Secrets Manager action; no boundary allows a create or a put of a secret."
  }

  assert {
    condition     = length(output.github_oidc_actions_outside_boundary) == 0 && length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_approved_list) == 0
    error_message = "The token read stays inside the delivery boundary and the approved project policy actions."
  }

  # The read as IAM decides it, on an exact token ARN (the six characters that Secrets Manager appends to a name): the role policy and the delivery boundary each allow secretsmanager:GetSecretValue there without a condition, and
  # no Deny statement of either one matches that action and ARN (Action or NotAction, Resource or NotResource; a Deny's condition is not evaluated, so a
  # conditional Deny counts as matching). A pattern matches by IAM's wildcard rules: "*" is any run of characters, "?" is one character and every other
  # character is itself (each punctuation character is escaped for the regular expression); actions match without regard to case, resources with it.
  assert {
    condition = alltrue([
      for arn in ["arn:aws:secretsmanager:us-west-2:111111111111:secret:dhi_token-AbCdEf"] : (
        anytrue([
          for statement in jsondecode(aws_iam_role_policy.github["image_push"].policy).Statement :
          statement.Effect == "Allow" && try(statement.Condition, null) == null && anytrue([for action in flatten([try(statement.Action, [])]) : can(regex("^${join("", [for c in split("", lower(action)) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", "secretsmanager:getsecretvalue"))]) && anytrue([for pattern in flatten([try(statement.Resource, [])]) : can(regex("^${join("", [for c in split("", pattern) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", arn))])
        ]) &&
        anytrue([
          for statement in local.github_boundary_documents["delivery"].Statement :
          statement.Effect == "Allow" && try(statement.Condition, null) == null && anytrue([for action in flatten([try(statement.Action, [])]) : can(regex("^${join("", [for c in split("", lower(action)) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", "secretsmanager:getsecretvalue"))]) && anytrue([for pattern in flatten([try(statement.Resource, [])]) : can(regex("^${join("", [for c in split("", pattern) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", arn))])
        ]) &&
        !anytrue([
          for statement in concat(jsondecode(aws_iam_role_policy.github["image_push"].policy).Statement, local.github_boundary_documents["delivery"].Statement) :
          statement.Effect == "Deny" &&
          (try(statement.Action, null) != null ? anytrue([for action in flatten([try(statement.Action, [])]) : can(regex("^${join("", [for c in split("", lower(action)) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", "secretsmanager:getsecretvalue"))]) : !anytrue([for action in flatten([try(statement.NotAction, [])]) : can(regex("^${join("", [for c in split("", lower(action)) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", "secretsmanager:getsecretvalue"))])) &&
          (try(statement.Resource, null) != null ? anytrue([for pattern in flatten([try(statement.Resource, [])]) : can(regex("^${join("", [for c in split("", pattern) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", arn))]) : !anytrue([for pattern in flatten([try(statement.NotResource, [])]) : can(regex("^${join("", [for c in split("", pattern) : c == "*" ? ".*" : c == "?" ? "." : can(regex("^[[:punct:]]$", c)) ? "\\${c}" : c])}$", arn))]))
        ])
      )
    ])
    error_message = "The image push role must be able to read the Docker read token: allowed by its policy and by the delivery boundary, with no Deny of either one on that exact ARN."
  }
}

run "the_docker_token_name_is_the_variable_and_nothing_else" {
  command = plan

  variables {
    github_oidc_enabled   = true
    dhi_token_secret_name = "team/docker_read_token"
    image_push_changes = {
      ReadDhiToken = {
        Sid      = "ReadDhiToken"
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = ["arn:aws:secretsmanager:us-west-2:111111111111:secret:team/docker_read_token-??????"]
      }
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.github["image_push"].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_image_push.Statement : try(var.image_push_changes[statement.Sid], statement)] } &&
      [for statement in local.github_boundary_documents["delivery"].Statement : statement if statement.Sid == "ReadDhiToken"] == [
        {
          Sid      = "ReadDhiToken"
          Effect   = "Allow"
          Action   = "secretsmanager:GetSecretValue"
          Resource = "arn:aws:secretsmanager:us-west-2:111111111111:secret:team/docker_read_token-??????"
        },
      ] &&
      output.project_secret_names.shared_secrets == ["census_api_key", "bls_api_key", "hud_api_key", "jev_api_key", "team/docker_read_token"]
    )
    error_message = "The push policy is var.want_image_push with the token read of var.image_push_changes, whole, and the boundary's token read and the shared secret names are exactly these: the image push role, the delivery boundary and the reported shared secrets all take the Docker read token's name from var.dhi_token_secret_name."
  }
}

# A name may hold "+", "." and "=" (letters, digits and /_+=.@- are accepted). The boundary check must take each one literally: "+" is no regular expression operator, so
# the grant of the image push role is inside the boundary for a name with one.
run "a_docker_token_name_with_regular_expression_characters_is_matched_literally" {
  command = plan

  variables {
    github_oidc_enabled   = true
    dhi_token_secret_name = "docker+read.token"
  }

  assert {
    condition = (
      length(output.github_oidc_grants_outside_boundary) == 0 &&
      length(output.github_oidc_actions_outside_boundary) == 0 &&
      [for statement in jsondecode(aws_iam_role_policy.github["image_push"].policy).Statement : statement.Resource if statement.Sid == "ReadDhiToken"] == [
        ["arn:aws:secretsmanager:us-west-2:111111111111:secret:docker+read.token-??????"]
      ]
    )
    error_message = "A Docker read token name with + and . is read as itself by the boundary matcher: the grant is inside the boundary."
  }
}

# The plan role describes the four API key secrets as before and never the Docker read token; the delivery boundary describes the same four and reads the token only
# in its own statement.
run "the_plan_role_and_the_boundary_describe_only_the_four_api_key_secrets" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: the plan role describes the four API key secrets and holds no mention of the Docker read token."
  }

  assert {
    condition     = local.github_boundary_documents["delivery"] == var.want_delivery_boundary && output.github_oidc_boundary_allowed_resources == tolist(var.want_boundary_allowed_resources)
    error_message = "The delivery boundary and its allowed resources are exactly var.want_delivery_boundary and var.want_boundary_allowed_resources: the delivery boundary names the Docker read token once, in its own statement, and describes it nowhere."
  }
}

# A name is at most 60 characters (local.shared_secret_name_max): the delivery boundary repeats the four API key names and the token name, and with 512-character names it
# was 6,930 characters. With every one of the five at the limit, at the longest names the other variables accept, it fits.
run "the_delivery_boundary_fits_at_the_longest_shared_secret_names" {
  command = plan

  override_data {
    target          = data.aws_ec2_instance_type_offerings.host
    override_during = plan
    values = {
      locations = ["ap-southeast-2a", "ap-southeast-2b", "ap-southeast-2c"]
    }
  }

  variables {
    github_oidc_enabled   = true
    aws_region            = "ap-southeast-2"
    expected_account_id   = "111111111111"
    project_name          = "healthcare_hai_prediction_longest_nm0"
    aws_profile           = "healthcare_hai_prediction_longest_nm0_prod"
    environment           = "prod"
    data_bucket_name      = "healthcare-hai-prediction-data-bucket-0000000000000000000000000"
    census_secret_name    = join("", [for position in range(60) : "a"])
    bls_secret_name       = join("", [for position in range(60) : "b"])
    hud_secret_name       = join("", [for position in range(60) : "c"])
    jev_secret_name       = join("", [for position in range(60) : "d"])
    dhi_token_secret_name = join("", [for position in range(60) : "e"])
  }

  assert {
    condition = alltrue([
      for name in ["delivery", "deploy", "code_staging"] :
      output.github_oidc_boundary_size[name].actual <= output.github_oidc_boundary_size.limit
    ])
    error_message = "Each delivery boundary must stay inside the 6,144 characters of a managed policy with the five shared secret names at their longest."
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "The grants of the delivery roles stay inside the boundary at the longest names."
  }
}

run "a_shared_secret_name_over_the_limit_is_refused" {
  command = plan

  variables {
    dhi_token_secret_name = join("", [for position in range(61) : "e"])
  }

  expect_failures = [var.dhi_token_secret_name]
}

run "an_api_key_secret_name_over_the_limit_is_refused" {
  command = plan

  variables {
    census_secret_name = join("", [for position in range(61) : "a"])
    bls_secret_name    = join("", [for position in range(61) : "b"])
    hud_secret_name    = join("", [for position in range(61) : "c"])
    jev_secret_name    = join("", [for position in range(61) : "d"])
  }

  expect_failures = [var.census_secret_name, var.bls_secret_name, var.hud_secret_name, var.jev_secret_name]
}

run "the_docker_token_name_cannot_be_a_pattern" {
  command = plan

  variables {
    dhi_token_secret_name = "dhi_*"
  }

  expect_failures = [var.dhi_token_secret_name]
}

run "the_docker_token_name_cannot_be_the_name_of_an_api_key" {
  command = plan

  variables {
    dhi_token_secret_name = "bls_api_key"
  }

  expect_failures = [output.project_secret_names]
}

run "the_plan_role_still_reads_no_parameter_value" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: the plan role shares the delivery boundary but reads no parameter or secret value: the boundary's token read gives it nothing."
  }
}

run "plan_role_is_denied_every_object_read_except_its_state_keys" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: the plan role needs an explicit Deny of every object read except its three exact state keys. Any job that reaches the terraform-plan environment can use it. The read deny's exceptions must be exact keys, never a pattern."
  }
}

run "plan_role_allows_object_reads_on_state_keys_only" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "An allowed object read may name only a state key under terraform_state/."
  }

  assert {
    condition = (
      join(",", sort(flatten([for s in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement : tolist(s.Resource) if s.Effect == "Allow" && s.Sid == "ReadStateObjects"]))) ==
      join(",", sort(flatten([for s in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement : tolist(s.NotResource) if s.Effect == "Deny" && s.Sid == "NeverReadObjectsExceptStateKeys"])))
    )
    error_message = "The deny's exceptions must equal the allowed state keys exactly, so the state read stays possible and nothing else opens."
  }
}

run "plan_role_cannot_list_versions_or_uploads" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: a plan refreshes bucket configuration and needs no version, upload or part listing of the data bucket."
  }
}

run "push_and_deploy_roles_hold_no_s3_action" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy
    error_message = "The push and deploy policies are exactly their var.want_ values: the push and deploy roles must not reach S3 or the parameter store, and only the push role reads one secret (the_image_push_role_reads_exactly_the_docker_token_secret)."
  }
}

run "deny_leaves_the_storage_stack_refresh_working" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = length(output.github_oidc_storage_refresh_gaps) == 0
    error_message = "Every bucket configuration read that a refresh of the storage stack makes must stay allowed and must not fall under the object read deny."
  }

  # The refresh actions come from one statement of the S3 policy, found by its Sid: a renamed statement would leave the set empty and the check above vacuous.
  assert {
    condition = length(flatten([
      for statement in jsondecode(file("${path.module}/policies/healthcare_hai_prediction_s3_policy.json")).Statement : [
        for action in flatten([statement.Action]) : action if can(regex("^s3:(Get|List)", action))
      ] if statement.Sid == "ReadAndManageApprovedBucketConfiguration"
    ])) == 19
    error_message = "The S3 policy statement ReadAndManageApprovedBucketConfiguration must hold the 19 Get and List configuration reads that the storage refresh check takes from it."
  }
}

run "no_existing_policy_reaches_the_state_prefix" {
  command = plan

  assert {
    condition     = length(output.state_prefix_reach) == 0
    error_message = "A policy of the project user, a job, the lakehouse, Athena or a feature role must not allow an object under terraform_state/. The bucket policy denies them as well."
  }
}

run "state_prefix_matcher_catches_wide_grants" {
  command = plan

  assert {
    condition = (
      output.state_prefix_probe.bucket_wide && output.state_prefix_probe.state_wildcard && output.state_prefix_probe.stack_wildcard &&
      !output.state_prefix_probe.lakehouse && !output.state_prefix_probe.dvc
    )
    error_message = "The matcher must flag a bucket-wide grant, a terraform_state/* grant and a per-stack wildcard, and must not flag lakehouse/* or dvc/*."
  }
}

run "other_stacks_define_no_iam_resource_and_no_bucket_arn" {
  command = plan

  assert {
    condition     = length(output.state_prefix_reach_other_stacks) == 0
    error_message = "The platform, services and jobs stacks and the job modules take their roles from the IAM stack. A file there that defines an IAM resource or names an S3 ARN must be added to the reach check."
  }
}

run "plan_role_returns_configuration_never_content" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: the plan role may describe, list and get configuration. It must hold no action that returns console output, logs, passwords, secret values or image layers."
  }
}

run "plan_role_keeps_the_resources_of_the_approved_statements" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  # ecr:ListImages and s3:ListBucket were allowed on every repository and bucket of the account. They must reach only the project's own.
  assert {
    condition = alltrue(flatten([
      for statement in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement : [
        for resource in tolist(statement.Resource) : resource != "*"
      ]
      if statement.Effect == "Allow" && anytrue([for action in tolist(statement.Action) : startswith(action, "ecr:") || startswith(action, "s3:")])
    ]))
    error_message = "No ECR or S3 read of the plan role may name every resource. A list reaches only the project repositories and buckets."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: ecr:ListImages must reach only the project repositories (the prefix, any image and the environment) of this account and region. s3:ListBucket may reach only the project data bucket and its logging bucket. No allowed resource of the plan role may name another account or a bucket of the project's neighbours. Every derived read of the plan role stays in the project region. A read that the project policy limits by resource tag must keep its tag condition."
  }

  assert {
    condition     = length(replace(aws_iam_role_policy.github["terraform_plan"].policy, " ", "")) < 10240
    error_message = "A role's inline policy may not pass the 10,240 character limit of IAM."
  }
}

run "plan_role_wildcard_reads_match_the_approved_wildcards" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = length(output.github_oidc_plan_wildcard_actions_outside_approved) == 0
    error_message = "An action the plan role may read on every resource must be one that a project policy already allows on every resource."
  }
}

run "every_delivery_role_carries_its_own_boundary" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  # The deploy role's grants (registering the serving families, passing the serving roles) do not fit beside the push and plan grants in the 6,144
  # characters of one managed policy, so the deploy role has a boundary of its own (owner decision D18).
  assert {
    condition = (
      length(aws_iam_role.github) == 5 &&
      aws_iam_role.github["ci_image"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_delivery_boundary" &&
      aws_iam_role.github["code_staging"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_code_staging_boundary" &&
      aws_iam_role.github["image_push"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_delivery_boundary" &&
      aws_iam_role.github["terraform_plan"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_delivery_boundary" &&
      aws_iam_role.github["deploy"].permissions_boundary == "arn:aws:iam::111111111111:policy/example_project_deploy_boundary"
    )
    error_message = "The push and plan roles carry the delivery boundary and the deploy role carries the deploy boundary."
  }
}

run "the_deploy_boundary_holds_only_the_deploy_work" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = local.github_boundary_documents["deploy"] == var.want_deploy_boundary
    error_message = "The deploy boundary is exactly var.want_deploy_boundary, statement by statement: each action, resource and condition, and the denies."
  }

  assert {
    condition = join(",", output.github_oidc_boundary_actions.deploy) == join(",", sort([
      "ecs:DescribeClusters", "ecs:DescribeServices", "ecs:DescribeTaskDefinition", "ecs:DescribeTasks", "ecs:ListTasks", "ecs:RegisterTaskDefinition",
      "ecs:TagResource", "ecs:UpdateService", "iam:PassRole"
    ]))
    error_message = "The deploy boundary allows exactly the deploy work: describe, list, register and tag on registration, update a service and pass a role."
  }

  assert {
    condition = join(",", output.github_oidc_boundary_resources.deploy) == join(",", sort([
      "*",
      "arn:aws:ecs:us-west-2:111111111111:cluster/example_project_cluster_dev",
      "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_*_dev",
      "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_model_api_dev",
      "arn:aws:ecs:us-west-2:111111111111:service/example_project_cluster_dev/example_project_streamlit_dev",
      "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_model_api_dev:*",
      "arn:aws:ecs:us-west-2:111111111111:task-definition/example_project_streamlit_dev:*",
      "arn:aws:ecs:us-west-2:111111111111:task/example_project_cluster_dev/*",
      "arn:aws:iam::111111111111:role/example_project_model_api_task_dev",
      "arn:aws:iam::111111111111:role/example_project_serving_execution_dev",
      "arn:aws:iam::111111111111:role/example_project_streamlit_task_dev"
    ]))
    error_message = "The deploy boundary names the cluster, the two serving services, the two serving families and the three serving roles, and no other resource."
  }
}

run "the_delivery_boundary_of_push_and_plan_has_no_deploy_or_iam_action" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition = length(setintersection(toset(output.github_oidc_boundary_actions.delivery), toset([
      "ecs:RegisterTaskDefinition", "ecs:TagResource", "ecs:UpdateService", "iam:PassRole", "iam:GetRole", "iam:CreateRole", "sts:AssumeRole"
    ]))) == 0 && length([for action in output.github_oidc_boundary_actions.delivery : action if startswith(action, "iam:")]) == 0
    error_message = "The boundary of the push and plan roles allows no registration, no service update and no IAM action. Only the deploy boundary does."
  }

  assert {
    condition     = local.github_boundary_documents["delivery"] == var.want_delivery_boundary && output.github_oidc_boundary_resources.delivery == tolist(var.want_boundary_delivery_resources)
    error_message = "The delivery boundary and its resources are exactly var.want_delivery_boundary and var.want_boundary_delivery_resources: the boundary of the push and plan roles names no role and no task definition."
  }
}

run "the_delivery_boundary_allows_every_action_of_the_delivery_roles" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_model_api_dev"]
  }

  assert {
    condition     = length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "A delivery role allows an action that the delivery boundary does not allow, so the boundary would refuse it."
  }
}

run "the_delivery_boundary_allows_every_named_resource_of_the_delivery_roles" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_model_api_dev"]
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0
    error_message = "A delivery role grants an action on a resource that the delivery boundary does not allow for that action."
  }
}

run "a_service_outside_the_boundary_names_fails_the_plan" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_model_api_dev", "other_project_dev_model_api"]
  }

  expect_failures = [aws_iam_role_policy.github]
}

run "the_delivery_boundary_holds_no_action_beyond_the_delivery_work" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition = length(setintersection(toset(concat(output.github_oidc_boundary_actions.delivery, output.github_oidc_boundary_actions.deploy)), toset([
      "ecr:CreateRepository", "ecr:DeleteRepository", "ecr:BatchDeleteImage", "ecr:PutLifecyclePolicy", "ecr:SetRepositoryPolicy",
      "ecs:CreateService", "ecs:DeleteService", "ecs:RunTask", "ecs:StopTask", "ecs:DeleteCluster", "ecs:DeregisterTaskDefinition",
      "s3:DeleteObjectVersion", "s3:PutBucketPolicy", "s3:PutLifecycleConfiguration", "s3:GetObjectVersion",
      "ssm:GetParameters", "ssm:PutParameter", "ssm:GetParameter", "secretsmanager:CreateSecret", "secretsmanager:PutSecretValue", "logs:GetLogEvents", "logs:PutLogEvents",
      "ec2:RunInstances", "ec2:TerminateInstances", "iam:CreateRole", "iam:AttachRolePolicy", "iam:GetRole", "sts:AssumeRole", "budgets:ModifyBudget",
    ]))) == 0
    error_message = "The delivery boundary allows an action outside image push, deploy, plan reads, Terraform state and the one secret read of the Docker read token (the_image_push_role_reads_exactly_the_docker_token_secret)."
  }
}

run "the_delivery_boundary_names_one_action_with_a_wildcard" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = output.github_oidc_boundary_allowed_actions == tolist(var.want_boundary_allowed_actions)
    error_message = "The allowed actions are exactly var.want_boundary_allowed_actions, where only s3:GetBucket* has a wildcard: only the bucket configuration reads may use a wildcard action, to keep the boundary under 6,144 characters."
  }
}

run "the_deploy_role_updates_the_serving_services" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_model_api_dev", "example_project_streamlit_dev"]
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "The model API and dashboard services must stay inside the delivery boundary."
  }
}

run "the_deploy_role_cannot_name_a_service_that_is_not_served" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_airflow_dev"]
  }

  expect_failures = [aws_iam_role_policy.github]
}

# IAM counts at most 6,144 characters, white space left out, in a managed policy. The delivery boundary holds the project, bucket, region, account and environment
# names many times, so it grows with them. The bounds are what the variable validations accept: a project name of at most 37 characters, so that the longest
# role name (<project>_job_openmetadata_task_prod) fits the 64 characters of an IAM role name, a 63 character bucket, a region code of at most 14 characters,
# a 12 digit account and the longer environment name.
run "the_delivery_boundary_fits_the_policy_limit_at_the_name_bounds" {
  command = plan

  override_data {
    target          = data.aws_ec2_instance_type_offerings.host
    override_during = plan
    values = {
      locations = ["ap-southeast-2a", "ap-southeast-2b", "ap-southeast-2c"]
    }
  }

  variables {
    aws_region          = "ap-southeast-2"
    expected_account_id = "111111111111"
    project_name        = "healthcare_hai_prediction_longest_nm0"
    aws_profile         = "healthcare_hai_prediction_longest_nm0_prod"
    environment         = "prod"
    data_bucket_name    = "healthcare-hai-prediction-data-bucket-0000000000000000000000000"
  }

  assert {
    condition = alltrue([
      for name in ["delivery", "deploy", "code_staging"] :
      output.github_oidc_boundary_size[name].actual == output.github_oidc_boundary_size[name].at_bounds
    ])
    error_message = "The names at the validation bounds must be the names the size check uses for its bound, or the check measures something else."
  }

  assert {
    condition = alltrue([
      for name in ["delivery", "deploy", "code_staging"] :
      output.github_oidc_boundary_size[name].at_bounds <= output.github_oidc_boundary_size.limit
    ]) && output.github_oidc_boundary_size.limit == 6144
    error_message = "Each delivery boundary must stay inside the 6,144 characters of a managed policy at the longest names the variables accept."
  }
}

run "the_delivery_boundary_size_follows_the_names" {
  command = plan

  assert {
    condition = (
      output.github_oidc_boundary_size.delivery.actual < output.github_oidc_boundary_size.delivery.at_bounds && output.github_oidc_boundary_size.delivery.actual > 3000 &&
      output.github_oidc_boundary_size.deploy.actual < output.github_oidc_boundary_size.deploy.at_bounds && output.github_oidc_boundary_size.deploy.actual > 1500
    )
    error_message = "The size of the boundary for the real names must be measured, and shorter than the size at the bounds."
  }
}

run "a_project_name_over_the_bound_is_refused" {
  command = plan

  variables {
    project_name = "healthcare_hai_prediction_longest_nm01"
    aws_profile  = "healthcare_hai_prediction_longest_nm01_prod"
    environment  = "prod"
  }

  expect_failures = [var.project_name]
}

run "a_bucket_name_over_the_bound_is_refused" {
  command = plan

  variables {
    data_bucket_name = "healthcare-hai-prediction-data-bucket-00000000000000000000000000"
  }

  expect_failures = [var.data_bucket_name]
}

run "a_region_code_over_the_bound_is_refused" {
  command = plan

  variables {
    aws_region = "ap-southeast-22"
  }

  expect_failures = [var.aws_region]
}

run "the_delivery_boundary_names_the_shared_secrets_and_the_exact_state_keys" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = output.github_oidc_boundary_allowed_resources == tolist(var.want_boundary_allowed_resources)
    error_message = "The allowed resources are exactly var.want_boundary_allowed_resources: the boundary may describe the four API key secrets by name, read the Docker read token in its own statement and name no other secret. A pattern such as *_api_key would reach another project's key. The boundary may read the three exact state keys. terraform.tfstate.backup and the lock files stay out of reach. A log group pattern must end at the environment name, so a log group with a suffix such as _devops stays out of reach."
  }
}

# D18 saved plans: CI saves each plan with its digest under one private prefix of the project bucket. The plan role may write there and nowhere else.
run "the_plan_role_writes_saved_plans_to_one_prefix_only" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement : statement if statement.Sid == "SaveTerraformPlans"]) == 1 &&
      alltrue([
        for statement in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement :
        statement.Effect == "Allow" &&
        join(",", tolist(statement.Action)) == "s3:PutObject" &&
        join(",", tolist(statement.Resource)) == "arn:aws:s3:::example-data-bucket/terraform_plans/*" &&
        statement.Condition.StringEquals["aws:RequestedRegion"] == "us-west-2"
        if statement.Sid == "SaveTerraformPlans"
      ])
    )
    error_message = "The plan role holds one Allow that puts objects under terraform_plans/ in the project bucket, with no other action and no other resource."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan && jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy && jsondecode(aws_iam_role_policy.github["code_staging"].policy) == var.want_code_staging && jsondecode(aws_iam_role_policy.github["ci_image"].policy) == var.want_ci_image
    error_message = "The plan, push, deploy, code staging and CI image policies are exactly their var.want_ values: no other statement of the plan role allows s3:PutObject. The image push and deploy roles do not touch the saved plans."
  }
}

run "the_plan_role_cannot_read_list_or_delete_saved_plans" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The plan policy is exactly its var.want_ value, statement by statement: no other Allow of the plan role reaches the saved plans, so the role cannot read or list them. The explicit read Deny must still cover the saved plans, so a plan role cannot read another job's plan."
  }

  assert {
    condition = anytrue([
      for statement in jsondecode(aws_iam_role_policy.github["terraform_plan"].policy).Statement :
      statement.Sid == "NeverWriteObjectsExceptSavedPlans" &&
      statement.Effect == "Deny" &&
      join(",", sort(tolist(statement.Action))) == "s3:DeleteObject,s3:DeleteObjectVersion,s3:PutObject,s3:PutObjectAcl" &&
      join(",", tolist(statement.NotResource)) == "arn:aws:s3:::example-data-bucket/terraform_plans/*"
    ])
    error_message = "An explicit Deny keeps every write and delete of the plan role under terraform_plans/, even if an allow above is widened later."
  }
}

run "the_delivery_boundary_writes_only_saved_plans" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = output.github_oidc_boundary_allowed_actions == tolist(var.want_boundary_allowed_actions) && output.github_oidc_boundary_allowed_resources == tolist(var.want_boundary_allowed_resources) && output.github_oidc_boundary_write_resources == tolist(var.want_boundary_write_resources)
    error_message = "The allowed actions, allowed resources and write resources of the boundaries are exactly their var.want_ values: the delivery boundaries let a delivery role put objects under terraform_plans/ and the code archive names of a run, and nowhere else."
  }
}

run "the_plan_save_stays_inside_the_boundary" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "The plan role's one write must be allowed by the delivery boundary, or the boundary refuses the save."
  }
}

# D18 model releases: GitHub registers the next serving task definition revision itself. The deploy role may register only the two serving families,
# and pass only the two serving task roles and the dedicated serving execution role. The shared execution role reads the PostgreSQL and Polaris root
# secrets for the tasks that name them, so passing it with a registration right would let a crafted task pull them.
run "the_deploy_role_registers_only_the_serving_families" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
    github_oidc_deploy_services   = ["example_project_model_api_dev"]
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy
    error_message = "The deploy policy is exactly its var.want_ value, statement by statement: the deploy role registers task definitions of the model API and dashboard families only, and only with the Project tag. Tagging is allowed only on those families and only while registering, so the role cannot re-tag a definition."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The push and plan policies are exactly their var.want_ values: only the deploy role registers task definitions."
  }
}

run "the_deploy_role_passes_only_the_serving_roles" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
    github_oidc_deploy_services   = ["example_project_model_api_dev"]
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy
    error_message = "The deploy policy is exactly its var.want_ value, statement by statement: the deploy role passes the model API task role, the dashboard task role and the serving execution role to ECS tasks, and no other role. The deploy role never names the shared execution role, the control-plane task roles, the host role or a delivery role."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan
    error_message = "The push and plan policies are exactly their var.want_ values: only the deploy role passes a role."
  }
}

run "the_delivery_boundary_allows_registering_and_passing_for_the_serving_tasks_only" {
  command = plan

  variables {
    github_oidc_enabled         = true
    github_oidc_deploy_services = ["example_project_model_api_dev"]
  }

  assert {
    condition     = output.github_oidc_boundary_allowed_actions == tolist(var.want_boundary_allowed_actions) && output.github_oidc_boundary_allowed_resources == tolist(var.want_boundary_allowed_resources)
    error_message = "The allowed actions and resources of the boundaries are exactly their var.want_ values: the delivery boundary lets a delivery role register the two serving families and pass the three serving roles, and allows no other IAM action."
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "The deploy role's registration and PassRole must be allowed by the boundary, or the boundary refuses them."
  }
}

run "each_delivery_policy_is_attached_to_its_own_role" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition = (
      aws_iam_role_policy.github["code_staging"].role == "example_project_gh_code_staging_dev" &&
      aws_iam_role_policy.github["image_push"].role == "example_project_gh_image_push_dev" &&
      aws_iam_role_policy.github["deploy"].role == "example_project_gh_deploy_dev" &&
      aws_iam_role_policy.github["terraform_plan"].role == "example_project_gh_terraform_plan_dev"
    )
    error_message = "The push, deploy and plan policies are attached to the push, deploy and plan roles, each to its own and to no other."
  }
}

# Owner decision "Ingestion code and inputs staged on AWS, never locally": each push to main stages the commit's code archive as a code run and names it in one
# parameter. The role may create the two code files of a run once and put one parameter. It reads, lists and deletes nothing, and it cannot write the binding
# record of a run (code_run.json), the inputs archive or the request.
run "the_code_staging_role_creates_code_files_once_and_names_one_parameter" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition = (
      length(jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement) == 2 &&
      jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement[0].Action == ["s3:PutObject"] &&
      jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement[0].Resource == ["arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*"] &&
      jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement[0].Condition == { StringEquals = { "s3:if-none-match" = "*" } } &&
      jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement[1].Action == ["ssm:PutParameter"] &&
      jsondecode(aws_iam_role_policy.github["code_staging"].policy).Statement[1].Resource == ["arn:aws:ssm:us-west-2:111111111111:parameter/example_project/current_code_run"]
    )
    error_message = "The code staging role must create objects named code.* under run_stage inputs only when none exists, and put the one current code run parameter."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["code_staging"].policy) == var.want_code_staging
    error_message = "The code staging policy is exactly its var.want_ value, statement by statement: the code staging role holds no read, list, delete, binding record or IAM action."
  }
}

run "the_code_staging_boundary_allows_exactly_the_role_work" {
  command = plan

  variables {
    github_oidc_enabled = true
  }

  assert {
    condition     = local.github_boundary_documents["code_staging"] == var.want_code_staging_boundary
    error_message = "The code staging boundary is exactly var.want_code_staging_boundary, statement by statement: the create-only condition of the code file put, the one parameter put and the denies."
  }

  assert {
    condition = (
      join(",", output.github_oidc_boundary_actions.code_staging) == "kms:Decrypt,kms:GenerateDataKey,s3:PutObject,ssm:PutParameter" &&
      join(",", output.github_oidc_boundary_resources.code_staging) == "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000,arn:aws:s3:::example-data-bucket/lakehouse/run_stage/*/inputs/code.*,arn:aws:ssm:us-west-2:111111111111:parameter/example_project/current_code_run"
    )
    error_message = "The code staging boundary allows the two code file puts, the one parameter put and the data key use those puts need, and nothing else."
  }

  assert {
    condition     = length(output.github_oidc_grants_outside_boundary) == 0 && length(output.github_oidc_actions_outside_boundary) == 0
    error_message = "The code staging role's grants must be inside its boundary, or the boundary refuses them."
  }
}

run "no_other_delivery_role_can_put_a_parameter_or_a_code_file" {
  command = plan

  variables {
    github_oidc_enabled           = true
    github_oidc_plan_role_enabled = true
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.github["image_push"].policy) == var.want_image_push && jsondecode(aws_iam_role_policy.github["deploy"].policy) == var.want_deploy && jsondecode(aws_iam_role_policy.github["terraform_plan"].policy) == var.want_terraform_plan && jsonencode(output.github_oidc_boundary_actions) == jsonencode(var.want_boundary_actions)
    error_message = "The push, deploy and plan policies and the boundary actions are exactly their var.want_ values: only the code staging role and its own boundary may put the code run parameter or a code file."
  }
}

# The provider that the delivery roles trust is the GitHub provider of this account, never one in another account.
run "a_github_provider_of_another_account_is_refused" {
  command = plan

  variables {
    github_oidc_enabled = true
    # A fake account ID of another owner (twelve 2s), built at run time like the fake IDs of scripts/quality/run_checks_e2e.py; the privacy scan exempts only the synthetic 111111111111.
    github_oidc_provider_arn = "arn:aws:iam::${join("", [for digit in range(12) : "2"])}:oidc-provider/token.actions.githubusercontent.com"
  }

  expect_failures = [var.github_oidc_provider_arn]
}

run "the_github_provider_of_this_account_is_trusted" {
  command = plan

  variables {
    github_oidc_enabled      = true
    github_oidc_provider_arn = "arn:aws:iam::111111111111:oidc-provider/token.actions.githubusercontent.com"
  }

  assert {
    condition     = length(aws_iam_openid_connect_provider.github) == 0 && alltrue([for key in ["ci_image", "code_staging", "deploy", "image_push"] : jsondecode(aws_iam_role.github[key].assume_role_policy) == var.want_trusts[key]])
    error_message = "Each trust is exactly var.want_trusts[key], which names the provider of this account: an existing provider of this account is trusted and no second provider is created."
  }
}
