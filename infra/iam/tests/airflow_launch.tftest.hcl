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

  mock_resource "aws_vpc_endpoint" {
    defaults = { prefix_list_id = "pl-0123456789abcdef0" }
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

override_resource {
  target          = aws_vpc.platform
  override_during = plan
  values          = { id = "vpc-0123456789abcdef0" }
}

override_resource {
  target          = aws_security_group.host
  override_during = plan
  values          = { id = "sg-00000000000000001" }
}

override_resource {
  target          = aws_security_group.job["endpoints"]
  override_during = plan
  values          = { id = "sg-00000000000000004" }
}

override_resource {
  target          = aws_security_group.job["ssm_endpoint"]
  override_during = plan
  values          = { id = "sg-00000000000000005" }
}

override_resource {
  target          = aws_subnet.public
  override_during = plan
  values          = { id = "subnet-0123456789abcdef0" }
}

override_resource {
  target          = aws_iam_role.job["execution"]
  override_during = plan
  values          = { unique_id = "AROEXAMPLEEXECUTION" }
}

override_resource {
  target          = aws_iam_role.job["try_writer"]
  override_during = plan
  values          = { unique_id = "AROEXAMPLETRYWRITER" }
}

override_resource {
  target          = aws_route_table.public
  override_during = plan
  values          = { id = "rtb-0123456789abcdef0" }
}


override_resource {
  target          = aws_iam_role.airflow_launch_task
  override_during = plan
  values          = { unique_id = "AROEXAMPLEAIRFLOWLAUNCH" }
}

override_resource {
  target          = aws_iam_policy.airflow_launch_lineage_read
  override_during = plan
  values          = { arn = "arn:aws:iam::111111111111:policy/example_project_airflow_launch_lineage_dev" }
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
  owner_ip_cidrs             = ["192.0.2.10/32"]
  host_ingress_ports         = [8443]
  airflow_launch_prepared    = true
  want_launch_jobs = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob"  = ["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      },
      {
        Sid       = "TagTasksItStarts"
        Effect    = "Allow"
        Action    = "ecs:TagResource"
        Resource  = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = { StringEquals = { "ecs:CreateAction" = "RunTask" } }
      },
      {
        Sid       = "StopAndDescribeNamedJobTasks"
        Effect    = "Allow"
        Action    = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource  = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = { StringEquals = { "aws:ResourceTag/HaiJob" = ["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] } }
      },
      {
        Sid       = "ListClusterTasks"
        Effect    = "Allow"
        Action    = "ecs:ListTasks"
        Resource  = "*"
        Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" } }
      },
      {
        Sid      = "ListClusterContainerInstances"
        Effect   = "Allow"
        Action   = "ecs:ListContainerInstances"
        Resource = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev"
      },
      {
        Sid       = "DescribeHostJobRevisions"
        Effect    = "Allow"
        Action    = "ecs:DescribeTaskDefinition"
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = "eu-west-1" } }
      },
      {
        Sid       = "DescribeClusterContainerInstances"
        Effect    = "Allow"
        Action    = "ecs:DescribeContainerInstances"
        Resource  = "arn:aws:ecs:eu-west-1:111111111111:container-instance/example_project_cluster_dev/*"
        Condition = { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" } }
      },
      {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      },
      {
        Sid      = "ReadStagedRunRecords"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = ["arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code.sha256"]
      },
      {
        Sid      = "ReadStagedCodeArchive"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code.tar.gz"
      },
      {
        Sid      = "ReadLayerRunRecords"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/*"
      },
      {
        Sid       = "ListLakehouseVersions"
        Effect    = "Allow"
        Action    = "s3:ListBucketVersions"
        Resource  = "arn:aws:s3:::example-project-ci-bucket"
        Condition = { StringLike = { "s3:prefix" = ["lakehouse/*"] } }
      },
      {
        Sid       = "DescribeHostGroup"
        Effect    = "Allow"
        Action    = "autoscaling:DescribeAutoScalingGroups"
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = "eu-west-1" } }
      },
      {
        Sid      = "ReadJobLogs"
        Effect   = "Allow"
        Action   = "logs:GetLogEvents"
        Resource = "arn:aws:logs:eu-west-1:111111111111:log-group:example_project_jobs_dev:log-stream:*"
      },
      {
        Sid    = "ReadLaunchHoldAndApplyLock"
        Effect = "Allow"
        Action = "ssm:GetParameter"
        Resource = [
          "arn:aws:ssm:eu-west-1:111111111111:parameter/healthcare_hai_prediction/host_launch_hold",
          "arn:aws:ssm:eu-west-1:111111111111:parameter/healthcare_hai_prediction/services_apply_lock",
        ]
      },
      {
        Sid      = "ReadCurrentCodeRun"
        Effect   = "Allow"
        Action   = "ssm:GetParameter"
        Resource = "arn:aws:ssm:eu-west-1:111111111111:parameter/example_project/current_code_run"
      },
    ]
  }
  want_launch_records = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "WriteLaunchRecordsOnce"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*"
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid       = "ReplaceDecisionRecords"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*/decision.json"
        Condition = { Null = { "s3:if-match" = "false" } }
      },
      {
        Sid      = "ReadLaunchRecords"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*"
      },
      {
        Sid       = "ListLaunchRecords"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = "arn:aws:s3:::example-project-ci-bucket"
        Condition = { StringLike = { "s3:prefix" = ["lakehouse/launch_records/*"] } }
      },
    ]
  }
}

run "airflow_launch_is_off_by_default" {
  command = plan

  variables {
    airflow_launch_prepared = false
  }

  assert {
    condition = (
      length(aws_iam_role.airflow_launch_task) == 0 && length(aws_iam_role_policy.airflow_launch_jobs) == 0 &&
      length(aws_iam_role_policy.airflow_launch_records) == 0 && length(aws_iam_role_policy.airflow_launch_requests) == 0 && length(aws_iam_policy.airflow_launch_lineage_read) == 0 &&
      length(aws_iam_role_policy_attachment.airflow_launch_lineage_read) == 0 &&
      length(aws_iam_role_policy.airflow_launch_bronze_record) == 0 && length(aws_iam_role_policy.airflow_launch_code_runs) == 0 &&
      length(aws_iam_role_policy.airflow_launch_drift_records) == 0 && output.airflow_launch_roles == {}
    )
    error_message = "Without airflow_launch_prepared the IAM root adds no launch role and no launch grant."
  }
}

run "airflow_launch_role_is_narrow" {
  command = plan

  assert {
    condition = (
      aws_iam_role.airflow_launch_task[0].name == "example_project_airflow_launch_task_dev" &&
      aws_iam_role.airflow_launch_task[0].assume_role_policy == local.ecs_tasks_trust &&
      aws_iam_role.airflow_launch_task[0].max_session_duration == 3600 &&
      lookup(coalesce(aws_iam_role.airflow_launch_task[0].tags, {}), "Project", "") == "example_project" &&
      aws_iam_role_policy.airflow_launch_jobs[0].role == aws_iam_role.airflow_launch_task[0].name &&
      aws_iam_role_policy.airflow_launch_records[0].role == aws_iam_role.airflow_launch_task[0].name
    )
    error_message = "The launch role carries the project prefix, the ECS task trust, a one hour session cap and the Project tag, and every grant sits on this role only."
  }

  assert {
    condition     = jsonencode(output.airflow_launch_roles["airflow_launch_task"].families) == jsonencode(["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]) && output.airflow_launch_roles["airflow_launch_task"].record_prefix == "lakehouse/launch_records/"
    error_message = "The output names the role, the families and the record prefix, so the services stack and the owner read the same values."
  }
}

run "default_family_is_the_train_hosts_only" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Sid == "RunNamedHostJobs" &&
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Resource == ["arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*", "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*", "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*", "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*", "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*", "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*"] &&
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Condition.StringEquals["aws:RequestTag/HaiJob"] == ["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
    )
    error_message = "Without other families the run grant names the training host definitions (train and the five training families beside it) and their tags only, and no Fargate definition."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "PassNamedJobRoles"][0] == [
        "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
        "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
      ]
    )
    error_message = "The pass grant names the execution role and the train task role only."
  }
}

run "named_families_widen_the_grant_by_name_only" {
  command = plan

  variables {
    airflow_launch_families = ["gold", "silver", "train"]
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Resource == [
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_gold_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_silver_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
      ] &&
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Condition.StringEquals["aws:RequestTag/HaiJob"] == ["gold", "silver", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "PassNamedJobRoles"][0] == [
        "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
        "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_silver_task_dev",
      ]
    )
    error_message = "Each named family adds its own host definition, its own tag and its own task role, and nothing else."
  }
}

run "every_family_passes_its_own_role_and_no_other" {
  command = plan

  variables {
    airflow_launch_families = ["bronze", "drift", "features", "gold", "metadata", "promote", "serve", "silver", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_bronze_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_drift_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m3_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m6_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_gold_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_metadata_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_promote_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_serve_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_silver_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob" = [
              "bronze",
              "drift",
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "gold",
              "metadata",
              "promote",
              "serve",
              "silver",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = {
            "aws:ResourceTag/HaiJob" = [
              "bronze",
              "drift",
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "gold",
              "metadata",
              "promote",
              "serve",
              "silver",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
          }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_drift_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_openmetadata_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_serve_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_features_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_silver_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "PassNamedJobRoles"][0] == [
        "arn:aws:iam::111111111111:role/example_project_job_drift_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
        "arn:aws:iam::111111111111:role/example_project_job_openmetadata_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_serve_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_features_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_silver_task_dev",
      ] &&
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    )
    error_message = "All nine families, the six model sets (the features task role) and the five training families (the training task role) pass the execution role and eight task roles (promote reuses train), and every run grant names a host definition."
  }
}

run "the_launch_role_never_passes_itself_or_a_control_role" {
  command = plan

  variables {
    airflow_launch_families = ["bronze", "drift", "features", "gold", "metadata", "promote", "serve", "silver", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_bronze_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_drift_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m3_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m6_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_gold_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_metadata_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_promote_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_serve_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_silver_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob" = [
              "bronze",
              "drift",
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "gold",
              "metadata",
              "promote",
              "serve",
              "silver",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = {
            "aws:ResourceTag/HaiJob" = [
              "bronze",
              "drift",
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "gold",
              "metadata",
              "promote",
              "serve",
              "silver",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
          }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_drift_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_openmetadata_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_serve_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_features_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_silver_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    error_message = "With all nine families the jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, each whole: the pass grant names the job execution role and the job task roles and never the launch role, the host execution role or the control plane role."
  }
}

run "no_statement_holds_a_wildcard_action_or_resource_except_the_task_list_and_the_revision_read" {
  command = plan

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == var.want_launch_jobs
    error_message = "The jobs policy is exactly var.want_launch_jobs, statement by statement. Only the task list, the revision read and the host group read take a resource wildcard. The container instance list names the cluster ARN. No action is a wildcard."
  }

  # ecs:DescribeTaskDefinition takes no resource-level permission, so the preflight's read of the latest host revision (host launch capacity binding)
  # names "*". It is that one read action, held to the stack's region.
  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "DescribeHostJobRevisions"][0] == "ecs:DescribeTaskDefinition" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "DescribeHostJobRevisions"][0] == "*" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition if statement.Sid == "DescribeHostJobRevisions"][0] == { StringEquals = { "aws:RequestedRegion" = "eu-west-1" } }
    )
    error_message = "The revision read is ecs:DescribeTaskDefinition alone, on the only resource the action takes, in the stack's region."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == var.want_launch_jobs
    error_message = "No statement takes the whole bucket: the jobs policy is exactly var.want_launch_jobs."
  }
}

run "every_statement_but_the_reads_has_a_condition" {
  command = plan

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == var.want_launch_jobs
    error_message = "The jobs policy is exactly var.want_launch_jobs, conditions included. Each launch, stop, describe, task list and pass grant carries a condition. Only the reads of run records, the code archive, logs and parameters and the container instance list, which names the cluster ARN, go without one."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition.ArnEquals["ecs:cluster"] if statement.Sid == "RunNamedHostJobs"][0] == "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition["ForAllValues:StringEquals"]["aws:TagKeys"] if statement.Sid == "RunNamedHostJobs"][0] == ["Project", "HaiJob"] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition.StringEquals["iam:PassedToService"] if statement.Sid == "PassNamedJobRoles"][0] == "ecs-tasks.amazonaws.com"
    )
    error_message = "The run grant is bound to the cluster, the Project tag and exactly the two tag keys, and the pass grant to ECS tasks."
  }
}

run "the_acceptance_report_reads_run_records_lists_lakehouse_versions_and_describes_the_host_group" {
  command = plan

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ReadLayerRunRecords"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ReadLayerRunRecords"][0] == "s3:GetObject" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ReadLayerRunRecords"][0] == "arn:aws:s3:::example-project-ci-bucket/lakehouse/layer_runs/*" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Effect if statement.Sid == "ReadLayerRunRecords"][0] == "Allow"
    )
    error_message = "The run record read is s3:GetObject alone on the objects below lakehouse/layer_runs/."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ReadStagedCodeArchive"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ReadStagedCodeArchive"][0] == "s3:GetObject" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ReadStagedCodeArchive"][0] == "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code.tar.gz" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Effect if statement.Sid == "ReadStagedCodeArchive"][0] == "Allow"
    )
    error_message = "The code archive read is s3:GetObject alone on the staged code.tar.gz of a run, which the acceptance report checks against code.sha256."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ListLakehouseVersions"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ListLakehouseVersions"][0] == "s3:ListBucketVersions" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ListLakehouseVersions"][0] == "arn:aws:s3:::example-project-ci-bucket" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition if statement.Sid == "ListLakehouseVersions"][0] == { StringLike = { "s3:prefix" = ["lakehouse/*"] } }
    )
    error_message = "The version listing is s3:ListBucketVersions alone on the data bucket, limited by s3:prefix to lakehouse/."
  }

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "DescribeHostGroup"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "DescribeHostGroup"][0] == "autoscaling:DescribeAutoScalingGroups" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "DescribeHostGroup"][0] == "*" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition if statement.Sid == "DescribeHostGroup"][0] == { StringEquals = { "aws:RequestedRegion" = "eu-west-1" } }
    )
    error_message = "The host group read is autoscaling:DescribeAutoScalingGroups alone, on the only resource the action takes, in the stack's region."
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy) == var.want_launch_records &&
      jsondecode(aws_iam_role_policy.airflow_launch_code_runs[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ReadCodeRunBindings"
            Effect   = "Allow"
            Action   = "s3:GetObject"
            Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
          },
          {
            Sid       = "BindCodeRunsOnce"
            Effect    = "Allow"
            Action    = "s3:PutObject"
            Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
            Condition = { StringEquals = { "s3:if-none-match" = "*" } }
          },
          {
            Sid      = "ListCodeRunBindings"
            Effect   = "Allow"
            Action   = "s3:ListBucket"
            Resource = "arn:aws:s3:::example-project-ci-bucket"
            Condition = {
              StringLike = { "s3:prefix" = ["lakehouse/run_stage/*/inputs/code_run.json", "lakehouse/run_stage/*/inputs/code.sha256"] }
            }
          },
        ]
      }
    )
    error_message = "The three acceptance report reads sit in the one launch jobs policy and in no other policy of the role."
  }
}

run "stop_and_describe_need_the_job_tag" {
  command = plan

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition.StringEquals["aws:ResourceTag/HaiJob"] if statement.Sid == "StopAndDescribeNamedJobTasks"][0] == ["train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "StopAndDescribeNamedJobTasks"][0] == ["ecs:StopTask", "ecs:DescribeTasks"] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "StopAndDescribeNamedJobTasks"][0] == "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
    )
    error_message = "Stop and describe apply to tasks of the cluster that carry a named job tag only, so service tasks are out of reach."
  }
}

run "container_instance_checks_stay_in_the_cluster" {
  command = plan

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ListClusterContainerInstances"][0] == "ecs:ListContainerInstances" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ListClusterContainerInstances"][0] == "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" &&
      !anytrue([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : can(statement.Condition) if statement.Sid == "ListClusterContainerInstances"]) &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "DescribeClusterContainerInstances"][0] == "ecs:DescribeContainerInstances" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "DescribeClusterContainerInstances"][0] == "arn:aws:ecs:eu-west-1:111111111111:container-instance/example_project_cluster_dev/*" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Condition if statement.Sid == "DescribeClusterContainerInstances"][0] == { ArnEquals = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" } }
    )
    error_message = "The fit check lists the container instances on the project cluster ARN (AWS supplies no ecs:cluster key for that call, so the statement holds no condition) and describes those of the cluster, with no action beyond those two."
  }
}

run "run_records_and_log_reads_are_exact_objects" {
  command = plan

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ReadStagedRunRecords"][0] == [
        "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code.sha256",
      ] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ReadStagedRunRecords"][0] == "s3:GetObject"
    )
    error_message = "The launch role reads the staged code digest of a run and no other object, with one get action."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ReadJobLogs"][0] == "arn:aws:logs:eu-west-1:111111111111:log-group:example_project_jobs_dev:log-stream:*"
    )
    error_message = "The launch role reads exactly the log streams of the jobs log group."
  }
}

run "no_grant_reads_a_parameter_beside_the_host_cap_hold_and_lock" {
  command = plan

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == var.want_launch_jobs && jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy) == var.want_launch_records
    error_message = "The jobs and records policies are exactly var.want_launch_jobs and var.want_launch_records: the launch role reads no Parameter Store value but the launch hold, the apply lock and the current code run."
  }
}

run "launch_role_reads_only_the_launch_hold_and_the_apply_lock" {
  command = plan

  # The host job cap is an Airflow container setting (Nov 11 2026), so the launch role reads no parameter for it. What stays: one read of the launch hold and
  # one of the apply lock, no batch read, no write and no other name.
  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ReadLaunchHoldAndApplyLock"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "ReadLaunchHoldAndApplyLock"][0] == ["arn:aws:ssm:eu-west-1:111111111111:parameter/healthcare_hai_prediction/host_launch_hold", "arn:aws:ssm:eu-west-1:111111111111:parameter/healthcare_hai_prediction/services_apply_lock"] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Action if statement.Sid == "ReadLaunchHoldAndApplyLock"][0] == "ssm:GetParameter" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Effect if statement.Sid == "ReadLaunchHoldAndApplyLock"][0] == "Allow"
    )
    error_message = "The launch role reads exactly the launch hold and apply lock parameters, with ssm:GetParameter only."
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == var.want_launch_jobs
    error_message = "The jobs policy is exactly var.want_launch_jobs: no statement of the launch role names the parameter that carried the host job cap until the cap became an Airflow container setting."
  }
}

# A scheduled publisher run takes its code from the code run CI staged last: one read of /<project>/current_code_run, no wildcard and no
# write. CI writes it (the code staging role).
run "launch_role_reads_exactly_the_current_code_run_parameter" {
  command = plan

  assert {
    condition = (
      length([for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ReadCurrentCodeRun"]) == 1 &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement if statement.Sid == "ReadCurrentCodeRun"][0] == {
        Sid      = "ReadCurrentCodeRun"
        Effect   = "Allow"
        Action   = "ssm:GetParameter"
        Resource = "arn:aws:ssm:eu-west-1:111111111111:parameter/example_project/current_code_run"
      }
    )
    error_message = "The launch role reads the one current code run parameter with ssm:GetParameter and nothing else under the project folder."
  }

  assert {
    condition     = [for policy in aws_iam_role_policy.airflow_launch_records : jsondecode(policy.policy)] == [var.want_launch_records]
    error_message = "The records policy is exactly var.want_launch_records: only the jobs policy of the launch role names the current code run parameter."
  }
}

run "launch_hold_grant_follows_the_named_parameter" {
  command = plan

  variables {
    host_launch_hold_parameter_name = "/example_project/launch_hold"
    launch_jobs_changes = {
      ReadLaunchHoldAndApplyLock = {
        Sid    = "ReadLaunchHoldAndApplyLock"
        Effect = "Allow"
        Action = "ssm:GetParameter"
        Resource = [
          "arn:aws:ssm:eu-west-1:111111111111:parameter/example_project/launch_hold",
          "arn:aws:ssm:eu-west-1:111111111111:parameter/healthcare_hai_prediction/services_apply_lock",
        ]
      }
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    error_message = "The jobs policy is the default with the parameter read of var.launch_jobs_changes, whole: the launch role reads the launch hold the services apply command writes, by its parameter name."
  }
}

run "launch_records_are_written_once_under_their_prefix" {
  command = plan

  assert {
    condition = jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy).Statement == [
      {
        Sid       = "WriteLaunchRecordsOnce"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*"
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid       = "ReplaceDecisionRecords"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*/decision.json"
        Condition = { Null = { "s3:if-match" = "false" } }
      },
      {
        Sid      = "ReadLaunchRecords"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/launch_records/*"
      },
      {
        Sid       = "ListLaunchRecords"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = "arn:aws:s3:::example-project-ci-bucket"
        Condition = { StringLike = { "s3:prefix" = ["lakehouse/launch_records/*"] } }
      },
    ]
    error_message = "A launch record is created with a conditional write that fails when the object exists, is read back, is listed under the record prefix only, is replaced only for the decision record of a run and only with a version check, and is never deleted."
  }
}

run "the_record_prefix_follows_the_variable" {
  command = plan

  variables {
    airflow_launch_record_prefix = "example/records/"
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy).Statement : statement.Resource][0] == "arn:aws:s3:::example-project-ci-bucket/example/records/*" &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy).Statement : statement.Resource][2] == "arn:aws:s3:::example-project-ci-bucket/example/records/*" &&
      jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy).Statement[3].Condition.StringLike["s3:prefix"] == ["example/records/*"] &&
      jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy).Statement[1].Resource == "arn:aws:s3:::example-project-ci-bucket/example/records/*/decision.json" &&
      output.airflow_launch_roles["airflow_launch_task"].record_prefix == "example/records/"
    )
    error_message = "The record grants, the list condition and the output follow the record prefix variable."
  }
}

run "no_request_grant_without_the_bronze_family" {
  command = plan

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_requests) == 0
    error_message = "Without the bronze family the launch role holds no read grant on a staged request."
  }
}

run "the_serve_family_adds_no_request_read" {
  command = plan

  variables {
    airflow_launch_families = ["promote", "serve", "train"]
  }

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_requests) == 0
    error_message = "The serve family deploys from the closed launch request, so it adds no staged request read to the launch role."
  }
}

run "the_bronze_family_alone_adds_the_bronze_request_only" {
  command = plan

  variables {
    airflow_launch_families = ["bronze", "serve", "train"]
  }

  assert {
    condition = (
      aws_iam_role_policy.airflow_launch_requests[0].role == aws_iam_role.airflow_launch_task[0].name &&
      jsondecode(aws_iam_role_policy.airflow_launch_requests[0].policy).Statement == [
        {
          Sid      = "ReadStagedRequests"
          Effect   = "Allow"
          Action   = "s3:GetObject"
          Resource = ["arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/bronze_request.json"]
        }
      ]
    )
    error_message = "The bronze family adds one get action on the staged bronze request key alone, whatever other families the role may start."
  }
}

run "the_publisher_family_starts_its_host_task_and_reads_its_staged_request" {
  command = plan

  variables {
    airflow_launch_families = ["publisher", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_publisher_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob"  = ["publisher", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = { "aws:ResourceTag/HaiJob" = ["publisher", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_publisher_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] } &&
      jsondecode(aws_iam_role_policy.airflow_launch_requests[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ReadStagedRequests"
            Effect   = "Allow"
            Action   = "s3:GetObject"
            Resource = ["arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/publisher_request.json"]
          },
        ]
      }
    )
    error_message = "The jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, and the request policy is one read, each whole. The publisher family runs only the publisher host definition, passes the publisher task role and reads the staged publisher_request.json, which orchestration/publisher_launch.py checks before the launch."
  }
}

run "the_bronze_stage_family_starts_its_host_task_and_adds_no_object_grant" {
  command = plan

  variables {
    airflow_launch_families = ["bronze_stage", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_bronze_stage_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob"  = ["bronze_stage", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = { "aws:ResourceTag/HaiJob" = ["bronze_stage", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    )
    error_message = "The jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, each whole. The bronze stage family runs only its own host definition and passes the bronze writer role, which its task runs under."
  }

  assert {
    condition = (
      length(aws_iam_role_policy.airflow_launch_requests) == 0 && length(aws_iam_role_policy.airflow_launch_bronze_record) == 0 &&
      jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy) == var.want_launch_records &&
      jsondecode(aws_iam_role_policy.airflow_launch_code_runs[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid      = "ReadCodeRunBindings"
            Effect   = "Allow"
            Action   = "s3:GetObject"
            Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
          },
          {
            Sid       = "BindCodeRunsOnce"
            Effect    = "Allow"
            Action    = "s3:PutObject"
            Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
            Condition = { StringEquals = { "s3:if-none-match" = "*" } }
          },
          {
            Sid      = "ListCodeRunBindings"
            Effect   = "Allow"
            Action   = "s3:ListBucket"
            Resource = "arn:aws:s3:::example-project-ci-bucket"
            Condition = {
              StringLike = { "s3:prefix" = ["lakehouse/run_stage/*/inputs/code_run.json", "lakehouse/run_stage/*/inputs/code.sha256"] }
            }
          },
        ]
      } &&
      jsondecode(aws_iam_policy.airflow_launch_lineage_read[0].policy) == {
        Version = "2012-10-17"
        Statement = [
          {
            Sid    = "ReadLayerRunLineageRecords"
            Effect = "Allow"
            Action = "s3:GetObject"
            Resource = [
              "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/silver/*/table_inputs.json",
              "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/gold/*/table_inputs.json",
              "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/features/*/table_inputs.json",
            ]
          },
          {
            Sid      = "ListResearchRecordNames"
            Effect   = "Allow"
            Action   = "s3:ListBucket"
            Resource = "arn:aws:s3:::example-project-ci-bucket"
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
      }
    )
    error_message = "The records, code run and lineage policies are exactly the default ones and the jobs policy differs only in its run, stop and pass statements: the bronze stage family adds no read or write of the staged request or the inventory to the launch role: the stage job writes them under the bronze writer role, and only the bronze family reads the request."
  }
}

run "the_source_objects_family_starts_its_host_task_under_the_bronze_writer_role_and_adds_no_object_grant" {
  command = plan

  variables {
    airflow_launch_families = ["source_objects"]
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Resource == [
        "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_source_objects_host_dev:*",
      ] &&
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "PassNamedJobRoles"][0] == [
        "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
        "arn:aws:iam::111111111111:role/example_project_job_write_bronze_task_dev",
      ]
    )
    error_message = "The source_objects family runs only its own host definition and passes the bronze writer role, which its task runs under."
  }

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_requests) == 0 && length(aws_iam_role_policy.airflow_launch_bronze_record) == 0
    error_message = "The source_objects family reads no staged request and no bronze run record, so it adds neither grant to the launch role."
  }
}

run "no_bronze_record_grant_without_the_bronze_family" {
  command = plan

  variables {
    airflow_launch_families = ["serve", "train"]
  }

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_bronze_record) == 0
    error_message = "Without the bronze family the launch role holds no read grant on a bronze run record."
  }
}

run "the_bronze_family_reads_only_the_bronze_run_record" {
  command = plan

  variables {
    airflow_launch_families = ["bronze", "train"]
  }

  assert {
    condition = (
      aws_iam_role_policy.airflow_launch_bronze_record[0].role == aws_iam_role.airflow_launch_task[0].name &&
      jsondecode(aws_iam_role_policy.airflow_launch_bronze_record[0].policy).Statement == [
        {
          Sid      = "ReadBronzeRunRecords"
          Effect   = "Allow"
          Action   = "s3:GetObject"
          Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/bronze_runs/*/check.json"
        }
      ]
    )
    error_message = "The bronze family adds one get action on the run record name lakehouse/bronze_runs/<run>/check.json of the data bucket, with no list and no other key."
  }
}

run "every_launch_role_binds_code_runs_once" {
  command = plan

  assert {
    condition = (
      aws_iam_role_policy.airflow_launch_code_runs[0].role == aws_iam_role.airflow_launch_task[0].name &&
      jsondecode(aws_iam_role_policy.airflow_launch_code_runs[0].policy).Statement == [
        {
          Sid      = "ReadCodeRunBindings"
          Effect   = "Allow"
          Action   = "s3:GetObject"
          Resource = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
        },
        {
          Sid       = "BindCodeRunsOnce"
          Effect    = "Allow"
          Action    = "s3:PutObject"
          Resource  = "arn:aws:s3:::example-project-ci-bucket/lakehouse/run_stage/*/inputs/code_run.json"
          Condition = { StringEquals = { "s3:if-none-match" = "*" } }
        },
        {
          Sid       = "ListCodeRunBindings"
          Effect    = "Allow"
          Action    = "s3:ListBucket"
          Resource  = "arn:aws:s3:::example-project-ci-bucket"
          Condition = { StringLike = { "s3:prefix" = ["lakehouse/run_stage/*/inputs/code_run.json", "lakehouse/run_stage/*/inputs/code.sha256"] } }
        },
      ]
    )
    error_message = "Every launch role reads the code run binding of a run, creates it once and allows list requests only with the binding or code digest key as prefix, so a missing binding or digest reads as absent; nothing else of the staged inputs."
  }
}

run "no_drift_record_read_without_the_drift_family" {
  command = plan

  variables {
    airflow_launch_families = ["promote", "serve", "train"]
  }

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_drift_records) == 0
    error_message = "Without the drift family the launch role reads no drift record."
  }
}

run "the_drift_family_reads_only_the_drift_records" {
  command = plan

  variables {
    airflow_launch_families = ["drift", "promote", "serve", "train"]
  }

  assert {
    condition = (
      aws_iam_role_policy.airflow_launch_drift_records[0].role == aws_iam_role.airflow_launch_task[0].name &&
      jsondecode(aws_iam_role_policy.airflow_launch_drift_records[0].policy).Statement == [
        {
          Sid      = "ReadDriftRecords"
          Effect   = "Allow"
          Action   = ["s3:GetObject"]
          Resource = "arn:aws:s3:::example-project-ci-bucket/drift/*"
        }
      ]
    )
    error_message = "The drift family adds one get action on the drift records of the data bucket to the launch role, for the drift DAG's decision: no list, no write and no other prefix."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement : statement.Resource if statement.Sid == "PassNamedJobRoles"][0] == [
        "arn:aws:iam::111111111111:role/example_project_job_drift_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
        "arn:aws:iam::111111111111:role/example_project_job_serve_task_dev",
        "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
      ] &&
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy).Statement[0].Condition.StringEquals["aws:RequestTag/HaiJob"] == ["drift", "promote", "serve", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] &&
      length(aws_iam_role_policy.airflow_launch_requests) == 0
    )
    error_message = "The four families of the Airflow DAG launches pass the drift, serve and train task roles (promote reuses the train role) with the execution role, tag their four jobs and read no staged request."
  }
}

run "the_control_plane_role_gains_no_launch_grant" {
  command = plan

  variables {
    airflow_launch_families          = ["drift", "promote", "serve", "train"]
    drift_prepared                   = true
    job_endpoints_enabled            = true
    drift_mlflow_admin_password_name = "/example_project/mlflow_admin_password"
  }

  assert {
    condition = alltrue([
      for policy in concat(
        aws_iam_role_policy.airflow_launch_jobs, aws_iam_role_policy.airflow_launch_records, aws_iam_role_policy.airflow_launch_requests,
        aws_iam_role_policy.airflow_launch_code_runs, aws_iam_role_policy.airflow_launch_drift_records,
      ) : policy.role == aws_iam_role.airflow_launch_task[0].name
    ])
    error_message = "Every launch grant sits on the launch role; the control-plane role of the other Airflow services gains none."
  }

  assert {
    condition     = aws_iam_role_policy.drift_records_read[0].role == aws_iam_role.control_plane_task.name && jsondecode(aws_iam_role_policy.drift_records_read[0].policy).Statement == jsondecode(aws_iam_role_policy.airflow_launch_drift_records[0].policy).Statement
    error_message = "The launch role reads the drift records with the same document as the drift stack's read, and the control-plane read stays as it was."
  }
}

run "unknown_family_is_refused" {
  command = plan

  variables {
    airflow_launch_families = ["train", "write_gold"]
  }

  expect_failures = [var.airflow_launch_families]
}

run "duplicate_family_is_refused" {
  command = plan

  variables {
    airflow_launch_families = ["train", "train"]
  }

  expect_failures = [var.airflow_launch_families]
}

run "no_family_is_refused_while_prepared" {
  command = plan

  variables {
    airflow_launch_families = []
  }

  expect_failures = [var.airflow_launch_families]
}

run "record_prefix_with_a_leading_slash_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = "/lakehouse/launch_records/"
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "record_prefix_without_a_trailing_slash_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = "lakehouse/launch_records"
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "record_prefix_with_a_wildcard_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = "lakehouse/*/"
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "record_prefix_with_a_parent_step_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = "lakehouse/../"
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "empty_record_prefix_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = ""
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "record_prefix_with_a_policy_variable_is_refused" {
  command = plan

  variables {
    airflow_launch_record_prefix = "records/$${aws:username}/"
  }

  expect_failures = [var.airflow_launch_record_prefix]
}

run "without_the_promote_family_the_launch_role_reads_no_research_record" {
  command = plan

  variables {
    airflow_launch_families = ["drift", "serve", "train"]
  }

  assert {
    condition     = length(aws_iam_role_policy.airflow_launch_research_records) == 0
    error_message = "Without the promote family the launch role reads no research record."
  }
}

run "the_promote_family_reads_only_the_research_records" {
  command = plan

  variables {
    airflow_launch_families = ["drift", "promote", "serve", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_drift_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_promote_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_serve_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob"  = ["drift", "promote", "serve", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = {
            "aws:ResourceTag/HaiJob" = ["drift", "promote", "serve", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
          }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_drift_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_serve_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition = (
      aws_iam_role_policy.airflow_launch_research_records[0].role == aws_iam_role.airflow_launch_task[0].name &&
      jsondecode(aws_iam_role_policy.airflow_launch_research_records[0].policy).Statement == [
        {
          Sid      = "ReadResearchRecords"
          Effect   = "Allow"
          Action   = ["s3:GetObject"]
          Resource = "arn:aws:s3:::example-project-ci-bucket/research/*"
        }
      ]
    )
    error_message = "The promote family adds one get action on the research records of the data bucket to the launch role, for the research DAG's chain: no list, no write and no other prefix."
  }

  assert {
    condition     = !contains(keys(local.airflow_launch_policy_values), "ALERTS_TOPIC_ARN") && jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] } && jsondecode(aws_iam_role_policy.airflow_launch_records[0].policy) == var.want_launch_records
    error_message = "The jobs policy differs from the default only in its run, stop and pass statements and the records policy is the default, each whole: the launch role gains no notification action: only the promote task's own role publishes the owner notice."
  }
}

run "the_features_and_train_families_bring_their_model_families" {
  command = plan

  variables {
    airflow_launch_families = ["features", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m3_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_features_m6_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob" = [
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = {
            "aws:ResourceTag/HaiJob" = [
              "features",
              "features_m1",
              "features_m2",
              "features_m3",
              "features_m4",
              "features_m5",
              "features_m6",
              "train",
              "train_m1",
              "train_m2",
              "train_m4",
              "train_m5",
              "train_m6",
            ]
          }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_features_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition = (
      jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    )
    error_message = "The jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, each whole: a launch role that may start the features family may also start its six model set families, and one that may start train its five training families (the same features or training task role) and no other."
  }
}

run "without_the_train_family_no_training_family_is_granted" {
  command = plan

  variables {
    airflow_launch_families = ["gold"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid      = "RunNamedHostJobs"
        Effect   = "Allow"
        Action   = "ecs:RunTask"
        Resource = ["arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_gold_host_dev:*"]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals                = { "aws:RequestTag/HaiJob" = ["gold"], "aws:RequestTag/Project" = "example_project" }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid       = "StopAndDescribeNamedJobTasks"
        Effect    = "Allow"
        Action    = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource  = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = { StringEquals = { "aws:ResourceTag/HaiJob" = ["gold"] } }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    error_message = "The jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, each whole. Without the train family no training host definition is granted."
  }
}

run "without_the_features_family_no_model_set_is_granted" {
  command = plan

  variables {
    airflow_launch_families = ["gold", "train"]
    launch_jobs_changes = {
      RunNamedHostJobs = {
        Sid    = "RunNamedHostJobs"
        Effect = "Allow"
        Action = "ecs:RunTask"
        Resource = [
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_gold_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m1_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m2_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m4_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m5_host_dev:*",
          "arn:aws:ecs:eu-west-1:111111111111:task-definition/example_project_job_train_m6_host_dev:*",
        ]
        Condition = {
          ArnEquals                   = { "ecs:cluster" = "arn:aws:ecs:eu-west-1:111111111111:cluster/example_project_cluster_dev" }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["Project", "HaiJob"] }
          StringEquals = {
            "aws:RequestTag/HaiJob"  = ["gold", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"]
            "aws:RequestTag/Project" = "example_project"
          }
        }
      }
      StopAndDescribeNamedJobTasks = {
        Sid      = "StopAndDescribeNamedJobTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = "arn:aws:ecs:eu-west-1:111111111111:task/example_project_cluster_dev/*"
        Condition = {
          StringEquals = { "aws:ResourceTag/HaiJob" = ["gold", "train", "train_m1", "train_m2", "train_m4", "train_m5", "train_m6"] }
        }
      }
      PassNamedJobRoles = {
        Sid    = "PassNamedJobRoles"
        Effect = "Allow"
        Action = "iam:PassRole"
        Resource = [
          "arn:aws:iam::111111111111:role/example_project_job_execution_dev",
          "arn:aws:iam::111111111111:role/example_project_job_train_task_dev",
          "arn:aws:iam::111111111111:role/example_project_job_write_gold_task_dev",
        ]
        Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } }
      }
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.airflow_launch_jobs[0].policy) == { Version = "2012-10-17", Statement = [for statement in var.want_launch_jobs.Statement : try(var.launch_jobs_changes[statement.Sid], statement)] }
    error_message = "The jobs policy is the default with the run, stop and pass statements of var.launch_jobs_changes, each whole. The model set families come only with the features family."
  }
}

run "launch_role_reads_only_the_lineage_records_of_layer_runs" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_iam_policy.airflow_launch_lineage_read[0].policy).Statement == [
        {
          Sid    = "ReadLayerRunLineageRecords"
          Effect = "Allow"
          Action = "s3:GetObject"
          Resource = [
            "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/silver/*/table_inputs.json",
            "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/gold/*/table_inputs.json",
            "arn:aws:s3:::example-project-ci-bucket/metadata/dbt/features/*/table_inputs.json",
          ]
        },
        {
          Sid      = "ListResearchRecordNames"
          Effect   = "Allow"
          Action   = "s3:ListBucket"
          Resource = "arn:aws:s3:::example-project-ci-bucket"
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
    )
    error_message = "The managed policy of the launch role reads only the per-table inputs record that the lineage of a layer run rebuilds its events from and writes nothing. It lists only the exact names of the research records that the scheduler reads: a research run ID of each length, the kinds research, canary, notice and notice_final and one character for the type. The pin, pin claim and output records come from ReadLayerRunRecords."
  }

  assert {
    condition = (
      aws_iam_policy.airflow_launch_lineage_read[0].name == "example_project_airflow_launch_lineage_dev" &&
      aws_iam_policy.airflow_launch_lineage_read[0].tags == tomap({ Project = "example_project", Environment = "dev" }) &&
      length(aws_iam_role_policy_attachment.airflow_launch_lineage_read) == 1 &&
      aws_iam_role_policy_attachment.airflow_launch_lineage_read[0].role == aws_iam_role.airflow_launch_task[0].name &&
      aws_iam_role_policy_attachment.airflow_launch_lineage_read[0].policy_arn == aws_iam_policy.airflow_launch_lineage_read[0].arn
    )
    error_message = "The lineage policy is a customer managed policy with the project name and tags, attached once, to the launch role only."
  }
}

# The IAM quota of the inline policies of one role (10,240 characters, white space not counted) with the committed family selection and the real project name. With
# the lineage statements in a managed policy every valid bucket name fits, so the refusal is reached with a long launch record prefix, which the records policy
# repeats.
run "a_launch_role_over_the_inline_quota_is_refused" {
  command = plan

  variables {
    project_name                 = "healthcare_hai_prediction"
    aws_profile                  = "healthcare_hai_prediction_dev"
    data_bucket_name             = "healthcare-hai-prediction-data-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    airflow_launch_prepared      = true
    airflow_launch_families      = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_families
    airflow_launch_record_prefix = "lakehouse/launch_records_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx/"
  }

  expect_failures = [aws_iam_role_policy.airflow_launch_jobs]
}

# The same quota at a 53-character data bucket name, with the committed family selection and the real project name. The lineage policy is managed, so it does not
# count against the quota; it has its own 6,144 character limit. The renderer accepts bucket names of up to 63 characters, and the longest one fits too.
run "the_launch_role_fits_the_inline_quota_at_a_53_character_bucket" {
  command = plan

  variables {
    project_name            = "healthcare_hai_prediction"
    aws_profile             = "healthcare_hai_prediction_dev"
    data_bucket_name        = "healthcare-hai-prediction-data-xxxxxxxxxxxxxxxxxxxxxx"
    airflow_launch_prepared = true
    airflow_launch_families = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_families
  }

  assert {
    condition     = output.airflow_launch_inline_policy_chars <= 10240 && output.airflow_launch_inline_policy_chars > 9500
    error_message = "At 53 characters the committed selection fits the quota with the lineage statements outside it, and the output gives the checked total: ${output.airflow_launch_inline_policy_chars}."
  }

  assert {
    condition     = length(jsonencode(jsondecode(aws_iam_policy.airflow_launch_lineage_read[0].policy))) <= 6144
    error_message = "The managed lineage policy fits the 6,144 character quota of one managed policy."
  }
}

run "the_launch_role_fits_the_inline_quota_at_the_longest_bucket" {
  command = plan

  variables {
    project_name            = "healthcare_hai_prediction"
    aws_profile             = "healthcare_hai_prediction_dev"
    data_bucket_name        = "healthcare-hai-prediction-data-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
    airflow_launch_prepared = true
    airflow_launch_families = jsondecode(file("../../config/aws/iam_preparation.json")).airflow_launch_families
  }

  assert {
    condition     = length(var.data_bucket_name) == 63 && output.airflow_launch_inline_policy_chars <= 10240
    error_message = "The committed selection fits the inline quota at the longest valid bucket name: ${output.airflow_launch_inline_policy_chars}."
  }
}

run "the_checked_total_counts_every_policy_attached_to_the_launch_role" {
  command = plan

  variables {
    airflow_launch_prepared = true
    airflow_launch_families = ["bronze", "bronze_stage", "drift", "features", "gold", "metadata", "promote", "publisher", "serve", "silver", "source_objects", "train"]
  }

  assert {
    condition = output.airflow_launch_inline_policy_chars == sum([
      for policy in [
        aws_iam_role_policy.airflow_launch_jobs[0], aws_iam_role_policy.airflow_launch_records[0],
        aws_iam_role_policy.airflow_launch_requests[0], aws_iam_role_policy.airflow_launch_bronze_record[0], aws_iam_role_policy.airflow_launch_code_runs[0],
        aws_iam_role_policy.airflow_launch_research_records[0], aws_iam_role_policy.airflow_launch_drift_records[0]
      ] : length(jsonencode(jsondecode(policy.policy)))
    ])
    error_message = "The quota check counts each of the seven inline policies of the launch role and not the managed lineage policy."
  }
}
