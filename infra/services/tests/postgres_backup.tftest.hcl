mock_provider "aws" {
  override_during = plan
}

variables {
  # TEST FIXTURE ONLY, not a measured value: the host job cap (host_job_cap_mib) these plans use. The default is the room the live stack leaves, which the
  # larger fixtures here do not have.
  host_job_cap_mib                = 4096
  aws_profile                     = "example_project_dev"
  environment                     = "dev"
  project_name                    = "example_project"
  project_tag                     = "example_project"
  aws_region                      = "us-west-2"
  expected_account_id             = "111111111111"
  cluster_name                    = "example-project-dev"
  ec2_capacity_provider_name      = "example-project-dev-host"
  execution_role_arn              = "arn:aws:iam::111111111111:role/example-execution"
  polaris_task_role_arn           = "arn:aws:iam::111111111111:role/example-polaris"
  control_plane_task_role_arn     = "arn:aws:iam::111111111111:role/example-control"
  openmetadata_task_role_arn      = "arn:aws:iam::111111111111:role/example-openmetadata"
  data_mount_path                 = "/mnt/example-data"
  openmetadata_persistent_enabled = true
  monitoring_enabled              = true
  mlflow_enabled                  = true
  mlflow_task_role_arn            = "arn:aws:iam::111111111111:role/example-mlflow"
  host_private_ip                 = "10.0.1.20"
  mlflow_artifact_bucket          = "example-project-data-dev"

  log_group_names = {
    postgres     = "/example/postgres"
    redis        = "/example/redis"
    polaris      = "/example/polaris"
    airflow      = "/example/airflow"
    mlflow       = "/example/mlflow"
    monitoring   = "/example/monitoring"
    openmetadata = "/example/openmetadata"
  }

  ecr_repository_urls = {
    postgres               = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/postgres"
    redis                  = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/redis"
    polaris                = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/polaris"
    polaris_admin          = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/polaris_admin"
    airflow                = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/airflow"
    openmetadata_server    = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_server"
    openmetadata_ingestion = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_ingestion"
    openmetadata_search    = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_search"
    mlflow                 = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/mlflow"
    prometheus             = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/prometheus"
    grafana                = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/grafana"
    statsd_exporter        = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/statsd_exporter"
    training               = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/training"
    spark                  = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/spark"
    analytics              = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/analytics"
    quality                = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/quality"
    egress_proxy           = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/egress_proxy"
    feature_store          = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/feature_store"
    drift                  = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/drift"
    pushgateway            = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/pushgateway"
    redis_exporter         = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/redis_exporter"
    postgres_exporter      = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/postgres_exporter"
    node_exporter          = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/node_exporter"
    model_api              = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/model_api"
    streamlit              = "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/streamlit"
  }

  image_digests = {
    postgres               = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    redis                  = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    polaris                = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
    polaris_admin          = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
    airflow                = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
    openmetadata_server    = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
    openmetadata_ingestion = "sha256:6666666666666666666666666666666666666666666666666666666666666666"
    openmetadata_search    = "sha256:7777777777777777777777777777777777777777777777777777777777777777"
    mlflow                 = "sha256:8888888888888888888888888888888888888888888888888888888888888888"
    prometheus             = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
    grafana                = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
    statsd_exporter        = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
    training               = "sha256:9999999999999999999999999999999999999999999999999999999999999999"
    spark                  = "sha256:92f473809e5979a7da2b7f52771b3a9e3d7105dcb0f24ae333c5bf279b863d73"
    analytics              = "sha256:65f98121a162a56ad8ee919ed9ea394b9eabd8714616acf30636c6092ee350b9"
    quality                = "sha256:acef2c15bcd349db900dffece73e1256e881c4416fc1f2d3a494640183490d9a"
    egress_proxy           = "sha256:e545c79a1e4fc0be84ef5760d207dbe164a553fa204b4d3b82739fd3ea02089e"
    feature_store          = "sha256:bf5e4012ff672047c4fad65033f39130413faf09792f6e0d9519d4e9d7f9bba7"
    drift                  = "sha256:0b7a461fefbb68e518e51884369a4b88baffdb40b7e578921f3f88649ebc6494"
    pushgateway            = "sha256:12b207391a415f7d41934a6d80bdf3587db3b550b281b29798aa604051fefdab"
    redis_exporter         = "sha256:6f03db2c8e83e7eef5f97fc80513a6144b9bac96783f2e248d62ca34310520d2"
    postgres_exporter      = "sha256:f721ed8f824cad593a65ba317743df32afc96ce110805b8e978c993ff40c09f8"
    node_exporter          = "sha256:a8b8139c6a4a2713aef45c7e88f08e58ca6c2515984c3033f39e25dd9eee1a9f"
    model_api              = "sha256:bbb1d60d27d44627ec1b5554be177e12bd1ca90a442d01beb8563f9f3a569cc3"
    streamlit              = "sha256:c4e96ef720ad19a25112b228d0ed40252968bd8b5f7c0fc7158424f4b1a4fe78"
  }
  model_api_enabled            = false
  streamlit_enabled            = false
  airflow_lineage_http_enabled = false
  alerts_topic_arn             = "arn:aws:sns:us-west-2:111111111111:example_project_alerts_dev"
}

# Failure modes pinned before the change:
# - the postgres task gets a fetch container, a restore folder, a restore setting or more memory while restore is off;
# - the setup without restore runs another script, whose log then has no closing line, so host_session cannot tell whether a catalog recovery is owed;
# - the restore reads a database of the wrong set, or creates a database where the consumers connect before the restore is whole;
# - the backup service holds a read of the dumps, or the postgres task holds a write;
# - the monitoring role is missing after a restore while monitoring is on, or a stack without monitoring names it;
# - the backup or restore flag is on without its role or bucket and the plan still passes.

run "default_postgres_task_runs_the_one_setup_script_without_a_restore" {
  command = plan

  assert {
    condition = (
      [for container in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions) : container.name] == ["postgres", "postgres_databases"]
      && aws_ecs_task_definition.service["postgres"].task_role_arn == "arn:aws:iam::111111111111:role/example-control"
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].command == [file("${path.module}/scripts/pg_databases.sh")]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].dependsOn == [{ containerName = "postgres", condition = "HEALTHY" }]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].memory == 128
      && length(setintersection([for item in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment : item.name], ["RESET_SCHEMAS", "RESTORE_DIR", "RESTORE_SECONDS"])) == 0
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_DATABASES", value = "polaris:polaris airflow:airflow mlflow:mlflow mlflow_auth:mlflow openmetadata_db:openmetadata_user" })
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_ROLES", value = "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD mlflow:MLFLOW_DB_PASSWORD openmetadata_user:OPENMETADATA_DB_PASSWORD postgres_exporter:POSTGRES_EXPORTER_PASSWORD" })
      && !contains(keys(aws_ecs_task_definition.service), "postgres_backup")
      && !contains(keys(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1]), "mountPoints")
    )
    error_message = "With both flags off the postgres task keeps its two containers, the control plane role, 128 MiB for the setup and no restore setting or folder. The setup runs the one databases script, and no backup service exists."
  }

  assert {
    condition     = !strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "postgres_backup") && !strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "postgres_restore")
    error_message = "Host preparation makes the backup and restore folders only while a flag is on."
  }
}

run "restore_adds_the_fetch_container_and_the_restore_script" {
  command = plan

  variables {
    postgres_restore_enabled       = true
    postgres_restore_task_role_arn = "arn:aws:iam::111111111111:role/example_project_postgres_restore_task_dev"
    postgres_backup_bucket_name    = "example-project-data-dev"
  }

  assert {
    condition = (
      aws_ecs_task_definition.service["postgres"].task_role_arn == "arn:aws:iam::111111111111:role/example_project_postgres_restore_task_dev"
      && [for container in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions) : container.name] == ["postgres", "postgres_databases", "postgres_restore_fetch"]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[2].entryPoint == ["python", "-I", "-c"]
      && strcontains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[2].image, "/example_project/training@sha256:9999")
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[2].essential == false
    )
    error_message = "The postgres task gets its own restore role and a non-essential fetch container from the training image."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].command == [file("${path.module}/scripts/pg_databases.sh")]
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "RESTORE_DIR", value = "/restore" })
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].dependsOn == [{ containerName = "postgres", condition = "HEALTHY" }, { containerName = "postgres_restore_fetch", condition = "SUCCESS" }]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].mountPoints == [{ sourceVolume = "postgres_restore", containerPath = "/restore", readOnly = false }]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[2].mountPoints == [{ sourceVolume = "postgres_restore", containerPath = "/restore", readOnly = false }]
    )
    error_message = "The setup waits for the fetch to succeed and both containers share the restore folder."
  }

  assert {
    condition = (
      contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_DATABASES", value = "polaris:polaris airflow:airflow mlflow:mlflow mlflow_auth:mlflow openmetadata_db:openmetadata_user" })
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_ROLES", value = "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD mlflow:MLFLOW_DB_PASSWORD openmetadata_user:OPENMETADATA_DB_PASSWORD postgres_exporter:POSTGRES_EXPORTER_PASSWORD" })
      && contains([for item in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].secrets : item.name], "POSTGRES_EXPORTER_PASSWORD")
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[2].environment, { name = "DATA_BUCKET_NAME", value = "example-project-data-dev" })
    )
    error_message = "The restore covers the same databases and roles that the task creates, and the fetch reads the named bucket."
  }

  assert {
    condition     = strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "/host/postgres_restore") && !strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "/host/postgres_backup")
    error_message = "Host preparation makes and owns the restore folder only."
  }
}

run "restore_without_monitoring_names_no_monitoring_role" {
  command = plan

  variables {
    postgres_restore_enabled       = true
    postgres_restore_task_role_arn = "arn:aws:iam::111111111111:role/example_project_postgres_restore_task_dev"
    postgres_backup_bucket_name    = "example-project-data-dev"
    monitoring_enabled             = false
  }

  assert {
    condition     = contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_ROLES", value = "airflow:AIRFLOW_DB_PASSWORD polaris_service:POLARIS_DB_PASSWORD mlflow:MLFLOW_DB_PASSWORD openmetadata_user:OPENMETADATA_DB_PASSWORD" })
    error_message = "Without monitoring the setup creates no monitoring role, whose password the task then does not have."
  }
}

run "restore_without_mlflow_and_the_catalog_lists_only_the_core_databases" {
  command = plan

  variables {
    postgres_restore_enabled        = true
    postgres_restore_task_role_arn  = "arn:aws:iam::111111111111:role/example_project_postgres_restore_task_dev"
    postgres_backup_bucket_name     = "example-project-data-dev"
    mlflow_enabled                  = false
    openmetadata_persistent_enabled = false
  }

  assert {
    condition     = contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment, { name = "PG_DATABASES", value = "polaris:polaris airflow:airflow" })
    error_message = "Without MLflow and the catalog the restore names only polaris and airflow."
  }
}

run "backup_adds_its_own_service_with_a_write_only_role" {
  command = plan

  variables {
    postgres_backup_enabled          = true
    postgres_backup_task_role_arn    = "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
    postgres_backup_bucket_name      = "example-project-data-dev"
    postgres_backup_interval_seconds = 3600
  }

  assert {
    condition = (
      aws_ecs_task_definition.service["postgres_backup"].task_role_arn == "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
      && aws_ecs_task_definition.service["postgres_backup"].network_mode == "host"
      && [for container in jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions) : container.name] == ["postgres_backup_dump", "postgres_backup_upload"]
      && aws_ecs_task_definition.service["postgres"].task_role_arn == "arn:aws:iam::111111111111:role/example-control"
      && length(aws_ecs_service.service["postgres_backup"].name) > 0
    )
    error_message = "The backup is its own service under its own role, and the postgres task keeps the control plane role."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].entryPoint == ["sh", "-ec"]
      && strcontains(jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].command[0], "pg_dump --format=custom")
      && contains(jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].environment, { name = "BACKUP_INTERVAL_SECONDS", value = "3600" })
      && contains(jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].environment, { name = "PG_DATABASES", value = "polaris airflow mlflow mlflow_auth openmetadata_db" })
      && jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].secrets[0].name == "PGPASSWORD"
      && jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[1].entryPoint == ["python", "-I", "-c"]
      && jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[1].readonlyRootFilesystem == true
      && !contains(keys(jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[1]), "secrets")
    )
    error_message = "The dump container runs the reviewed script as the postgres image with only the database password, and the upload container runs the reviewed script with no secret and a read-only root."
  }

  assert {
    condition     = strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "/host/postgres_backup") && !strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "/host/postgres_restore")
    error_message = "Host preparation makes and owns the backup folder only."
  }
}

run "final_backup_one_shot_runs_the_reviewed_scripts_once_after_the_dump" {
  command = plan

  variables {
    postgres_backup_enabled          = true
    postgres_backup_task_role_arn    = "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
    postgres_backup_bucket_name      = "example-project-data-dev"
    postgres_backup_interval_seconds = 3600
  }

  assert {
    condition = (
      contains(keys(aws_ecs_task_definition.one_shot), "postgres_final_backup")
      && aws_ecs_task_definition.one_shot["postgres_final_backup"].task_role_arn == "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
      && aws_ecs_task_definition.one_shot["postgres_final_backup"].network_mode == "host"
      && [for container in jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions) : container.name] == ["postgres_backup_dump", "postgres_backup_upload"]
      && contains(keys(output.one_shot_run_task), "postgres_final_backup")
    )
    error_message = "With the backup on, the final backup is a one-shot task of the backup role with the dump and upload containers, and its run-task arguments are an output."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].command == jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].command
      && jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].command == jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[1].command
      && contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].environment, { name = "PG_BACKUP_ONCE", value = "1" })
      && contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].environment, { name = "BACKUP_FIRST_DELAY_SECONDS", value = "0" })
      && !contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].environment, { name = "BACKUP_FIRST_DELAY_SECONDS", value = "900" })
      && contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].environment, { name = "PG_DATABASES", value = "polaris airflow mlflow mlflow_auth openmetadata_db" })
      && contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].environment, { name = "PG_BACKUP_ONCE", value = "1" })
    )
    error_message = "The final backup runs the service's own reviewed scripts, one pass each with no first delay, for the same databases."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].essential == false
      && jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].essential == true
      && jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].dependsOn == [{ containerName = "postgres_backup_dump", condition = "SUCCESS" }]
      && jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[0].restartPolicy.enabled == false
      && jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].restartPolicy.enabled == false
      && contains(jsondecode(aws_ecs_task_definition.one_shot["postgres_final_backup"].container_definitions)[1].environment, { name = "PG_DATABASES", value = "polaris airflow mlflow mlflow_auth openmetadata_db" })
    )
    error_message = "The upload starts only after the dump exited 0, the dump's exit does not end the task, neither container restarts (a failed dump never runs again beside the upload), and the upload step knows the databases a set must hold."
  }

  assert {
    condition = (
      contains(jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].environment, { name = "BACKUP_FIRST_DELAY_SECONDS", value = "900" })
      && !contains([for item in jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[0].environment : item.name], "PG_BACKUP_ONCE")
      && !contains([for item in jsondecode(aws_ecs_task_definition.service["postgres_backup"].container_definitions)[1].environment : item.name], "PG_BACKUP_ONCE")
    )
    error_message = "The interval dumps of the backup service are unchanged: the first delay stays and no one-pass flag is set."
  }
}

run "final_backup_is_absent_while_the_backup_is_off" {
  command = plan

  assert {
    condition     = !contains(keys(aws_ecs_task_definition.one_shot), "postgres_final_backup") && !contains(keys(output.one_shot_run_task), "postgres_final_backup")
    error_message = "A stack with the backup off plans no final backup one-shot."
  }
}

run "backup_needs_its_role_and_bucket" {
  command = plan

  variables {
    postgres_backup_enabled = true
  }

  expect_failures = [var.postgres_backup_enabled]
}

run "restore_needs_its_role_and_bucket" {
  command = plan

  variables {
    postgres_restore_enabled = true
  }

  expect_failures = [var.postgres_restore_enabled]
}

run "only_the_named_roles_are_accepted" {
  command = plan

  variables {
    postgres_backup_task_role_arn  = "arn:aws:iam::111111111111:role/example_project_mlflow_task_dev"
    postgres_restore_task_role_arn = "arn:aws:iam::111111111111:role/example_project_host_code_fetch_task_dev"
  }

  expect_failures = [var.postgres_backup_task_role_arn, var.postgres_restore_task_role_arn]
}

run "no_mlflow_user_task_without_its_role" {
  command = plan

  assert {
    condition     = !contains(keys(aws_ecs_task_definition.one_shot), "mlflow_user") && !contains(keys(output.one_shot_run_task), "mlflow_user")
    error_message = "Without mlflow_user_task_role_arn there is no MLflow user one-shot."
  }
}

run "the_mlflow_user_task_runs_the_reviewed_script_under_its_role" {
  command = plan

  variables {
    mlflow_user_task_role_arn = "arn:aws:iam::111111111111:role/example_project_mlflow_user_task_dev"
  }

  assert {
    condition = (
      aws_ecs_task_definition.one_shot["mlflow_user"].task_role_arn == "arn:aws:iam::111111111111:role/example_project_mlflow_user_task_dev"
      && aws_ecs_task_definition.one_shot["mlflow_user"].network_mode == "host"
      && contains(keys(output.one_shot_run_task), "mlflow_user")
      && jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].entryPoint == ["python", "-I", "-c"]
      && strcontains(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].image, "/example_project/mlflow@sha256:8888")
      && strcontains(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].command[0], "hai_model_")
      && !contains(keys(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0]), "secrets")
      && jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].readonlyRootFilesystem == true
    )
    error_message = "The one-shot runs the reviewed script in the MLflow image under its own role, with no injected secret and a read-only root."
  }

  assert {
    condition = (
      contains(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].environment, { name = "MLFLOW_URL", value = "http://127.0.0.1:5100" })
      && contains(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].environment, { name = "USER_PARAMETER", value = "/healthcare_hai_prediction/model_api_mlflow_user" })
      && contains(jsondecode(aws_ecs_task_definition.one_shot["mlflow_user"].container_definitions)[0].environment, { name = "ADMIN_PASSWORD_PARAMETER", value = "/healthcare_hai_prediction/mlflow_admin_password" })
    )
    error_message = "The one-shot reads the loopback MLflow address and the three named parameters."
  }
}

run "the_mlflow_user_task_needs_mlflow_and_its_own_role" {
  command = plan

  variables {
    mlflow_user_task_role_arn = "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
  }

  expect_failures = [var.mlflow_user_task_role_arn]
}

# Failure modes pinned before the change:
# - the postgres container starts without the script that writes the sign-in rules, or loses an argument of the server;
# - the server is not told the rules file, so it reads pg_hba.conf of the data volume, which trusts loopback on an older volume;
# - the rules file has no path, or a path on the data volume, where initdb refuses a new volume that is not empty;
# - the root file system is read-only, so the rules file cannot be written and the server never starts;
# - the unused pg_hba.conf of a new volume trusts loopback, because initdb is not told the method;
# - the change of the start also changes the user, the memory, the stop timeout or the health check of the container.
run "postgres_asks_for_a_password_on_loopback" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].entryPoint == ["sh", "-ec"]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].command == [
        file("${path.module}/scripts/pg_start.sh"), "pg_start", "postgres",
        "-c", "listen_addresses=127.0.0.1", "-c", "max_connections=200", "-c", "shared_buffers=512MB", "-c", "effective_cache_size=1GB",
      ]
      && endswith(file("${path.module}/scripts/pg_start.sh"), "\nexec docker-entrypoint.sh \"$@\" -c \"hba_file=$PG_HBA_FILE\"\n")
    )
    error_message = "The postgres container starts through scripts/pg_start.sh, which hands every argument of the server and the rules file to the entry point of the image with exec."
  }

  assert {
    condition = length([
      for item in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].environment : item
      if item.name == "PG_HBA_FILE" && startswith(item.value, "/") && alltrue([
        for mount in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].mountPoints : !startswith(item.value, "${mount.containerPath}/")
      ])
    ]) == 1
    error_message = "PG_HBA_FILE must name the rules file by an absolute path outside every mount of the postgres container."
  }

  assert {
    condition     = contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].environment, { name = "POSTGRES_INITDB_ARGS", value = "--encoding UTF8 --data-checksums --auth-host=scram-sha-256" })
    error_message = "initdb must write scram-sha-256 on every host line of the pg_hba.conf of a new volume, which an earlier revision of the stack reads."
  }
}

run "the_start_of_postgres_keeps_its_container_settings" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].user == "999:999"
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].memory == 2048
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].stopTimeout == 120
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].readonlyRootFilesystem == false
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].healthCheck.command == ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U polaris -d polaris"]
      && jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[0].mountPoints == [{ sourceVolume = "postgres_data", containerPath = "/var/lib/postgresql/data", readOnly = false }]
    )
    error_message = "The postgres container keeps its user, memory, stop timeout, writable root file system, health check and data folder."
  }
}

# Every container that names the host database holds the password of its account, in the variable that its program reads. An earlier revision of the stack passes
# this run too, so it also works on a new volume of this one, whose own pg_hba.conf asks for the password. A container that is missing here, or new, fails the run.
run "every_client_of_the_host_database_sends_a_password" {
  command = plan

  variables {
    postgres_backup_enabled        = true
    postgres_backup_task_role_arn  = "arn:aws:iam::111111111111:role/example_project_postgres_backup_task_dev"
    postgres_restore_enabled       = true
    postgres_restore_task_role_arn = "arn:aws:iam::111111111111:role/example_project_postgres_restore_task_dev"
    postgres_backup_bucket_name    = "example-project-data-dev"
  }

  # The databases container also holds the password that it gives to airflow.
  assert {
    condition = {
      for item in flatten([
        for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : [
          for container in jsondecode(definition.container_definitions) : {
            id = "${key}/${container.name}"
            passwords = join(" ", [
              for secret in lookup(container, "secrets", []) : "${secret.name}=${reverse(split("/", secret.valueFrom))[0]}"
              if contains(["AIRFLOW_DB_PASSWORD", "DATA_SOURCE_PASS", "DB_USER_PASSWORD", "PGPASSWORD", "QUARKUS_DATASOURCE_PASSWORD"], secret.name)
            ])
          } if can(regex(":5432|\"(PGHOST|DB_HOST)\"", jsonencode([lookup(container, "environment", []), lookup(container, "command", []), lookup(container, "entryPoint", [])])))
        ]
      ]) : item.id => item.passwords
      } == {
      "airflow_apiserver/airflow_apiserver"         = "AIRFLOW_DB_PASSWORD=airflow_db_password"
      "airflow_apiserver/airflow_migrate"           = "AIRFLOW_DB_PASSWORD=airflow_db_password"
      "airflow_dag_processor/airflow_dag_processor" = "AIRFLOW_DB_PASSWORD=airflow_db_password"
      "airflow_scheduler/airflow_scheduler"         = "AIRFLOW_DB_PASSWORD=airflow_db_password"
      "airflow_triggerer/airflow_triggerer"         = "AIRFLOW_DB_PASSWORD=airflow_db_password"
      "mlflow/mlflow"                               = "PGPASSWORD=mlflow_db_password"
      "monitoring/postgres_exporter"                = "DATA_SOURCE_PASS=postgres_exporter_password"
      "openmetadata/openmetadata_migrate"           = "DB_USER_PASSWORD=openmetadata_db_password"
      "openmetadata/openmetadata_server"            = "DB_USER_PASSWORD=openmetadata_db_password"
      "polaris/polaris"                             = "QUARKUS_DATASOURCE_PASSWORD=polaris_db_password"
      "polaris_bootstrap/polaris_bootstrap"         = "QUARKUS_DATASOURCE_PASSWORD=polaris_db_password"
      "postgres/postgres_databases"                 = "AIRFLOW_DB_PASSWORD=airflow_db_password PGPASSWORD=postgres_password"
      "postgres_backup/postgres_backup_dump"        = "PGPASSWORD=postgres_password"
      "postgres_final_backup/postgres_backup_dump"  = "PGPASSWORD=postgres_password"
    }
    error_message = "Every client of the host database needs the password of its account: a container that names the database has none, has another one or is not listed here."
  }
}
