locals {
  # The scratch root is 0711 (traverse, no listing) because the Airflow fit probe reads each family folder through its read-only mount of the root.
  host_prepare_script = <<-EOT
    mkdir -p /host/postgres /host/airflow/logs /host/repo${local.om_on ? " /host/opensearch" : ""}${local.pg_backup_on ? " /host/postgres_backup" : ""}${local.pg_restore_on ? " /host/postgres_restore" : ""}
    chown 999:999 /host/postgres${local.pg_backup_on ? " /host/postgres_backup" : ""}${local.pg_restore_on ? " /host/postgres_restore" : ""}${local.om_on ? "\n    chown 1000:1000 /host/opensearch\n    chmod 0700 /host/opensearch" : ""}
    chown 50000:0 /host/airflow/logs
    chmod 0700 /host/postgres${local.pg_backup_on ? " /host/postgres_backup" : ""}${local.pg_restore_on ? " /host/postgres_restore" : ""}
    chmod 0750 /host/airflow/logs
    mkdir -p ${join(" ", local.host_scratch_directories)}
    chown 10001:10001 ${join(" ", local.host_scratch_directories)}
    chmod 0711 /host/${var.host_scratch_folder}
  EOT

  polaris_bootstrap_script = <<-EOT
    secret=$${POLARIS_ROOT_SECRET//\\/\\\\}
    secret=$${secret//\"/\\\"}
    exec timeout 600 /opt/jboss/container/java/run/run-java.sh bootstrap --credentials-file /dev/stdin < <(
      printf '{"POLARIS": {"client-id": "root", "client-secret": "%s"}}\n' "$secret"
    )
  EOT

  one_shot_restart_policy = {
    enabled              = true
    ignoredExitCodes     = [0]
    restartAttemptPeriod = 60
  }

  one_shot_tasks = merge({
    host_prepare = {
      network_mode  = "none"
      task_role_arn = var.control_plane_task_role_arn
      volumes       = { data = var.data_mount_path }
      containers = [
        merge(local.container_defaults, {
          name                   = "host_prepare"
          image                  = local.image["airflow"]
          user                   = "0"
          readonlyRootFilesystem = true
          memory                 = 128
          memoryReservation      = 64
          stopTimeout            = 30
          entryPoint             = ["bash", "-ec"]
          command                = [local.host_prepare_script]
          mountPoints            = [{ sourceVolume = "data", containerPath = "/host", readOnly = false }]
          linuxParameters = {
            capabilities = { drop = ["ALL"], add = ["CHOWN", "DAC_OVERRIDE", "FOWNER"] }
          }
          healthCheck = {
            command     = ["CMD-SHELL", "test -d /host/postgres && test -d /host/airflow/logs && test -d /host/${var.host_scratch_folder}"]
            interval    = 5
            timeout     = 2
            retries     = 2
            startPeriod = 0
          }
          restartPolicy    = local.one_shot_restart_policy
          logConfiguration = local.log_configuration["host_prepare"]
        }),
      ]
    }

    polaris_bootstrap = {
      network_mode  = "host"
      task_role_arn = var.control_plane_task_role_arn
      volumes       = {}
      containers = [
        merge(local.container_defaults, {
          name              = "polaris_bootstrap"
          image             = local.image["polaris_admin"]
          user              = "10000:10001"
          memory            = local.memory_profile.polaris_bootstrap.limit
          memoryReservation = local.memory_profile.polaris_bootstrap.reservation
          stopTimeout       = 60
          entryPoint        = ["bash", "-ec"]
          command           = [local.polaris_bootstrap_script]
          environment = [
            { name = "AWS_REGION", value = var.aws_region },
            { name = "POLARIS_PERSISTENCE_RELATIONAL_JDBC_DATABASE_TYPE", value = "postgresql" },
            { name = "POLARIS_PERSISTENCE_TYPE", value = "relational-jdbc" },
            { name = "QUARKUS_DATASOURCE_JDBC_URL", value = "jdbc:postgresql://127.0.0.1:5432/polaris" },
            { name = "QUARKUS_DATASOURCE_USERNAME", value = "polaris_service" },
            { name = "QUARKUS_HTTP_HOST_ENABLED", value = "false" },
          ]
          secrets = [
            { name = "POLARIS_ROOT_SECRET", valueFrom = local.secret_arn["polaris_root_secret"] },
            { name = "QUARKUS_DATASOURCE_PASSWORD", valueFrom = local.secret_arn["polaris_db_password"] },
          ]
          healthCheck = {
            command     = ["CMD-SHELL", "kill -0 1"]
            interval    = 10
            timeout     = 5
            retries     = 3
            startPeriod = 30
          }
          restartPolicy    = { enabled = false }
          logConfiguration = local.log_configuration["polaris_bootstrap"]
        }),
      ]
    }
    },
    {
      for key, task in {
        openmetadata_bootstrap = {
          network_mode  = "host"
          task_role_arn = var.openmetadata_task_role_arn
          volumes       = { code_repo = local.code_path }
          containers    = local.openmetadata_bootstrap_containers
        }
      } : key => task if local.om_on
    },
    local.code_fetch_on ? { code_fetch = local.code_fetch_task } : {},
    local.prometheus_history_on ? { prometheus_restore = local.prometheus_restore_task } : {},
    local.catalog_setup_on ? { catalog_setup = local.catalog_setup_task } : {},
    local.mlflow_user_on ? { mlflow_user = local.mlflow_user_task } : {},
    local.pg_backup_on ? { postgres_final_backup = local.postgres_final_backup_task } : {},
  )
}

resource "aws_ecs_task_definition" "one_shot" {
  #checkov:skip=CKV_AWS_336:The Polaris bootstrap JVM writes temporary files; host preparation sets its own read-only root file system and the container definition test asserts it.
  for_each = local.one_shot_tasks

  # The project user cannot deregister task definitions (foundation policy), so Terraform keeps a replaced or destroyed
  # revision registered (it stays active until deregistered separately) instead of failing the apply.
  skip_destroy = true

  family                   = format(local.name, each.key)
  requires_compatibilities = ["EC2"]
  network_mode             = each.value.network_mode
  execution_role_arn       = var.execution_role_arn
  task_role_arn            = each.value.task_role_arn
  container_definitions    = jsonencode(each.value.containers)
  tags                     = local.tags

  # Set to the provider defaults so that the plan knows them: the approval pin of the task settings cannot bind a value that is unknown.
  enable_fault_injection = false

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  dynamic "volume" {
    for_each = each.value.volumes

    content {
      name                = volume.key
      host_path           = volume.value
      configure_at_launch = false
    }
  }

  lifecycle {
    # A replacement registers the new revision before it retires the old one, so a registration that ECS refuses keeps the old revision in the state. skip_destroy keeps it in ECS.
    create_before_destroy = true
  }
}
