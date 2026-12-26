provider "aws" {
  profile             = var.aws_profile
  region              = var.aws_region
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = local.tags
  }
}

locals {
  # Every service and task definition family is format(local.name, <name>): <project>_<name>_<environment>.
  name = "${var.project_name}_%s_${var.environment}"

  # Set on each resource as well as in default_tags: a plan test cannot read the provider block.
  tags = {
    Project     = var.project_tag
    Environment = var.environment
  }

  # Tasks carry the Project tag only when the service (or the RunTask call) copies the task definition's tags onto them, and IAM has no condition key
  # that requires it. Every service and the one-shot launch arguments therefore use this one value.
  task_tag_source = "TASK_DEFINITION"

  image_keys = concat(["postgres", "redis", "polaris", "polaris_admin", "airflow"], var.mlflow_enabled ? ["mlflow"] : [], var.model_api_enabled ? ["model_api"] : [], var.streamlit_enabled ? ["streamlit"] : [], var.evidently_ui_enabled ? ["drift", "training"] : [], var.monitoring_enabled ? ["prometheus", "grafana", "statsd_exporter", "pushgateway", "redis_exporter", "postgres_exporter", "node_exporter"] : [], local.om_on ? ["openmetadata_server", "openmetadata_ingestion", "openmetadata_search"] : [], (local.code_fetch_on || local.pg_backup_on || local.pg_restore_on || local.prometheus_history_on) ? ["training"] : [])
  image      = { for key in distinct(local.image_keys) : key => "${var.ecr_repository_urls[key]}@${var.image_digests[key]}" }

  code_path = coalesce(var.dag_code_path, "${var.data_mount_path}/repo")

  # The monitoring containers are added only while monitoring_enabled is true, so the default plan needs no monitoring log group.
  container_component = merge({
    "postgres"                                                                                                                                                                                                = "postgres"
    "postgres_databases"                                                                                                                                                                                      = "postgres"
    "redis"                                                                                                                                                                                                   = "redis"
    "polaris"                                                                                                                                                                                                 = "polaris"
    "airflow_migrate"                                                                                                                                                                                         = "airflow"
    "airflow_apiserver"                                                                                                                                                                                       = "airflow"
    "airflow_scheduler"                                                                                                                                                                                       = "airflow"
    "airflow_dag_processor"                                                                                                                                                                                   = "airflow"
    "airflow_triggerer"                                                                                                                                                                                       = "airflow"
    "model_api"                                                                                                                                                                                               = "airflow"
    "streamlit"                                                                                                                                                                                               = "airflow"
    "evidently_ui"                                                                                                                                                                                            = "airflow"
    "evidently_ui_restore"                                                                                                                                                                                    = "airflow"
    "host_prepare"                                                                                                                                                                                            = "airflow"
    "polaris_bootstrap"                                                                                                                                                                                       = "polaris"
    }, { for name in ["postgres_restore_fetch", "postgres_backup_dump", "postgres_backup_upload"] : name => "postgres" if local.pg_backup_on || local.pg_restore_on }, local.mlflow_user_on ? { "mlflow_user" = "mlflow" } : {}, local.code_fetch_on ? { "code_fetch" = "airflow" } : {}, local.catalog_setup_on ? { "catalog_setup" = "airflow" } : {}, var.mlflow_enabled ? { "mlflow" = "mlflow" } : {}, local.om_on ? { for name in ["opensearch", "openmetadata_migrate", "openmetadata_server", "openmetadata_bootstrap"] : name => "openmetadata" } : {}, {
    for name in ["monitoring_prepare", "prometheus", "grafana", "statsd_exporter", "pushgateway", "host_state_exporter", "redis_exporter", "postgres_exporter", "node_exporter"] : name => "monitoring" if var.monitoring_enabled
    }, {
    for name in ["prometheus_history", "prometheus_restore"] : name => "monitoring" if local.prometheus_history_on
  })

  log_configuration = {
    for container, component in local.container_component : container => {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = var.log_group_names[component]
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = container
        "mode"                  = "non-blocking"
        "max-buffer-size"       = "16m"
      }
    }
  }

  container_defaults = {
    essential              = true
    privileged             = false
    readonlyRootFilesystem = false
    dockerSecurityOptions  = ["no-new-privileges"]
    ulimits                = [{ name = "core", softLimit = 0, hardLimit = 0 }]
  }

  restart_policy = {
    enabled              = true
    restartAttemptPeriod = 60
  }

  secret_names = merge({
    postgres_password      = var.postgres_password_name
    airflow_db_password    = var.airflow_db_password_name
    airflow_fernet_key     = var.airflow_fernet_key_name
    airflow_jwt_secret     = var.airflow_jwt_secret_name
    airflow_api_secret_key = var.airflow_api_secret_key_name
    redis_password         = var.redis_password_name
    polaris_db_password    = var.polaris_db_password_name
    polaris_root_secret    = var.polaris_root_secret_name
    mlflow_db_password     = var.mlflow_db_password_name
    mlflow_admin_password  = var.mlflow_admin_password_name
    grafana_admin_password = var.grafana_admin_password_name
    # These two names are read only while monitoring_enabled is true (the exporters, the Redis task and the Postgres database task).
    redis_exporter_password    = var.redis_exporter_password_name
    postgres_exporter_password = var.postgres_exporter_password_name
    # These two names are used only by the OpenMetadata containers, so they appear in the task definitions and in the grant only while the flag is on.
    openmetadata_admin_password = var.openmetadata_admin_password_name
    openmetadata_db_password    = var.openmetadata_db_password_name
  }, local.model_api_secret_names, local.streamlit_secret_names, var.airflow_lineage_http_enabled ? { openmetadata_bot_lineage = var.openmetadata_bot_token_names["lineage"] } : {})

  # A SecureString parameter ARN is the name without its leading slash after "parameter/". It is built from the name: no data source reads the parameter, so no value
  # enters the plan or the state. The variable validation guarantees the leading slash.
  secret_arn = { for key, name in local.secret_names : key => "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${name}" }

  services = merge(
    {
      postgres = {
        task_role_arn = local.pg_restore_on ? var.postgres_restore_task_role_arn : var.control_plane_task_role_arn
        containers    = local.postgres_containers
        volumes       = merge({ postgres_data = "${var.data_mount_path}/postgres" }, local.pg_restore_on ? { postgres_restore = local.pg_restore_path } : {})
      }
      redis = {
        task_role_arn = var.control_plane_task_role_arn
        containers    = local.redis_containers
        volumes       = {}
      }
      polaris = {
        task_role_arn = var.polaris_task_role_arn
        containers    = local.polaris_containers
        volumes       = {}
      }
      airflow_apiserver = {
        task_role_arn = var.control_plane_task_role_arn
        containers    = local.airflow_apiserver_containers
        volumes       = merge(local.airflow_code_volumes, local.airflow_state_volumes)
      }
      # Under the LocalExecutor every DAG step runs in the scheduler's task, so the scheduler alone takes the launch role (owner, Nov 7 2026).
      airflow_scheduler = {
        task_role_arn = coalesce(var.airflow_launch_task_role_arn, var.control_plane_task_role_arn)
        containers    = local.airflow_scheduler_containers
        volumes       = merge(local.airflow_code_volumes, local.airflow_state_volumes)
      }
      airflow_dag_processor = {
        task_role_arn = var.control_plane_task_role_arn
        containers    = local.airflow_dag_processor_containers
        volumes       = merge(local.airflow_code_volumes, { airflow_logs = local.airflow_state_volumes.airflow_logs })
      }
      airflow_triggerer = {
        task_role_arn = var.control_plane_task_role_arn
        containers    = local.airflow_triggerer_containers
        volumes       = merge(local.airflow_code_volumes, { airflow_logs = local.airflow_state_volumes.airflow_logs })
      }
    },
    {
      for key, service in {
        openmetadata = {
          task_role_arn = var.control_plane_task_role_arn
          containers    = local.openmetadata_containers
          volumes       = { opensearch_data = local.om_search_data }
        }
      } : key => service if local.om_on
    },
    {
      for key, service in {
        mlflow = {
          task_role_arn = var.mlflow_task_role_arn
          containers    = local.mlflow_containers
          volumes       = {}
        }
      } : key => service if var.mlflow_enabled
    },
    {
      for key, service in {
        model_api = {
          task_role_arn = var.model_api_task_role_arn
          containers    = local.model_api_containers
          volumes       = {}
        }
      } : key => service if var.model_api_enabled
    },
    {
      for key, service in {
        streamlit = {
          task_role_arn = var.streamlit_task_role_arn
          containers    = local.streamlit_containers
          volumes       = {}
        }
      } : key => service if var.streamlit_enabled
    },
    {
      for key, service in {
        evidently_ui = {
          task_role_arn = var.evidently_ui_task_role_arn
          containers    = local.evidently_ui_containers
          volumes       = { evidently_workspace = local.evidently_ui_workspace, code_repo = local.code_path }
        }
      } : key => service if var.evidently_ui_enabled
    },
    {
      for key, service in {
        postgres_backup = {
          task_role_arn = var.postgres_backup_task_role_arn
          containers    = local.postgres_backup_containers
          volumes       = { postgres_backup = local.pg_backup_path }
        }
      } : key => service if local.pg_backup_on
    },
    {
      for key, service in {
        monitoring = {
          task_role_arn = var.control_plane_task_role_arn
          containers    = local.monitoring_containers
          volumes       = local.monitoring_volumes
        }
      } : key => service if var.monitoring_enabled
    },
    {
      for key, service in {
        prometheus_history = {
          task_role_arn = var.prometheus_history_task_role_arn
          containers    = local.prometheus_history_containers
          volumes       = { prometheus_data = "${var.data_mount_path}/prometheus", code_monitoring_package = "${local.code_path}/monitoring" }
        }
      } : key => service if local.prometheus_history_on
    }
  )

  serving_keys        = ["model_api", "streamlit"]
  serving_containers  = flatten([for key, service in local.services : service.containers if contains(local.serving_keys, key)])
  other_containers    = concat(flatten([for key, service in local.services : service.containers if !contains(local.serving_keys, key)]), flatten([for task in local.one_shot_tasks : task.containers]))
  all_containers      = concat(flatten([for service in local.services : service.containers]), flatten([for task in local.one_shot_tasks : task.containers]))
  reserved_memory_mib = sum([for service in local.services : sum([for container in service.containers : container.memoryReservation])])
  hard_memory_mib     = sum([for container in local.all_containers : container.memory])
  memory_budget_mib   = var.host_memory_mib - var.other_services_reserve_mib
  # The job memory is the one cap value the owner sets (host_job_cap_mib). It is rendered into the Airflow containers, whose own reservations are part of
  # reserved_memory_mib, so it cannot be computed from the room without a cycle; the output host_job_memory_mib checks that it fits the room instead.
  host_job_memory_mib = var.host_job_cap_mib
  # The capacity binding: the job memory (the cap) and the inputs it must fit. The jobs stack labels the init container of every host
  # revision with it, and the launch preflight runs a host job only from a revision bound to the usable-memory inputs in HAI_LAUNCH_HOST_CAPACITY.
  host_capacity_binding = format(
    "job_memory_mib=%d usable_memory_mib=%d system_reserve_mib=%d service_reservations_mib=%d",
    local.host_job_memory_mib, var.host_usable_memory_mib, var.host_system_reserve_mib, local.reserved_memory_mib
  )
  secret_arns_used    = sort(distinct(flatten([for container in local.all_containers : [for secret in lookup(container, "secrets", []) : secret.valueFrom]])))
  serving_secret_arns = sort(distinct(flatten([for container in local.serving_containers : [for secret in lookup(container, "secrets", []) : secret.valueFrom]])))
  other_secret_arns   = sort(distinct(flatten([for container in local.other_containers : [for secret in lookup(container, "secrets", []) : secret.valueFrom]])))
  secret_names_used   = sort([for key, arn in local.secret_arn : local.secret_names[key] if contains(local.secret_arns_used, arn)])
}

resource "aws_ecs_task_definition" "service" {
  #checkov:skip=CKV_AWS_336:Postgres, Redis, Polaris and Airflow write to their own paths; a read-only root file system would stop them.
  for_each = local.services

  # The project user cannot deregister task definitions (foundation policy), so Terraform keeps a replaced or destroyed
  # revision registered (it stays active until deregistered separately) instead of failing the apply.
  skip_destroy = true

  family                   = format(local.name, each.key)
  requires_compatibilities = ["EC2"]
  network_mode             = "host"
  execution_role_arn       = contains(local.serving_keys, each.key) ? var.serving_execution_role_arn : var.execution_role_arn
  task_role_arn            = each.value.task_role_arn
  container_definitions    = jsonencode(local.service_containers[each.key])
  tags                     = local.tags

  # Set to the provider defaults so that the plan knows them: the approval pin of the task settings cannot bind a value that is unknown.
  enable_fault_injection = false

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  # The model API listens on every host address, so it may start only on a host whose boot script (infra/iam) wrote this attribute after it checked the firewall that
  # restricts the API's port. On any other host the task stays unplaced and nothing listens.
  dynamic "placement_constraints" {
    for_each = each.key == "model_api" ? ["memberOf"] : []

    content {
      type       = placement_constraints.value
      expression = "attribute:host_firewall == model_api_port_restricted"
    }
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

    precondition {
      condition     = local.reserved_memory_mib <= local.memory_budget_mib
      error_message = "The control-plane memory reservations exceed the host memory minus the reserve kept for the operating system and the later services."
    }

    precondition {
      condition     = local.hard_memory_mib <= var.host_memory_mib - var.host_system_reserve_mib
      error_message = "If every container, including the one-shot tasks, reached its hard memory limit, the host would keep less than its system reserve for the operating system and the ECS agent."
    }

    precondition {
      condition     = local.reserved_cpu_units <= var.host_cpu_units - var.job_cpu_units
      error_message = "The services reserve more CPU units than the host keeps beside the largest job, so the job would not be placed or would starve the services."
    }

    precondition {
      condition     = alltrue([for container in each.value.containers : container.memory >= container.memoryReservation])
      error_message = "Every container hard memory limit must be at least its reservation."
    }
  }
}

resource "aws_ecs_service" "service" {
  for_each = { for key, service in local.services : key => service if key != "openmetadata" && !contains(local.serving_keys, key) }

  name                               = format(local.name, each.key)
  cluster                            = var.cluster_name
  task_definition                    = aws_ecs_task_definition.service[each.key].arn
  desired_count                      = 1
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
  enable_ecs_managed_tags            = true
  propagate_tags                     = local.task_tag_source
  tags                               = local.tags

  capacity_provider_strategy {
    capacity_provider = var.ec2_capacity_provider_name
    weight            = 1
    base              = 1
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
}

# The catalog service has its own resource so that the desired_count exception covers it alone: the fixed services keep their count reconciled.
resource "aws_ecs_service" "catalog" {
  for_each = { for key, value in local.services : key => value if key == "openmetadata" }

  name                               = format(local.name, each.key)
  cluster                            = var.cluster_name
  task_definition                    = aws_ecs_task_definition.service[each.key].arn
  desired_count                      = 1
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
  enable_ecs_managed_tags            = true
  propagate_tags                     = local.task_tag_source
  tags                               = local.tags

  capacity_provider_strategy {
    capacity_provider = var.ec2_capacity_provider_name
    weight            = 1
    base              = 1
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  # host_session stop scales this service to zero before the host goes off, and start sets it back to one. Terraform must not read that as drift.
  lifecycle {
    ignore_changes = [desired_count]
  }
}

# GitHub registers a new task definition revision for each model API or dashboard release and updates the corresponding service.
# An owner apply must not roll such a release back, so these two services ignore changes to task_definition.
# Two attributes of the stack's own task definition must still reach a service that already runs, so replace_triggered_by watches them. An owner apply that changes one of
# them replaces the service, and the new service starts on the stack's revision:
# - The execution role. An older revision names the shared task execution role and, for the model API, the shared Redis password. GitHub renders its next revision from the
#   running one, and the release check refuses that password, so the first release would fail.
# - The placement constraint. An older model API revision has none and could start on a host whose firewall does not restrict the API's port. The dashboard has no
#   constraint, so this one never replaces it.
# The service stops for the drain and the start of that one apply. A later apply with the same role and the same constraint leaves the running revision alone. A change of
# anything else, such as only the hashes of the API keys, reaches the API at its next start, not through an apply.
resource "aws_ecs_service" "serving" {
  for_each = { for key, service in local.services : key => service if contains(local.serving_keys, key) }

  name                               = format(local.name, each.key)
  cluster                            = var.cluster_name
  task_definition                    = aws_ecs_task_definition.service[each.key].arn
  desired_count                      = 1
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
  enable_ecs_managed_tags            = true
  propagate_tags                     = local.task_tag_source
  tags                               = local.tags

  capacity_provider_strategy {
    capacity_provider = var.ec2_capacity_provider_name
    weight            = 1
    base              = 1
  }

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  lifecycle {
    ignore_changes       = [task_definition]
    replace_triggered_by = [aws_ecs_task_definition.service[each.key].execution_role_arn, aws_ecs_task_definition.service[each.key].placement_constraints]
  }
}
