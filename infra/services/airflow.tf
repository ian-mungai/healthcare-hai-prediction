locals {
  # Every DAG step launches its job through the direct ECS launch library (orchestration/airflow_steps.py). It imports these modules, reads these tables and
  # measures the free space of the scratch volume, so every Airflow container receives them.
  airflow_launch_files = {
    code_airflow_steps        = "orchestration/airflow_steps.py"
    code_ecs_preflight        = "orchestration/ecs_preflight.py"
    code_ecs_adapter          = "orchestration/ecs_adapter.py"
    code_ecs_launch           = "orchestration/ecs_launch.py"
    code_ecs_launch_operator  = "orchestration/ecs_launch_operator.py"
    code_ecs_launch_provider  = "orchestration/ecs_launch_provider.py"
    code_promotion_chain      = "orchestration/promotion_chain.py"
    code_ecs_lineage          = "orchestration/ecs_lineage.py"
    code_archive_reader       = "orchestration/archive_reader.py"
    code_run_manifest         = "orchestration/run_manifest.py"
    code_local_declarations   = "orchestration/local_declarations.py"
    code_raw_lineage          = "orchestration/raw_lineage.py"
    code_snapshots            = "orchestration/snapshots.py"
    code_launch_facet         = "data_contracts/orchestration/launch_lineage_facet.schema.json"
    code_snapshot_schema      = "data_contracts/orchestration/snapshot_record.schema.json"
    code_input_schema         = "data_contracts/orchestration/input_snapshot_record.schema.json"
    code_openlineage_core     = "data_contracts/openlineage/OpenLineage-2-0-2.json"
    code_openlineage_legacy   = "data_contracts/openlineage/OpenLineage-1-0-2.json"
    code_openlineage_version  = "data_contracts/openlineage/DatasetVersionDatasetFacet-1-0-0.json"
    code_glue_connector       = "config/metadata/ingestion/glue.json"
    code_athena_mirror        = "config/lakehouse/athena_mirror.json"
    code_silver_contract      = "data_contracts/lakehouse/silver_publish.json"
    code_gold_contract        = "data_contracts/lakehouse/gold_contract.json"
    code_features_contract    = "data_contracts/lakehouse/features_publish.json"
    code_feature_schema       = "data_contracts/features/feature_schema.json"
    code_silver_sources       = "dbt/models/silver/staging/_bronze__sources.yml"
    code_training_approvals   = "orchestration/training_approvals.py"
    code_ingestion_schedule   = "orchestration/ingestion_schedule.py"
    code_ingestion_timetables = "orchestration/ingestion_timetables.py"
    code_jobs_table           = "config/orchestration/ecs_broker_jobs.json"
    code_jobs_schema          = "config/orchestration/ecs_broker_jobs.schema.json"
    code_host_jobs            = "config/orchestration/host_jobs.json"
    code_direct_jobs          = "config/orchestration/direct_jobs.json"
    code_launch_config        = "config/orchestration/ecs_launch.json"
    code_bronze_tables        = "config/lakehouse/bronze_tables.json"
    code_lakehouse_init       = "scripts/lakehouse/__init__.py"
    code_bronze_dispatch      = "scripts/lakehouse/bronze_dispatch.py"
    code_layer_report         = "orchestration/layer_report.py"
    code_layer_acceptance     = "scripts/lakehouse/layer_acceptance.py"
    code_silver_carry         = "scripts/lakehouse/silver_carry.py"
    code_publish_record       = "scripts/lakehouse/gold_publish_record.py"
    code_lakehouse_pins       = "scripts/lakehouse/pins.py"
    code_version_listing      = "scripts/lakehouse/version_listing.py"
    code_process              = "scripts/process.py"
    code_data_key             = "scripts/data_key.py"
    code_s3_listing           = "scripts/s3_listing.py"
  }

  airflow_launch_volumes = merge({ for name, path in local.airflow_launch_files : name => "${local.code_path}/${path}" }, { job_scratch = var.airflow_launch_scratch_path })

  # The Airflow pool that limits the tasks launching a host job to what the host holds. It has one slot for each airflow_pool_slot_cpu_units of the CPU the
  # services leave for jobs (job_cpu_units, 3072: 48 slots of 64 units, finer than 128 so that a large model set and two small ones fit the pool at every job
  # cap the services can have), and a job task takes the slots of its share of the host (orchestration/dag_runtime.py), so a job that reserves the whole job
  # room runs alone and jobs that reserve less share the host while they fit. The six model sets run in two waves (owner, Nov 13 and Nov 17 2026): a model
  # set also takes its slots as its priority weight, so the scheduler starts the large sets first. The training launch tasks take their slots the same way and
  # each runs one at a time, so m3 (Mixed effects) trains alone and m4 (Gradient boosting) beside one other training. The migrate container creates the pool (airflow pools set is an upsert)
  # and every Airflow container names it, its slots and the CPU of one slot (HAI_LAUNCH_POOL, HAI_LAUNCH_POOL_SLOTS, HAI_LAUNCH_POOL_SLOT_CPU_UNITS).
  airflow_launch_pool         = "host_jobs"
  airflow_pool_slot_cpu_units = 64
  airflow_pool_slots          = floor(var.job_cpu_units / local.airflow_pool_slot_cpu_units)
  airflow_launch_host         = var.host_private_ip

  # What orchestration/airflow_steps.py reads to launch a job (its SETTINGS), all from existing variables. None is a secret: the step signs with the task
  # role and reads the record prefix from config/orchestration/ecs_launch.json. A value with no source yet is empty, and the step refuses by the setting's
  # name. The bucket is airflow_launch_bucket_name and the host address host_private_ip, both required once the
  # scheduler runs as the launch role.
  airflow_launch_environment = {
    AWS_REGION      = var.aws_region
    HAI_LAUNCH_POOL = local.airflow_launch_pool
    # The bucket policy denies a write that does not name the data key; the launch records name it, and "-" is refused by the writer.
    DATA_KEY_ARN = coalesce(var.data_key_arn, "-")
    # What orchestration/dag_runtime.py weighs a job by: the pool's slots and the CPU units of one slot.
    HAI_LAUNCH_POOL_SLOTS          = tostring(local.airflow_pool_slots)
    HAI_LAUNCH_POOL_SLOT_CPU_UNITS = tostring(local.airflow_pool_slot_cpu_units)
    HAI_LAUNCH_CLUSTER             = var.cluster_name
    # The host auto scaling group that the evidence task of a silver or gold DAG describes for the host check of the acceptance report.
    HAI_LAUNCH_HOST_GROUP    = "${var.project_name}_host_${var.environment}"
    HAI_LAUNCH_FAMILY_PREFIX = "${var.project_name}_job_"
    HAI_LAUNCH_FAMILY_SUFFIX = "_host_${var.environment}"
    HAI_LAUNCH_PROJECT_TAG   = var.project_tag
    HAI_LAUNCH_LOG_GROUP     = "${var.project_name}_jobs_${var.environment}"
    HAI_LAUNCH_HOST_PROVIDER = var.ec2_capacity_provider_name
    HAI_LAUNCH_BUCKET        = var.airflow_launch_bucket_name == null ? "" : var.airflow_launch_bucket_name
    HAI_LAUNCH_POLARIS_URI   = local.airflow_launch_host == null ? "" : "http://${local.airflow_launch_host}:8181/api/catalog"
    HAI_LAUNCH_MLFLOW_URI    = local.airflow_launch_host == null ? "" : "http://${local.airflow_launch_host}:5100"
    HAI_LAUNCH_SCRATCH_PATH  = "/opt/hai/job_scratch"
    # The deployment's environment, which orchestration/ingestion_schedule.py reads: ingestion_dag runs on its monthly schedule only where this is prod.
    HAI_ENVIRONMENT = var.environment
    # The host job cap in MiB (Nov 11 2026), read by the preflight at every host launch: the one variable host_job_cap_mib. It comes from the variable alone,
    # because the room it must fit counts the reservations of these Airflow containers, so it cannot be computed here without a cycle.
    HAI_LAUNCH_HOST_JOB_CAP_MIB = tostring(local.host_job_memory_mib)
    # The usable-memory inputs a host revision must be bound to. Variables only, for the same reason.
    HAI_LAUNCH_HOST_HOLD_PARAMETER = var.host_launch_hold_parameter_name
    # A present or unreadable services apply lock refuses every host launch.
    HAI_LAUNCH_APPLY_LOCK_PARAMETER = var.services_apply_lock_parameter_name
    HAI_LAUNCH_HOST_CAPACITY        = format("usable_memory_mib=%d system_reserve_mib=%d", var.host_usable_memory_mib, var.host_system_reserve_mib)
    # The parameter that names the code run CI staged last. A scheduled publisher run takes its code from it and is bound to that code run once. The launch
    # role may read this one parameter (infra/iam ReadCurrentCodeRun) and nothing else under the project folder.
    HAI_LAUNCH_CURRENT_CODE_RUN_PARAMETER = "/${var.project_name}/current_code_run"
  }
  airflow_migrate_last = "airflow db migrate\nexec airflow pools set ${local.airflow_launch_pool} ${local.airflow_pool_slots} 'Host jobs: one slot for each ${local.airflow_pool_slot_cpu_units} CPU units of job room'"

  airflow_launch_mounts = concat(
    [for name, path in local.airflow_launch_files : { sourceVolume = name, containerPath = "/opt/hai/${path}", readOnly = true }],
    [{ sourceVolume = "job_scratch", containerPath = "/opt/hai/job_scratch", readOnly = true }]
  )

  airflow_code_volumes = merge({
    code_dags = "${local.code_path}/dags"
    # The plugin that registers the ingestion timetables (airflow_plugins/hai_timetables.py): Airflow loads a custom timetable only from its plugins folder.
    code_airflow_plugins    = "${local.code_path}/airflow_plugins"
    code_orchestration_init = "${local.code_path}/orchestration/__init__.py"
    code_interface          = "${local.code_path}/orchestration/interface.py"
    code_dag_runtime        = "${local.code_path}/orchestration/dag_runtime.py"
    code_training_contract  = "${local.code_path}/orchestration/training_contract.py"
    code_lineage            = "${local.code_path}/services/lineage"
  }, local.airflow_launch_volumes)

  airflow_state_volumes = {
    airflow_logs = "${var.data_mount_path}/airflow/logs"
  }

  airflow_code_mounts = concat([
    { sourceVolume = "code_dags", containerPath = "/opt/airflow/dags", readOnly = true },
    { sourceVolume = "code_airflow_plugins", containerPath = "/opt/airflow/plugins", readOnly = true },
    { sourceVolume = "code_orchestration_init", containerPath = "/opt/hai/orchestration/__init__.py", readOnly = true },
    { sourceVolume = "code_interface", containerPath = "/opt/hai/orchestration/interface.py", readOnly = true },
    { sourceVolume = "code_dag_runtime", containerPath = "/opt/hai/orchestration/dag_runtime.py", readOnly = true },
    { sourceVolume = "code_training_contract", containerPath = "/opt/hai/orchestration/training_contract.py", readOnly = true },
    { sourceVolume = "code_lineage", containerPath = "/opt/hai/hai_lineage", readOnly = true },
    { sourceVolume = "airflow_logs", containerPath = "/opt/airflow/logs", readOnly = false },
  ], local.airflow_launch_mounts)

  # With airflow_lineage_http_enabled the scheduler, which runs every task (LocalExecutor), sends the OpenLineage events over HTTP only to OpenMetadata's
  # lineage route with the lineage bot credential, injected as an ECS secret so no file holds it, and the 5 second limit of the provider and the client.
  # The provider then has no config file and no transport setting, so the OpenLineage client reads its OPENLINEAGE__TRANSPORT__ variables, and the scheduler
  # alone switches the provider back on (AIRFLOW__OPENLINEAGE__DISABLED false). The type is the project transport of the mounted services/lineage/http_transport.py (PYTHONPATH /opt/hai), the client's HTTP transport
  # with eventTime sent in the UTC Z form, which OpenMetadata accepts and its +00:00 form it refuses. With the flag false these maps are empty and the task definitions are as before.
  airflow_lineage_http_environment = var.airflow_lineage_http_enabled ? {
    AIRFLOW__OPENLINEAGE__DISABLED     = "false"
    AIRFLOW__OPENLINEAGE__TRANSPORT    = ""
    OPENLINEAGE__TRANSPORT__TYPE       = "hai_lineage.http_transport.UtcHttpTransport"
    OPENLINEAGE__TRANSPORT__URL        = var.airflow_lineage_url
    OPENLINEAGE__TRANSPORT__ENDPOINT   = "api/v1/openlineage/lineage"
    OPENLINEAGE__TRANSPORT__TIMEOUT    = "5"
    OPENLINEAGE__TRANSPORT__AUTH__TYPE = "api_key"
  } : {}

  airflow_lineage_http_secrets = var.airflow_lineage_http_enabled ? [{ name = "OPENLINEAGE__TRANSPORT__AUTH__API_KEY", valueFrom = local.secret_arn["openmetadata_bot_lineage"] }] : []

  airflow_scheduler_environment = [for name, value in merge(local.airflow_environment_map, local.airflow_lineage_http_environment) : { name = name, value = value }]

  # The tasks name the tables of the Glue mirror in their lineage. A set with the short names has no such variable, so its task definitions stay what they are.
  airflow_glue_environment = var.glue_name_format == "%s" ? {} : { HAI_GLUE_NAME_FORMAT = var.glue_name_format }

  # Airflow sends its metrics over UDP to the StatsD exporter on this host. The settings exist only while monitoring_enabled is true, so the flag off leaves the
  # Airflow task definitions as they were.
  airflow_statsd_environment = {
    AIRFLOW__METRICS__STATSD_ON     = "true"
    AIRFLOW__METRICS__STATSD_HOST   = "127.0.0.1"
    AIRFLOW__METRICS__STATSD_PORT   = "9125"
    AIRFLOW__METRICS__STATSD_PREFIX = "airflow"
  }

  airflow_environment_map = merge({
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION             = "true"
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL                = "http://127.0.0.1:8080/execution/"
    AIRFLOW__CORE__EXECUTOR                                = "LocalExecutor"
    AIRFLOW__CORE__LOAD_EXAMPLES                           = "false"
    AIRFLOW__CORE__PARALLELISM                             = tostring(var.airflow_parallelism)
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS          = "true"
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD                = "bash -c 'printf %s \"postgresql+psycopg2://airflow:$AIRFLOW_DB_PASSWORD@127.0.0.1:5432/airflow\"'"
    AIRFLOW__OPENLINEAGE__CONFIG_CONN_ID                   = ""
    AIRFLOW__OPENLINEAGE__DEBUG_MODE                       = "false"
    AIRFLOW__OPENLINEAGE__DISABLED                         = "true"
    AIRFLOW__OPENLINEAGE__DISABLE_SOURCE_CODE              = "true"
    AIRFLOW__OPENLINEAGE__EXECUTION_TIMEOUT                = "5"
    AIRFLOW__OPENLINEAGE__INCLUDE_FULL_TASK_INFO           = "false"
    AIRFLOW__OPENLINEAGE__NAMESPACE                        = "hai-prediction-aws"
    AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT                 = "false"
    AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK                = "true"
    AIRFLOW__SCHEDULER__SCHEDULER_HEALTH_CHECK_SERVER_HOST = "127.0.0.1"
    PYTHONPATH                                             = "/opt/hai"
  }, var.monitoring_enabled ? local.airflow_statsd_environment : {}, local.airflow_launch_environment, local.airflow_glue_environment)

  airflow_environment = [for name, value in local.airflow_environment_map : { name = name, value = value }]

  airflow_secrets = [
    { name = "AIRFLOW__API__SECRET_KEY", valueFrom = local.secret_arn["airflow_api_secret_key"] },
    { name = "AIRFLOW__API_AUTH__JWT_SECRET", valueFrom = local.secret_arn["airflow_jwt_secret"] },
    { name = "AIRFLOW__CORE__FERNET_KEY", valueFrom = local.secret_arn["airflow_fernet_key"] },
    { name = "AIRFLOW_DB_PASSWORD", valueFrom = local.secret_arn["airflow_db_password"] },
  ]

  airflow_container_defaults = merge(local.container_defaults, {
    image       = local.image["airflow"]
    user        = "50000:0"
    environment = local.airflow_environment
    secrets     = local.airflow_secrets
    mountPoints = local.airflow_code_mounts
    stopTimeout = 60
    linuxParameters = {
      capabilities = { add = [], drop = ["ALL"] }
    }
    systemControls = []
    volumesFrom    = []
  })

  airflow_wait_for_migrations = "airflow db check-migrations --migration-wait-timeout 600"

  airflow_apiserver_script = "exec airflow api-server --host 127.0.0.1 --port 8080"

  airflow_migrate_script = <<-EOT
    for attempt in $(seq 1 60); do airflow db check && break; sleep 5; done
    ${local.airflow_migrate_last}
  EOT

  airflow_apiserver_containers = [
    merge(local.airflow_container_defaults, {
      name              = "airflow_migrate"
      essential         = false
      memory            = local.memory_profile.airflow_migrate.limit
      memoryReservation = local.memory_profile.airflow_migrate.reservation
      command           = ["bash", "-ec", local.airflow_migrate_script]
      mountPoints       = []
      logConfiguration  = local.log_configuration["airflow_migrate"]
    }),
    merge(local.airflow_container_defaults, {
      name              = "airflow_apiserver"
      memory            = local.memory_profile.airflow_apiserver.limit
      memoryReservation = local.memory_profile.airflow_apiserver.reservation
      command           = ["bash", "-ec", local.airflow_apiserver_script]
      mountPoints       = local.airflow_code_mounts
      portMappings      = [{ containerPort = 8080, hostPort = 8080, protocol = "tcp" }]
      dependsOn         = [{ containerName = "airflow_migrate", condition = "SUCCESS" }]
      healthCheck = {
        command     = ["CMD", "curl", "--fail", "--silent", "http://127.0.0.1:8080/api/v2/version"]
        interval    = 30
        timeout     = 5
        retries     = 10
        startPeriod = 60
      }
      restartPolicy    = local.restart_policy
      logConfiguration = local.log_configuration["airflow_apiserver"]
    }),
  ]

  airflow_scheduler_containers = [
    merge(local.airflow_container_defaults, {
      name              = "airflow_scheduler"
      environment       = local.airflow_scheduler_environment
      secrets           = concat(local.airflow_secrets, local.airflow_lineage_http_secrets)
      memory            = local.memory_profile.airflow_scheduler.limit
      memoryReservation = local.memory_profile.airflow_scheduler.reservation
      command           = ["bash", "-ec", "${local.airflow_wait_for_migrations}\nexec airflow scheduler --skip-serve-logs"]
      mountPoints       = local.airflow_code_mounts
      portMappings      = [{ containerPort = 8974, hostPort = 8974, protocol = "tcp" }]
      healthCheck = {
        command     = ["CMD", "curl", "--fail", "--silent", "http://127.0.0.1:8974/health"]
        interval    = 30
        timeout     = 5
        retries     = 10
        startPeriod = 90
      }
      restartPolicy    = local.restart_policy
      logConfiguration = local.log_configuration["airflow_scheduler"]
    }),
  ]

  airflow_dag_processor_containers = [
    merge(local.airflow_container_defaults, {
      name              = "airflow_dag_processor"
      memory            = local.memory_profile.airflow_dag_proc.limit
      memoryReservation = local.memory_profile.airflow_dag_proc.reservation
      command           = ["bash", "-ec", "${local.airflow_wait_for_migrations}\nexec airflow dag-processor"]
      healthCheck = {
        command     = ["CMD-SHELL", "airflow jobs check --job-type DagProcessorJob --local"]
        interval    = 30
        timeout     = 20
        retries     = 10
        startPeriod = 90
      }
      restartPolicy    = local.restart_policy
      logConfiguration = local.log_configuration["airflow_dag_processor"]
    }),
  ]

  airflow_triggerer_containers = [
    merge(local.airflow_container_defaults, {
      name              = "airflow_triggerer"
      memory            = local.memory_profile.airflow_triggerer.limit
      memoryReservation = local.memory_profile.airflow_triggerer.reservation
      command           = ["bash", "-ec", "${local.airflow_wait_for_migrations}\nexec airflow triggerer --skip-serve-logs"]
      healthCheck = {
        command     = ["CMD-SHELL", "airflow jobs check --job-type TriggererJob --local"]
        interval    = 30
        timeout     = 20
        retries     = 10
        startPeriod = 90
      }
      restartPolicy    = local.restart_policy
      logConfiguration = local.log_configuration["airflow_triggerer"]
    }),
  ]
}
