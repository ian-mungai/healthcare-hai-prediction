locals {
  postgres_containers = concat([
    merge(local.container_defaults, {
      name              = "postgres"
      image             = local.image["postgres"]
      user              = "999:999"
      memory            = local.memory_profile.postgres.limit
      memoryReservation = local.memory_profile.postgres.reservation
      stopTimeout       = 120
      # The script writes the sign-in rules to PG_HBA_FILE, which is not on the data volume, and hands the arguments and that file to the entry point of the image.
      entryPoint = ["sh", "-ec"]
      command = [
        file("${path.module}/scripts/pg_start.sh"), "pg_start",
        "postgres",
        "-c", "listen_addresses=127.0.0.1",
        "-c", "max_connections=200",
        "-c", "shared_buffers=512MB",
        "-c", "effective_cache_size=1GB",
      ]
      environment = [
        { name = "PG_HBA_FILE", value = "/tmp/pg_hba.conf" },
        { name = "POSTGRES_DB", value = "polaris" },
        { name = "POSTGRES_INITDB_ARGS", value = "--encoding UTF8 --data-checksums --auth-host=scram-sha-256" },
        { name = "POSTGRES_USER", value = "polaris" },
      ]
      secrets      = [{ name = "POSTGRES_PASSWORD", valueFrom = local.secret_arn["postgres_password"] }]
      portMappings = [{ containerPort = 5432, hostPort = 5432, protocol = "tcp" }]
      mountPoints  = [{ sourceVolume = "postgres_data", containerPath = "/var/lib/postgresql/data", readOnly = false }]
      linuxParameters = {
        sharedMemorySize = 256
      }
      healthCheck = {
        command     = ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U polaris -d polaris"]
        interval    = 10
        timeout     = 5
        retries     = 10
        startPeriod = 60
      }
      restartPolicy    = local.restart_policy
      logConfiguration = local.log_configuration["postgres"]
    }),
    # One script with restore on and off: it creates the roles and every missing database, repeats safely on every start and always ends its log with the line that
    # host_session waits for. RESTORE_DIR switches the restore on: only then is there a fetch container, a restore folder and a dump to restore.
    merge(local.container_defaults, {
      name              = "postgres_databases"
      image             = local.image["postgres"]
      user              = "999:999"
      essential         = false
      memory            = local.pg_restore_on ? 512 : 128
      memoryReservation = 64
      entryPoint        = ["sh", "-ec"]
      command           = [file("${path.module}/scripts/pg_databases.sh")]
      environment = concat(local.pg_client_environment, [
        { name = "PG_DATABASES", value = join(" ", local.postgres_database_pairs) },
        { name = "PG_ROLES", value = join(" ", local.postgres_role_pairs) },
        ], local.pg_restore_on ? [
        { name = "RESET_SCHEMAS", value = "polaris_schema" },
        { name = "RESTORE_DIR", value = "/restore" },
        { name = "RESTORE_SECONDS", value = "1200" },
      ] : [])
      secrets = concat([
        { name = "AIRFLOW_DB_PASSWORD", valueFrom = local.secret_arn["airflow_db_password"] },
        { name = "PGPASSWORD", valueFrom = local.secret_arn["postgres_password"] },
        { name = "POLARIS_DB_PASSWORD", valueFrom = local.secret_arn["polaris_db_password"] },
      ], var.mlflow_enabled ? [{ name = "MLFLOW_DB_PASSWORD", valueFrom = local.secret_arn["mlflow_db_password"] }] : [], local.om_on ? [{ name = "OPENMETADATA_DB_PASSWORD", valueFrom = local.secret_arn["openmetadata_db_password"] }] : [], var.monitoring_enabled ? [{ name = "POSTGRES_EXPORTER_PASSWORD", valueFrom = local.secret_arn["postgres_exporter_password"] }] : [])
      dependsOn        = concat([{ containerName = "postgres", condition = "HEALTHY" }], local.pg_restore_on ? [{ containerName = "postgres_restore_fetch", condition = "SUCCESS" }] : [])
      logConfiguration = local.log_configuration["postgres_databases"]
    }, local.pg_restore_on ? { mountPoints = [{ sourceVolume = "postgres_restore", containerPath = "/restore", readOnly = false }] } : {}),
  ], local.pg_restore_on ? [local.postgres_restore_fetch_container] : [])
}
