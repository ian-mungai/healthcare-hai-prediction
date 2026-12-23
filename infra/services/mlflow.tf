locals {
  mlflow_port = 5100

  # The server proxies artifact uploads (--serve-artifacts), so a training job never holds an S3 permission on the mlflow/ prefix. The backend store is the host
  # Postgres on loopback. The database password reaches the server only as the task secret PGPASSWORD, which libpq reads. Telemetry stays off.
  mlflow_containers = [
    merge(local.container_defaults, {
      name                   = "mlflow"
      image                  = lookup(local.image, "mlflow", "")
      user                   = "10005:10005"
      readonlyRootFilesystem = true
      # Measured peak 1869 MiB in the first 90 s with basic auth on, Nov 5 2026. Keep this limit until a fresh measurement supports a change.
      memory            = 2560
      memoryReservation = 576
      stopTimeout       = 60
      # start_server.py first checks the schema revision of both databases and refuses to start the server over one that is not at the head of this MLflow (services/mlflow/schema_check.py).
      entryPoint = ["python", "-I", "/opt/mlflow/start_server.py"]
      # While monitoring is on, MLflow also writes its own request counters (prometheus-flask-exporter, in the rebuilt image) to a folder in /tmp, which is a
      # 256 MiB temporary file system; one worker keeps the counters in one process. The host state exporter relays them to Prometheus with the admin credential.
      command = concat([
        "--host", "0.0.0.0",
        "--port", tostring(local.mlflow_port),
        "--workers", "1",
        "--serve-artifacts",
        "--artifacts-destination", "s3://${coalesce(var.mlflow_artifact_bucket, "unset")}/mlflow/",
        "--allowed-hosts", "127.0.0.1:${local.mlflow_port},localhost:${local.mlflow_port},${coalesce(var.host_private_ip, "unset")}:${local.mlflow_port}",
      ], var.monitoring_enabled ? ["--expose-prometheus", "/tmp/mlflow_metrics"] : [])
      environment = [
        { name = "AWS_REGION", value = var.aws_region },
        { name = "DO_NOT_TRACK", value = "true" },
        { name = "HOME", value = "/tmp" },
        { name = "MLFLOW_ADMIN_USERNAME", value = "admin" },
        { name = "MLFLOW_AUTH_DATABASE_URI", value = "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow_auth" },
        { name = "MLFLOW_BACKEND_STORE_URI", value = "postgresql+psycopg2://mlflow@127.0.0.1:5432/mlflow" },
        { name = "MLFLOW_DISABLE_TELEMETRY", value = "true" },
        # Workspaces on: with them off MLflow 3.18.0 lets every login create experiments and registered models whatever its grants, so no login could be read-only.
        # The default workspace is created by the server at start and holds the existing resources (checked on a server that ran without workspaces first).
        { name = "MLFLOW_ENABLE_WORKSPACES", value = "true" },
        # The server uploads every artifact (--serve-artifacts) and names the data key on each upload: MLflow 3.18.0 passes this JSON object as the ExtraArgs of its S3
        # upload_file calls (store/artifact/s3_artifact_repo.py). The bucket default stays SSE-S3, so an upload that names nothing is denied by the bucket policy. The
        # placeholder - before the key exists is no key, so the upload fails closed.
        { name = "MLFLOW_S3_UPLOAD_EXTRA_ARGS", value = jsonencode({ ServerSideEncryption = "aws:kms", SSEKMSKeyId = coalesce(var.data_key_arn, "-") }) },
      ]
      secrets = [
        { name = "PGPASSWORD", valueFrom = local.secret_arn["mlflow_db_password"] },
        { name = "MLFLOW_ADMIN_PASSWORD", valueFrom = local.secret_arn["mlflow_admin_password"] },
      ]
      portMappings = [{ containerPort = local.mlflow_port, hostPort = local.mlflow_port, protocol = "tcp" }]
      linuxParameters = {
        capabilities = { add = [], drop = ["ALL"] }
        tmpfs        = [{ containerPath = "/tmp", size = 256, mountOptions = ["nosuid"] }]
      }
      healthCheck = {
        command     = ["CMD", "python", "-c", "import sys, urllib.error, urllib.request\ntry:\n urllib.request.urlopen('http://127.0.0.1:${local.mlflow_port}/health', timeout=2).close()\nexcept urllib.error.HTTPError as error:\n sys.exit(0 if error.code == 401 else 1)"]
        interval    = 15
        timeout     = 5
        retries     = 10
        startPeriod = 60
      }
      restartPolicy    = local.restart_policy
      logConfiguration = lookup(local.log_configuration, "mlflow", null)
    }),
  ]
}
