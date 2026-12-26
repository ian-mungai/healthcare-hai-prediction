mock_provider "aws" {
  override_during = plan
}

# Persistent OpenMetadata and its OpenSearch node run as one host task behind openmetadata_persistent_enabled, with a one-shot bootstrap task. These cases pin the flag-off
# plan (every limit exactly as before), the flag-on shape, the secret flow, the loopback rules and the memory arithmetic on r7g.xlarge. Every case reads the plan only: no image runs and nothing reaches AWS.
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

  # The committed defaults of the services stack are the live ones (MLflow, model API, page, monitoring, OpenMetadata and HTTP lineage on). Every case here
  # that does not set a switch tests it off, so the fixture sets each one explicitly.
  mlflow_enabled               = false
  monitoring_enabled           = false
  model_api_enabled            = false
  streamlit_enabled            = false
  airflow_lineage_http_enabled = false
  model_api_mlflow_uri         = ""

  log_group_names = {
    postgres     = "/example/postgres"
    redis        = "/example/redis"
    polaris      = "/example/polaris"
    airflow      = "/example/airflow"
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
  }
}

run "flag_off_plans_nothing_new_and_keeps_every_limit" {
  command = plan

  variables {
    openmetadata_persistent_enabled = false
    openmetadata_task_role_arn      = null
  }

  assert {
    condition = (
      !contains(keys(aws_ecs_task_definition.service), "openmetadata") && !contains(keys(aws_ecs_service.catalog), "openmetadata")
      && !contains(keys(aws_ecs_task_definition.one_shot), "openmetadata_bootstrap")
    )
    error_message = "With the flag off the stack plans no OpenMetadata task, service or one-shot."
  }

  assert {
    condition = {
      for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : key => {
        for container in jsondecode(definition.container_definitions) : container.name => [container.memory, container.memoryReservation]
      }
      } == {
      airflow_apiserver     = { airflow_apiserver = [1536, 256], airflow_migrate = [640, 256] }
      airflow_dag_processor = { airflow_dag_processor = [1280, 320] }
      airflow_scheduler     = { airflow_scheduler = [1536, 960] }
      airflow_triggerer     = { airflow_triggerer = [768, 320] }
      host_prepare          = { host_prepare = [128, 64] }
      polaris               = { polaris = [2048, 512] }
      polaris_bootstrap     = { polaris_bootstrap = [1024, 512] }
      postgres              = { postgres = [2048, 192], postgres_databases = [128, 64] }
      redis                 = { redis = [2304, 320] }
    }
    error_message = "With the flag off every hard limit is the deployed one and every reservation is the one of the services stack (the 80% rule of Nov 30 2026)."
  }

  assert {
    condition     = !anytrue([for name in output.parameter_names_used : strcontains(name, "openmetadata")])
    error_message = "With the flag off no task definition reads an OpenMetadata parameter."
  }

  assert {
    condition     = output.host_ports_reachable_from_jobs == { polaris = 8181, redis = 6379 }
    error_message = "With the flag off the job tasks reach only Polaris and Redis."
  }

  assert {
    condition     = !strcontains(jsonencode(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1]), "openmetadata")
    error_message = "With the flag off the database script creates no OpenMetadata role or database."
  }

  assert {
    condition     = !contains(keys(output.task_definition_arns), "openmetadata") && !contains(keys(output.one_shot_run_task), "openmetadata_bootstrap")
    error_message = "With the flag off the outputs name no OpenMetadata task."
  }
}

run "flag_on_adds_one_service_and_one_bootstrap_task" {
  command = plan

  assert {
    condition     = contains(keys(aws_ecs_service.catalog), "openmetadata") && !contains(keys(aws_ecs_service.service), "openmetadata") && contains(keys(aws_ecs_task_definition.service), "openmetadata") && contains(keys(aws_ecs_task_definition.one_shot), "openmetadata_bootstrap")
    error_message = "The flag adds the openmetadata service, its task definition and the openmetadata_bootstrap one-shot."
  }

  assert {
    condition     = [for container in jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions) : container.name] == ["opensearch", "openmetadata_migrate", "openmetadata_server"]
    error_message = "The task runs OpenSearch first, then the migration, then the server."
  }

  assert {
    condition = (
      aws_ecs_task_definition.service["openmetadata"].network_mode == "host" && aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].network_mode == "host"
      && aws_ecs_task_definition.service["openmetadata"].runtime_platform[0].cpu_architecture == "ARM64"
      && aws_ecs_task_definition.service["openmetadata"].task_role_arn == var.control_plane_task_role_arn
      && aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].task_role_arn == var.openmetadata_task_role_arn
    )
    error_message = "Both tasks run on the ARM64 host in host network mode. The bootstrap has its own task role; the server and OpenSearch hold no AWS permission."
  }

  assert {
    condition = alltrue([
      for container in concat(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions), jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)) :
      can(regex("^111111111111\\.dkr\\.ecr\\.us-west-2\\.amazonaws\\.com/example_project/(openmetadata_server|openmetadata_ingestion|openmetadata_search)@sha256:[0-9a-f]{64}$", container.image))
    ])
    error_message = "Every image runs by digest from the project registry."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].image == "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_search@${var.image_digests["openmetadata_search"]}"
      && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].image == "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_server@${var.image_digests["openmetadata_server"]}"
      && jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].image == "111111111111.dkr.ecr.us-west-2.amazonaws.com/example_project/openmetadata_ingestion@${var.image_digests["openmetadata_ingestion"]}"
    )
    error_message = "OpenSearch, the server and the bootstrap use their own repositories and digests."
  }

  assert {
    condition     = output.host_ports_reachable_from_jobs == { polaris = 8181, redis = 6379, openmetadata = 8585 }
    error_message = "The API opens one host port, 8585, to the job tasks, like Polaris on 8181."
  }

  assert {
    condition     = output.service_names["openmetadata"] == "example_project_openmetadata_dev"
    error_message = "The service name follows the project naming."
  }
}

run "health_checks_are_exec_form_and_bounded" {
  command = plan

  assert {
    condition = alltrue([
      for index in [0] : (
        jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].healthCheck.command[0] == "CMD"
        && length([for argument in jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].healthCheck.command : argument if startswith(argument, "http://127.0.0.1:")]) == 1
        && contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].healthCheck.command, "--max-time")
      )
    ])
    error_message = "The OpenSearch health check runs curl in CMD form with the whole URL as one argument and a bounded curl timeout."
  }

  # The 2.0.7 server image is Alpine with bash and a JRE and no curl (docker/docker-compose-quickstart/Dockerfile at tag 2.0.7-release); its upstream compose file
  # checks the admin port with BusyBox wget.
  assert {
    condition     = jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].healthCheck.command == ["CMD", "wget", "-q", "--spider", "-T", "8", "http://127.0.0.1:8586/healthcheck"]
    error_message = "The server health check runs the image's BusyBox wget in CMD form against the admin port with a bounded timeout, because the image has no curl."
  }

  assert {
    condition     = contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].healthCheck.command, "http://127.0.0.1:9200/_cluster/health?wait_for_status=yellow&timeout=5s")
    error_message = "The OpenSearch URL, with its unquoted-in-shell ampersand, is a single argument."
  }
}

# Entry points of the 2.0.7 images (read from the linux/arm64 image configuration on Nov 7 2026): the server image has ENTRYPOINT ["/bin/bash"], CMD
# ["/openmetadata-start.sh"] and WORKDIR /opt/openmetadata, so its start script sits at the file system root; the upstream compose file runs the migration as
# bash with ./bootstrap/openmetadata-ops.sh migrate. OpenSearch 3.3.2 has ENTRYPOINT ["./opensearch-docker-entrypoint.sh"] and CMD ["opensearch"].
run "entry_points_match_the_upstream_images" {
  command = plan

  assert {
    condition     = jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].entryPoint == ["/bin/bash", "/openmetadata-start.sh"]
    error_message = "The server runs the image's own start script at /openmetadata-start.sh through bash, as the image does."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[1].entryPoint == ["/bin/bash", "./bootstrap/openmetadata-ops.sh", "migrate"]
    error_message = "The migration runs bootstrap/openmetadata-ops.sh migrate through bash from the image working directory, as the upstream compose file does."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].entryPoint == ["./opensearch-docker-entrypoint.sh", "opensearch"]
    error_message = "OpenSearch keeps its image entry point and command."
  }
}

run "start_order_and_health" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[1].dependsOn == [{ containerName = "opensearch", condition = "HEALTHY" }]
      && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].dependsOn == [{ containerName = "openmetadata_migrate", condition = "SUCCESS" }]
      && !jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[1].essential
      && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].essential
      && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].essential
    )
    error_message = "The migration waits for a healthy OpenSearch, the server for a finished migration, and the migration alone may exit."
  }

  assert {
    condition = alltrue([
      for index in [0, 2] : (
        jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].healthCheck.retries >= 5
        && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].healthCheck.startPeriod >= 60
        && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[index].restartPolicy.enabled
      )
    ])
    error_message = "OpenSearch and the server have a health check that waits for a slow JVM start, and a restart policy."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].restartPolicy == { enabled = false }
    error_message = "The bootstrap runs once and is never restarted by ECS."
  }
}

run "search_is_loopback_with_a_fixed_heap_on_the_data_volume" {
  command = plan

  assert {
    condition = (
      contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].environment, { name = "network.host", value = "127.0.0.1" })
      && contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].environment, { name = "discovery.type", value = "single-node" })
      && contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].environment, { name = "OPENSEARCH_JAVA_OPTS", value = "-Xms896m -Xmx896m" })
      && lookup(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0], "portMappings", []) == []
    )
    error_message = "OpenSearch is a single node bound to loopback, publishes no port and has the same minimum and maximum heap."
  }

  assert {
    condition = (
      contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].mountPoints, { sourceVolume = "opensearch_data", containerPath = "/usr/share/opensearch/data", readOnly = false })
      && contains([for volume in aws_ecs_task_definition.service["openmetadata"].volume : volume.host_path], "/mnt/example-data/opensearch")
    )
    error_message = "The index lives on the persistent data volume of the host."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].user == "1000:1000" && contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[0].ulimits, { name = "nofile", softLimit = 65536, hardLimit = 65536 })
    error_message = "OpenSearch runs as the image user and has the open-file limit it needs."
  }

  assert {
    condition     = strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "/host/opensearch") && strcontains(jsondecode(aws_ecs_task_definition.one_shot["host_prepare"].container_definitions)[0].command[0], "chown 1000:1000 /host/opensearch")
    error_message = "The host preparation creates the index folder for the OpenSearch user."
  }
}

run "server_uses_the_host_database_and_basic_sign_in" {
  command = plan

  assert {
    condition = alltrue([
      for pair in [
        { name = "DB_HOST", value = "127.0.0.1" },
        { name = "DB_PORT", value = "5432" },
        { name = "DB_USER", value = "openmetadata_user" },
        { name = "OM_DATABASE", value = "openmetadata_db" },
        { name = "SEARCH_TYPE", value = "opensearch" },
        { name = "ELASTICSEARCH_HOST", value = "127.0.0.1" },
        { name = "ELASTICSEARCH_PORT", value = "9200" },
        { name = "AUTHENTICATION_PROVIDER", value = "basic" },
        { name = "AUTHORIZER_PRINCIPAL_DOMAIN", value = "example.org" },
        { name = "PIPELINE_SERVICE_CLIENT_ENABLED", value = "false" },
        { name = "OPENMETADATA_HEAP_OPTS", value = "-Xmx1024m -Xms1024m" },
      ] : contains(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].environment, pair)
    ])
    error_message = "The server uses a separate logical database of the host PostgreSQL, the loopback OpenSearch, built-in basic sign-in and no pipeline client (no profiling, sampling or duplicate data-quality runs from the server)."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].secrets == [{ name = "DB_USER_PASSWORD", valueFrom = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_db_password" }]
      && jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[1].secrets == [{ name = "DB_USER_PASSWORD", valueFrom = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_db_password" }]
    )
    error_message = "The database password reaches the migration and the server only as a Parameter Store secret."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions)[2].portMappings == [{ containerPort = 8585, hostPort = 8585, protocol = "tcp" }, { containerPort = 8586, hostPort = 8586, protocol = "tcp" }]
    )
    error_message = "The server publishes the API port 8585 and the admin port 8586 and nothing else; the security group opens only 8585 to the job tasks."
  }

  assert {
    condition     = !anytrue([for container in jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions) : can(regex("0\\.0\\.0\\.0|\\[::\\]", jsonencode(container)))])
    error_message = "No OpenMetadata container names a wildcard address."
  }
}

run "database_script_creates_the_logical_database_only_with_the_flag" {
  command = plan

  assert {
    condition = (
      contains(split(" ", { for item in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment : item.name => item.value }["PG_ROLES"]), "openmetadata_user:OPENMETADATA_DB_PASSWORD")
      && contains(split(" ", { for item in jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].environment : item.name => item.value }["PG_DATABASES"]), "openmetadata_db:openmetadata_user")
      && contains(jsondecode(aws_ecs_task_definition.service["postgres"].container_definitions)[1].secrets, { name = "OPENMETADATA_DB_PASSWORD", valueFrom = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_db_password" })
    )
    error_message = "With the flag on, the database container creates the role and the logical database from the Parameter Store password, repeatably."
  }
}

# The ingestion image keeps Python, boto3 and the metadata command in a virtual environment under the airflow user's home folder, which is mode 770 owned by
# airflow:root. A user outside group 0 cannot enter it and python resolves to the bare system install with no boto3 (seen live Nov 15 2026; checked in the pinned
# image sha256:cd28c0b1...). Group 0 reads the environment and holds no root power: the capabilities stay dropped.
run "bootstrap_user_is_in_the_image_group_that_reads_its_python_environment" {
  command = plan

  assert {
    condition     = jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].user == "10001:0"
    error_message = "The bootstrap runs as user 10001 in group 0, the group that can read the ingestion image's Python environment (boto3 lives there)."
  }

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].linuxParameters.capabilities.drop == ["ALL"]
      && jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].readonlyRootFilesystem
    )
    error_message = "Group 0 gives no capability: all are dropped and the root filesystem stays read-only."
  }
}

run "bootstrap_reads_one_password_and_names_the_token_parameters" {
  command = plan

  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].secrets == [{ name = "OM_ADMIN_PASSWORD", valueFrom = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_admin_password" }]
      && contains(jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].environment, { name = "OM_BOT_PARAMETERS", value = jsonencode({ ingestion = "/healthcare_hai_prediction/openmetadata_bot_ingestion", lineage = "/healthcare_hai_prediction/openmetadata_bot_lineage" }) })
    )
    error_message = "The bootstrap reads the administrator password as a secret and is told the parameter name of each caller's bot token. It receives no token value."
  }

  assert {
    condition     = [for entry in jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].environment : entry.value if entry.name == "DATA_KEY_ARN"] == [coalesce(var.data_key_arn, "-")]
    error_message = "The bootstrap is told the ARN of the data key, so it writes each bot token with it. A stack without the key gives the placeholder, which the bootstrap refuses."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].entryPoint[0] == "python" && strcontains(jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].entryPoint[1], "openmetadata_persistent_bootstrap.py")
    error_message = "The bootstrap runs the tracked bootstrap script from the mounted checkout."
  }

  assert {
    condition     = jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)[0].mountPoints == [{ sourceVolume = "code_repo", containerPath = "/opt/hai/repo", readOnly = true }]
    error_message = "The bootstrap sees the repository checkout read-only and nothing else of the host."
  }

  assert {
    condition = (
      !anytrue([for name in output.parameter_names_used : strcontains(name, "openmetadata_bot")])
    )
    error_message = "No task definition reads a bot token: the bootstrap only writes them, so the execution role grants none."
  }

  assert {
    condition     = alltrue([for name in ["/healthcare_hai_prediction/openmetadata_admin_password", "/healthcare_hai_prediction/openmetadata_db_password"] : contains(output.parameter_names_used, name)])
    error_message = "The execution role grant covers the administrator and database passwords."
  }
}

run "secrets_reach_no_file_argument_log_or_dump" {
  command = plan

  module {
    source = "./tests/flow"
  }

  variables {
    tasks       = run.start_order_and_health.task_definition_settings
    definitions = run.start_order_and_health.container_definitions
  }

  assert {
    condition     = output.violations == [] && alltrue([for name in ["openmetadata/openmetadata_server", "openmetadata/openmetadata_migrate", "openmetadata_bootstrap/openmetadata_bootstrap"] : contains(output.containers_checked, name)])
    error_message = "A secret reaches a file, an argument, the log or a dump in the new containers: ${jsonencode(output.violations)}"
  }
}

run "memory_fits_r7g_xlarge" {
  command = plan

  assert {
    condition     = output.reserved_memory_mib <= var.host_memory_mib - var.other_services_reserve_mib
    error_message = "The reservations, OpenMetadata included, leave the reserve for the operating system and the later services."
  }

  assert {
    condition = sum(flatten([
      for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : [for container in jsondecode(definition.container_definitions) : container.memory]
    ])) <= var.host_memory_mib - 2048
    error_message = "If every container, the one-shot tasks included, reached its hard limit, the host would still keep 2 GiB for the operating system and the ECS agent."
  }

  assert {
    condition = alltrue(flatten([
      for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : [
        for container in jsondecode(definition.container_definitions) : container.memory >= container.memoryReservation && container.memoryReservation > 0
      ]
    ]))
    error_message = "Every container needs a reservation and a hard limit at least as large."
  }

  assert {
    condition = (
      output.reserved_memory_mib == sum(flatten([for key, definition in aws_ecs_task_definition.service : [for container in jsondecode(definition.container_definitions) : container.memoryReservation]]))
      && output.reserved_memory_mib == 6464
    )
    error_message = "Recorded figure: with OpenMetadata the output reserved_memory_mib, the sum of every service memoryReservation, differs from the total here."
  }

  assert {
    condition = sum(flatten([
      for key, definition in merge(aws_ecs_task_definition.service, aws_ecs_task_definition.one_shot) : [for container in jsondecode(definition.container_definitions) : container.memory]
    ])) == 17664
    error_message = "Recorded figure: with OpenMetadata the hard limits total 17664 MiB of the 30720 MiB allowed on r7g.xlarge."
  }
}

run "measured_services_keep_their_measured_reservations_with_the_flag_on" {
  command = plan

  assert {
    condition = {
      for key, definition in aws_ecs_task_definition.service : key => {
        for container in jsondecode(definition.container_definitions) : container.name => [container.memory, container.memoryReservation]
        if contains(["postgres", "redis", "polaris", "airflow_apiserver", "airflow_scheduler", "airflow_dag_processor", "airflow_triggerer"], container.name)
      }
      if contains(["postgres", "redis", "polaris", "airflow_apiserver", "airflow_dag_processor", "airflow_scheduler", "airflow_triggerer"], key)
      } == {
      airflow_apiserver     = { airflow_apiserver = [1536, 256] }
      airflow_dag_processor = { airflow_dag_processor = [1280, 320] }
      airflow_scheduler     = { airflow_scheduler = [1536, 960] }
      airflow_triggerer     = { airflow_triggerer = [768, 320] }
      polaris               = { polaris = [2048, 512] }
      postgres              = { postgres = [2048, 192] }
      redis                 = { redis = [2304, 320] }
    }
    error_message = "With the flag on the seven measured services keep their reservations of the 80% rule and their deployed limits."
  }
}

run "heaps_stay_inside_their_limits" {
  command = plan

  assert {
    condition = (
      var.openmetadata_memory_mib.search.heap_mib * 2 <= var.openmetadata_memory_mib.search.limit
      && var.openmetadata_memory_mib.server.heap_mib * 100 <= var.openmetadata_memory_mib.server.limit * 60
    )
    error_message = "The OpenSearch heap is at most half its container limit, the server heap at most 60 percent of its limit."
  }
}

run "search_heap_over_half_the_limit_is_refused" {
  command = plan

  variables {
    openmetadata_memory_mib = {
      server    = { limit = 1792, reservation = 1280, heap_mib = 1024 }
      search    = { limit = 1792, reservation = 1280, heap_mib = 1024 }
      migrate   = { limit = 768, reservation = 256 }
      bootstrap = { limit = 512, reservation = 256 }
    }
  }

  expect_failures = [var.openmetadata_memory_mib]
}

run "reservation_above_limit_is_refused" {
  command = plan

  variables {
    openmetadata_memory_mib = {
      server    = { limit = 1792, reservation = 2048, heap_mib = 1024 }
      search    = { limit = 1792, reservation = 1280, heap_mib = 896 }
      migrate   = { limit = 768, reservation = 256 }
      bootstrap = { limit = 512, reservation = 256 }
    }
  }

  expect_failures = [var.openmetadata_memory_mib]
}

run "limits_that_exceed_the_host_are_refused" {
  command = plan

  variables {
    host_memory_mib        = 16384
    host_usable_memory_mib = 16384 # at most the smaller host; the 32768 MiB default is the r7g.xlarge size
    openmetadata_memory_mib = {
      server    = { limit = 4096, reservation = 1280, heap_mib = 2048 }
      search    = { limit = 4096, reservation = 1280, heap_mib = 2048 }
      migrate   = { limit = 768, reservation = 256 }
      bootstrap = { limit = 512, reservation = 256 }
    }
  }

  expect_failures = [aws_ecs_task_definition.service]
}

run "r7g_xlarge_has_room_for_the_larger_limits" {
  command = plan

  variables {
    host_memory_mib = 32768
    openmetadata_memory_mib = {
      server    = { limit = 4096, reservation = 2048, heap_mib = 2048 }
      search    = { limit = 4096, reservation = 2048, heap_mib = 2048 }
      migrate   = { limit = 768, reservation = 256 }
      bootstrap = { limit = 512, reservation = 256 }
    }
  }

  assert {
    condition     = output.reserved_memory_mib <= 32768 - var.other_services_reserve_mib
    error_message = "The resized host accepts the larger limits."
  }
}

run "missing_role_image_or_digest_is_refused" {
  command = plan

  variables {
    openmetadata_task_role_arn = null
  }

  expect_failures = [var.openmetadata_task_role_arn]
}

run "shared_bootstrap_role_is_refused" {
  command = plan

  variables {
    openmetadata_task_role_arn = "arn:aws:iam::111111111111:role/example-control"
  }

  expect_failures = [var.openmetadata_task_role_arn]
}

run "missing_openmetadata_digest_is_refused" {
  command = plan

  variables {
    image_digests = {
      postgres      = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      redis         = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      polaris       = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
      polaris_admin = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
      airflow       = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
    }
  }

  expect_failures = [var.image_digests]
}

run "bot_token_name_with_a_dash_is_refused" {
  command = plan

  variables {
    openmetadata_bot_token_names = {
      lineage   = "/healthcare_hai_prediction/openmetadata-bot-lineage"
      ingestion = "/healthcare_hai_prediction/openmetadata_bot_ingestion"
    }
  }

  expect_failures = [var.openmetadata_bot_token_names]
}

run "two_callers_sharing_one_token_parameter_are_refused" {
  command = plan

  variables {
    openmetadata_bot_token_names = {
      lineage   = "/healthcare_hai_prediction/openmetadata_bot_lineage"
      ingestion = "/healthcare_hai_prediction/openmetadata_bot_lineage"
    }
  }

  expect_failures = [var.openmetadata_bot_token_names]
}

run "token_parameter_equal_to_the_admin_password_is_refused" {
  command = plan

  variables {
    openmetadata_bot_token_names = {
      lineage   = "/healthcare_hai_prediction/openmetadata_admin_password"
      ingestion = "/healthcare_hai_prediction/openmetadata_bot_ingestion"
    }
  }

  expect_failures = [var.openmetadata_bot_token_names]
}

run "every_resource_carries_the_project_tag" {
  command = plan

  assert {
    condition = (
      aws_ecs_service.catalog["openmetadata"].tags["Project"] == "example_project"
      && aws_ecs_task_definition.service["openmetadata"].tags["Project"] == "example_project"
      && aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].tags["Project"] == "example_project"
      && aws_ecs_service.catalog["openmetadata"].propagate_tags == "TASK_DEFINITION"
    )
    error_message = "The new service and task definitions carry the Project tag and propagate it to their tasks."
  }

  assert {
    condition     = output.one_shot_run_task["openmetadata_bootstrap"].tags == { Project = "example_project" } && output.one_shot_run_task["openmetadata_bootstrap"].propagate_tags == "TASK_DEFINITION"
    error_message = "The manual run-task arguments of the bootstrap carry the Project tag."
  }
}

run "logs_go_to_a_foundation_group" {
  command = plan

  assert {
    condition = alltrue([
      for container in concat(jsondecode(aws_ecs_task_definition.service["openmetadata"].container_definitions), jsondecode(aws_ecs_task_definition.one_shot["openmetadata_bootstrap"].container_definitions)) :
      container.logConfiguration.options["awslogs-group"] == "/example/openmetadata" && container.logConfiguration.options["awslogs-stream-prefix"] == container.name
    ])
    error_message = "The new containers log to the existing lineage group under their own stream prefix."
  }
}

# HTTP lineage to OpenMetadata (airflow_lineage_http_enabled). Off, the scheduler keeps exactly the shared Airflow environment and secrets, so the task
# definitions do not change. On, only the scheduler, which runs every task, gets the HTTP transport, the 5 second limit and the lineage bot credential as an
# ECS secret; no environment value names the credential.
run "lineage_http_off_leaves_the_scheduler_as_before" {
  command = plan

  assert {
    condition = alltrue([
      for key in ["airflow_apiserver", "airflow_scheduler", "airflow_dag_processor", "airflow_triggerer"] : alltrue([
        for container in jsondecode(aws_ecs_task_definition.service[key].container_definitions) : (
          container.environment == local.airflow_environment && !strcontains(jsonencode(container), "OPENLINEAGE__TRANSPORT")
          && !strcontains(jsonencode(container), "openmetadata_bot_lineage")
        ) if startswith(container.name, "airflow_") && container.name != "airflow_migrate"
      ])
    ])
    error_message = "With airflow_lineage_http_enabled false every Airflow container has the shared environment and no HTTP transport or lineage credential."
  }

  assert {
    condition = alltrue([
      for key in ["airflow_apiserver", "airflow_scheduler", "airflow_dag_processor", "airflow_triggerer"] : alltrue([
        for container in jsondecode(aws_ecs_task_definition.service[key].container_definitions) : (
          contains([for item in container.environment : "${item.name}=${item.value}"], "AIRFLOW__OPENLINEAGE__DISABLED=true")
          && !strcontains(jsonencode(container.environment), "AIRFLOW__OPENLINEAGE__CONFIG_PATH")
        ) if startswith(container.name, "airflow_") && container.name != "airflow_migrate"
      ])
    ])
    error_message = "With airflow_lineage_http_enabled false every Airflow container has the OpenLineage provider disabled and no lineage configuration file, so no event is sent or spooled."
  }

  assert {
    condition     = [for container in jsondecode(aws_ecs_task_definition.service["airflow_scheduler"].container_definitions) : container.secrets if container.name == "airflow_scheduler"][0] == local.airflow_secrets
    error_message = "With airflow_lineage_http_enabled false the scheduler has exactly the shared Airflow secrets."
  }

  assert {
    condition     = !contains(output.parameter_names_used, var.openmetadata_bot_token_names["lineage"])
    error_message = "With airflow_lineage_http_enabled false no task definition reads the lineage bot parameter."
  }
}

run "lineage_http_on_sends_only_to_openmetadata_from_the_scheduler" {
  command = plan

  variables {
    airflow_lineage_http_enabled = true
  }

  assert {
    condition = {
      for item in [for container in jsondecode(aws_ecs_task_definition.service["airflow_scheduler"].container_definitions) : container.environment if container.name == "airflow_scheduler"][0] :
      item.name => item.value if startswith(item.name, "OPENLINEAGE__") || startswith(item.name, "AIRFLOW__OPENLINEAGE__")
      } == {
      AIRFLOW__OPENLINEAGE__CONFIG_CONN_ID         = ""
      AIRFLOW__OPENLINEAGE__DEBUG_MODE             = "false"
      AIRFLOW__OPENLINEAGE__DISABLED               = "false"
      AIRFLOW__OPENLINEAGE__DISABLE_SOURCE_CODE    = "true"
      AIRFLOW__OPENLINEAGE__EXECUTION_TIMEOUT      = "5"
      AIRFLOW__OPENLINEAGE__INCLUDE_FULL_TASK_INFO = "false"
      AIRFLOW__OPENLINEAGE__NAMESPACE              = "hai-prediction-aws"
      AIRFLOW__OPENLINEAGE__TRANSPORT              = ""
      OPENLINEAGE__TRANSPORT__TYPE                 = "hai_lineage.http_transport.UtcHttpTransport"
      OPENLINEAGE__TRANSPORT__URL                  = "http://127.0.0.1:8585"
      OPENLINEAGE__TRANSPORT__ENDPOINT             = "api/v1/openlineage/lineage"
      OPENLINEAGE__TRANSPORT__TIMEOUT              = "5"
      OPENLINEAGE__TRANSPORT__AUTH__TYPE           = "api_key"
    }
    error_message = "The scheduler sends over HTTP only to OpenMetadata's lineage route, with the 5 second limits, no configuration file and the provider enabled."
  }

  assert {
    condition = contains(
      [for container in jsondecode(aws_ecs_task_definition.service["airflow_scheduler"].container_definitions) : container.secrets if container.name == "airflow_scheduler"][0],
      { name = "OPENLINEAGE__TRANSPORT__AUTH__API_KEY", valueFrom = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/openmetadata_bot_lineage" }
    )
    error_message = "The lineage bot credential reaches the scheduler only as an ECS secret from its own parameter."
  }

  assert {
    condition = alltrue([
      for key in ["airflow_apiserver", "airflow_dag_processor", "airflow_triggerer"] :
      !strcontains(aws_ecs_task_definition.service[key].container_definitions, "OPENLINEAGE__TRANSPORT") && !strcontains(aws_ecs_task_definition.service[key].container_definitions, "openmetadata_bot_lineage")
    ])
    error_message = "Only the scheduler holds the HTTP transport and the lineage credential."
  }

  assert {
    condition = alltrue([
      for key in ["airflow_apiserver", "airflow_dag_processor", "airflow_triggerer"] : alltrue([
        for container in jsondecode(aws_ecs_task_definition.service[key].container_definitions) :
        contains([for item in container.environment : "${item.name}=${item.value}"], "AIRFLOW__OPENLINEAGE__DISABLED=true") if startswith(container.name, "airflow_") && container.name != "airflow_migrate"
      ])
    ])
    error_message = "With airflow_lineage_http_enabled true the api-server, the DAG processor and the triggerer keep the OpenLineage provider disabled, so a state change made by hand sends no lineage event."
  }

  assert {
    condition     = contains(output.parameter_names_used, "/healthcare_hai_prediction/openmetadata_bot_lineage")
    error_message = "The parameter_names_used output names the lineage bot parameter, so the execution role grant can be reviewed against it."
  }
}

run "lineage_http_needs_the_persistent_catalog" {
  command = plan

  variables {
    airflow_lineage_http_enabled    = true
    openmetadata_persistent_enabled = false
    openmetadata_task_role_arn      = null
  }

  expect_failures = [var.airflow_lineage_http_enabled]
}

run "lineage_url_is_a_private_address_on_8585" {
  command = plan

  variables {
    airflow_lineage_http_enabled = true
    airflow_lineage_url          = "http://203.0.113.10:8585/api"
  }

  expect_failures = [var.airflow_lineage_url]
}

run "openmetadata_without_its_own_log_group_is_refused" {
  command = plan

  variables {
    log_group_names = {
      postgres = "/example/postgres"
      redis    = "/example/redis"
      polaris  = "/example/polaris"
      airflow  = "/example/airflow"
    }
  }

  expect_failures = [var.log_group_names]
}

run "a_third_caller_is_refused" {
  command = plan

  variables {
    openmetadata_bot_token_names = {
      lineage    = "/healthcare_hai_prediction/openmetadata_bot_lineage"
      ingestion  = "/healthcare_hai_prediction/openmetadata_bot_ingestion"
      comparison = "/healthcare_hai_prediction/openmetadata_bot_comparison"
    }
  }

  expect_failures = [var.openmetadata_bot_token_names]
}
