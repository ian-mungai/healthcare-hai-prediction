# Every project role carries the permissions boundary of its role family. The administrator creates each family boundary at bootstrap from
# infra/iam/boundary/, like the delivery boundaries of github_oidc.tf. A request that a role policy allows and the role's family boundary does not
# allow, for its action, its resource and its conditions, is refused at run time whatever the role policy says. The plan test
# project_role_boundaries decides every role grant and representative requests against the attached boundary from the outputs below. A boundary takes
# each name that an input of the stack can move from that input (project_boundary_names), so a policy name is <project>_<environment>_<family>_boundary
# and a changed input needs the boundaries rendered and applied again. Each family boundary also names the data key (data_key.tf) for its key use through S3;
# before the storage stack has made the key, the stand-in of github_oidc.tf (github_boundary_data_key) has the same length for the size checks.
# infra/iam/scripts/render_policy.py reads project_boundary_names from terraform console.
locals {
  project_boundary_families = {
    role    = { file = "healthcare_hai_prediction_role_boundary_policy.json", name = "role_boundary" }
    host    = { file = "healthcare_hai_prediction_host_boundary_policy.json", name = "host_boundary" }
    launch  = { file = "healthcare_hai_prediction_launch_boundary_policy.json", name = "launch_boundary" }
    catalog = { file = "healthcare_hai_prediction_catalog_boundary_policy.json", name = "catalog_boundary" }
    ingest  = { file = "healthcare_hai_prediction_ingest_boundary_policy.json", name = "ingest_boundary" }
  }
  # Each role takes the role family unless it is listed here. The host family attaches the host's volume and address and snapshots them. The launch family
  # runs and stops job tasks, passes their roles and sets the host launch parameters. The catalog family registers and queries the Glue mirror, writes the dbt
  # files, keeps the catalog bot tokens and publishes the bronze notice. The ingest family downloads source files and reads the publisher's three API keys.
  # The size test keeps each boundary under the managed policy limit.
  project_role_family = {
    ecs_host                = "host"
    snapshots               = "host"
    airflow_launch_task     = "launch"
    host_catalog_setup_task = "launch"
    athena_reader           = "catalog"
    job_write_bronze_task   = "catalog"
    job_write_features_task = "catalog"
    job_write_gold_task     = "catalog"
    job_write_silver_task   = "catalog"
    job_openmetadata_task   = "catalog"
    openmetadata_host_task  = "catalog"
    job_publisher_task      = "ingest"
  }
  project_role_boundary = { for key, family in local.project_role_family : format(local.platform_name, key) => local.project_boundary_arn[family] }
  project_boundary_arn  = { for key, family in local.project_boundary_families : key => "arn:aws:iam::${var.expected_account_id}:policy/${var.project_name}_${var.environment}_${family.name}" }
  # Every input that holds a Parameter Store name (the secrets, then the two plain String parameters), and the inputs that hold a name prefix. A boundary allows each name in a folder (two or more components) as
  # the folder, a name of one component as exactly that parameter and a prefix of one component as the parameters that start with it, and the project's own
  # folder. A prefix keeps its leading slash and names a component (the variable validation refuses an empty prefix and a slash alone), so a prefix never
  # allows every parameter. The plan test decides each grant against these paths, so a parameter input that these two lists miss is a grant outside its boundary.
  project_secret_names = concat([
    var.airflow_admin_secret_name, var.airflow_api_secret_key_name, var.airflow_db_password_name, var.airflow_fernet_key_name, var.airflow_jwt_secret_name,
    var.aws_polaris_bronze_client_id_name, var.aws_polaris_bronze_client_secret_name, var.aws_polaris_e2e_client_id_name, var.aws_polaris_e2e_client_secret_name,
    var.aws_polaris_features_client_id_name, var.aws_polaris_features_client_secret_name, var.aws_polaris_gold_client_id_name, var.aws_polaris_gold_client_secret_name,
    var.aws_polaris_reader_client_id_name, var.aws_polaris_reader_client_secret_name, var.aws_polaris_serving_client_id_name, var.aws_polaris_serving_client_secret_name,
    var.aws_polaris_silver_client_id_name, var.aws_polaris_silver_client_secret_name, var.canary_replay_model_api_key_name, var.drift_mlflow_admin_password_name, var.grafana_admin_password_name,
    var.mlflow_admin_password_name, var.mlflow_db_password_name, var.mlflow_metadata_reader_password_name,
    var.model_api_key_hashes_name, var.model_api_mlflow_credential_name, var.model_api_mlflow_user_name, var.model_api_redis_password_name,
    var.openmetadata_admin_password_name, var.openmetadata_db_password_name, var.polaris_db_password_name, var.polaris_gold_client_id_name, var.polaris_gold_client_secret_name,
    var.polaris_reader_client_id_name, var.polaris_reader_client_secret_name, var.polaris_root_secret_name, var.polaris_silver_client_id_name,
    var.polaris_silver_client_secret_name, var.postgres_exporter_password_name, var.postgres_password_name, var.redis_exporter_password_name,
    var.redis_password_name, var.streamlit_model_api_key_name,
  ], values(var.openmetadata_bot_token_names))
  project_parameter_names    = concat(local.project_secret_names, [var.host_launch_hold_parameter_name, var.services_apply_lock_parameter_name])
  project_parameter_prefixes = [var.pseudonym_key_prefix]
  # The parameter ARN path each name takes after "parameter": /<folder>/* for a name of two or more components, /<name> for one component, /<prefix>* for a prefix of one component.
  project_parameter_paths = sort(distinct(concat(
    ["/${var.project_name}/*"],
    [for name in local.project_parameter_names : length(split("/", trimprefix(name, "/"))) > 1 ? "/${split("/", trimprefix(name, "/"))[0]}/*" : "/${trimprefix(name, "/")}"],
    [for prefix in local.project_parameter_prefixes : length(split("/", trimprefix(prefix, "/"))) > 1 ? "/${split("/", trimprefix(prefix, "/"))[0]}/*" : "/${trimprefix(prefix, "/")}*"],
  )))
  # The names a boundary takes from the inputs the grants take them from. In a boundary file, a list element that holds one of these placeholders is
  # repeated once per name, and an Allow statement left without a resource is dropped. infra/iam/scripts/render_policy.py takes the same lists from terraform console.
  project_boundary_names = {
    BOUNDARY_ALERTS_TOPIC          = var.alerts_topic_arn == null ? [] : [var.alerts_topic_arn]
    BOUNDARY_ATHENA_RESULTS_PREFIX = [local.athena_mirror_config.workgroup.results_prefix]
    BOUNDARY_ATHENA_WORKGROUP      = [local.athena_workgroup_name]
    BOUNDARY_BOT_TOKEN_NAME        = values(var.openmetadata_bot_token_names)
    BOUNDARY_DEPLOYMENT_PREFIX     = compact([var.model_api_manifest_prefix])
    BOUNDARY_GLUE_DATABASE         = var.glue_name_format == "%s" ? [for layer, spec in local.athena_layers : spec.database] : [format(var.glue_name_format, "*")]
    BOUNDARY_LAUNCH_RECORD_PREFIX  = [var.airflow_launch_record_prefix]
    BOUNDARY_PARAMETER_PATH        = local.project_parameter_paths
    BOUNDARY_PSEUDONYM_KEY_NAME    = [local.bronze_pseudonym_key_name]
    BOUNDARY_PUBLISHER_SECRET_ARN  = local.publisher_keys_active ? values(var.publisher_secret_arns) : []
    BOUNDARY_REGISTRY_KEY          = compact([var.model_api_registry_key])
  }
  # The characters of each family boundary that IAM counts against one managed policy (the document without white space), and the limit. The documents keep
  # the shape the administrator renders, so this is the count of the policy the administrator applies (render_policy.non_whitespace_length). jsonencode
  # writes &, < and > as \u0026, \u003c and \u003e; the administrator's JSON keeps each as one character, so they are counted as one.
  project_boundary_size = { for key, document in local.project_boundary_documents : key => length(replace(replace(replace(replace(
    jsonencode(document), "/\\s/", ""), "\\u0026", "&"), "\\u003c", "<"), "\\u003e", ">"))
  }
  managed_policy_characters = 6144
  # Each boundary as the administrator renders it (infra/iam/scripts/render_policy.py --boundary): a Resource that is one string stays one string, a list
  # element that holds a placeholder is repeated once per name, every other element stays, and an Allow statement whose list is left empty is dropped.
  project_boundary_rendered = {
    for key, family in local.project_boundary_families : key => jsondecode(templatefile("${path.module}/boundary/${family.file}", merge(
      local.owner_policy_values,
      { DATA_BUCKET_NAME = var.data_bucket_name, DATA_KEY_ARN = local.github_boundary_data_key },
      { for placeholder in keys(local.project_boundary_names) : placeholder => "%${placeholder}%" },
    )))
  }
  project_boundary_documents = {
    for key, document in local.project_boundary_rendered : key => {
      Version = document.Version
      Statement = concat(
        [
          for expanded in [
            for statement in document.Statement : can(tostring(statement.Resource)) ? statement : merge(statement, {
              Resource = flatten([
                for resource in statement.Resource : concat(
                  [for literal in [resource] : literal if length(regexall("%BOUNDARY_[A-Z0-9_]+%", literal)) == 0],
                  flatten([
                    for placeholder, names in local.project_boundary_names : [for name in names : replace(resource, "%${placeholder}%", name)]
                    if strcontains(resource, "%${placeholder}%")
                  ]),
                )
              ])
            }) if can(statement.Resource)
          ] : expanded if can(tostring(expanded.Resource)) || length(expanded.Resource) > 0
        ],
        [for statement in document.Statement : statement if !can(statement.Resource)]
      )
    }
  }
  # Every inline policy of a project role, as role name and policy JSON, and the managed policies attached to the bronze role and to the Airflow launch role. The access policies of the delivery
  # roles (github_oidc.tf) are not here: they have their own test. Their key grants are listed (project_role_key_grants).
  project_role_policies = [for policy in concat(
    aws_iam_role_policy.airflow_launch_jobs,
    aws_iam_role_policy.airflow_launch_records,
    aws_iam_role_policy.airflow_launch_requests,
    aws_iam_role_policy.airflow_launch_bronze_record,
    aws_iam_role_policy.airflow_launch_code_runs,
    aws_iam_role_policy.airflow_launch_research_records,
    aws_iam_role_policy.airflow_launch_drift_records,
    values(aws_iam_role_policy.athena_mirror_writer),
    aws_iam_role_policy.athena_reader,
    aws_iam_role_policy.openmetadata_glue_read,
    aws_iam_role_policy.bronze_writer,
    values(aws_iam_role_policy.drift_task),
    aws_iam_role_policy.drift_image_pull,
    aws_iam_role_policy.drift_parameter,
    aws_iam_role_policy.drift_records_read,
    aws_iam_role_policy.evidently_ui_restore_read,
    aws_iam_role_policy.grafana_alerts,
    aws_iam_role_policy.host_catalog_setup_task,
    aws_iam_role_policy.host_code_fetch_task,
    aws_iam_role_policy.host_state_read,
    [aws_iam_role_policy.job_execution],
    [aws_iam_role_policy.job_try_writer],
    aws_iam_role_policy.job_publisher,
    aws_iam_role_policy.job_publisher_keys,
    aws_iam_role_policy.job_writer_e2e_storage,
    aws_iam_role_policy.job_writer_e2e_stage,
    aws_iam_role_policy.job_writer_e2e_execution,
    values(aws_iam_role_policy.job_writer_layer_storage),
    values(aws_iam_role_policy.job_writer_stage),
    aws_iam_role_policy.job_writer_execution,
    values(aws_iam_role_policy.job_writer_layer_input),
    values(aws_iam_role_policy.job_writer_layer_upload),
    values(aws_iam_role_policy.job_writer_layer_dbt),
    values(aws_iam_role_policy.job_writer_layer_lease),
    values(aws_iam_role_policy.job_writer_layer_state),
    values(aws_iam_role_policy.job_writer_features_feast),
    aws_iam_role_policy.job_writer_features_activation,
    aws_iam_role_policy.job_features_image_pull,
    aws_iam_role_policy.model_api_read,
    aws_iam_role_policy.model_api_prediction_writes,
    values(aws_iam_role_policy.openmetadata_task),
    aws_iam_role_policy.openmetadata_images,
    aws_iam_role_policy.openmetadata_parameter,
    aws_iam_role_policy.openmetadata_host_task,
    aws_iam_role_policy.task_execution_openmetadata,
    aws_iam_role_policy.task_execution_airflow_lineage,
    aws_iam_role_policy.job_execution_openmetadata_ingestion_token,
    aws_iam_role_policy.job_execution_mlflow_metadata_reader,
    aws_iam_role_policy.job_execution_lineage_token,
    [aws_iam_role_policy.lakehouse_reader],
    [aws_iam_role_policy.lakehouse_writer],
    [aws_iam_role_policy.ecs_host],
    [aws_iam_role_policy.task_execution],
    aws_iam_role_policy.task_execution_monitoring,
    aws_iam_role_policy.task_execution_model_api,
    aws_iam_role_policy.task_execution_redis_acl,
    [aws_iam_role_policy.polaris_task],
    [aws_iam_role_policy.snapshots],
    aws_iam_role_policy.prometheus_history_task,
    aws_iam_role_policy.prometheus_restore_task,
    values(aws_iam_role_policy.restore_after_teardown),
    values(aws_iam_role_policy.serve_task),
    aws_iam_role_policy.serving_execution,
    values(aws_iam_role_policy.train_policy),
    aws_iam_role_policy.mlflow_artifacts,
    aws_iam_role_policy.train_image_pull,
    aws_iam_role_policy.train_parameter,
    aws_iam_role_policy.mlflow_parameter,
    ) : { role = policy.role, policy = policy.policy }
  ]
  # Each managed policy is decided against the boundary of the role it is attached to, read from the attachment, like an inline one.
  # The key grant of each role (data_key.tf) is decided against the boundary of its role like every other inline policy, the grants of the delivery roles
  # included: the family boundaries and the delivery boundaries each hold the data key statement, and a role whose boundary lacked it would be refused at run time.
  project_role_key_grants = [for policy in values(aws_iam_role_policy.data_key) : { role = policy.role, policy = policy.policy }]
  # The delivery roles that hold a key grant, with the boundary each one carries, read from the role itself, and that boundary as the evaluator of the plan tests
  # decides the grant: the data key statement of the boundary and every Deny of it, without its condition. A Deny without its condition refuses at least what the
  # boundary refuses, so a grant inside this document is inside the boundary.
  project_delivery_key_roles = { for key, role in aws_iam_role.github : role.name => role.permissions_boundary if contains(keys(aws_iam_role_policy.data_key), "gh_${key}") }
  project_delivery_key_boundaries = {
    for key, arn in local.github_boundary_arn : arn => jsonencode({
      Version = local.github_boundary_expanded.actual[key].Version
      Statement = concat(
        [for statement in local.github_boundary_expanded.actual[key].Statement : statement if statement.Effect == "Allow" && try(statement.Sid, "") == "UseTheDataKeyThroughS3"],
        [for statement in local.github_boundary_expanded.actual[key].Statement : { for field, value in statement : field => value if field != "Condition" } if statement.Effect == "Deny"],
      )
    }) if contains(values(local.project_delivery_key_roles), arn)
  }
  project_role_managed_policies = concat(
    [for key, attachment in aws_iam_role_policy_attachment.bronze_writer : { role = attachment.role, policy = aws_iam_policy.bronze_writer[key].policy }],
    [for index, attachment in aws_iam_role_policy_attachment.airflow_launch_lineage_read : { role = attachment.role, policy = aws_iam_policy.airflow_launch_lineage_read[index].policy }],
  )
  # The boundary each project role carries, read from the role itself, keyed by role name, and the boundary of each delivery role that holds a key grant.
  project_role_boundaries = merge(local.project_delivery_key_roles, { for role in concat(
    [aws_iam_role.lakehouse_reader, aws_iam_role.lakehouse_writer, aws_iam_role.ecs_host, aws_iam_role.task_execution, aws_iam_role.polaris_task],
    [aws_iam_role.control_plane_task, aws_iam_role.snapshots],
    values(aws_iam_role.job),
    aws_iam_role.airflow_launch_task,
    aws_iam_role.athena_reader,
    aws_iam_role.bronze_writer,
    aws_iam_role.drift_task,
    aws_iam_role.evidently_ui_task,
    aws_iam_role.host_catalog_setup_task,
    aws_iam_role.host_code_fetch_task,
    aws_iam_role.job_publisher,
    aws_iam_role.job_write_e2e_task,
    values(aws_iam_role.job_write_layer_task),
    aws_iam_role.model_api_task,
    aws_iam_role.streamlit_task,
    aws_iam_role.openmetadata_task,
    aws_iam_role.openmetadata_host_task,
    aws_iam_role.prometheus_history_task,
    aws_iam_role.prometheus_restore_task,
    values(aws_iam_role.restore_after_teardown),
    aws_iam_role.serve_task,
    aws_iam_role.serving_execution,
    aws_iam_role.train_task,
    aws_iam_role.mlflow_task,
  ) : role.name => role.permissions_boundary })
}

output "project_boundary_policies" {
  description = "Each family boundary as rendered JSON, keyed by the policy ARN a role names as its permissions boundary, and the key use of each delivery boundary whose role holds a key grant."
  value       = merge({ for key, document in local.project_boundary_documents : local.project_boundary_arn[key] => jsonencode(document) }, local.project_delivery_key_boundaries)
}

output "project_role_policies" {
  description = "Every inline policy of a project role, as the role name and the policy JSON."
  value       = concat(local.project_role_policies, local.project_role_managed_policies, local.project_role_key_grants)
}

output "project_role_family" {
  description = "The family boundary of each role that has one besides the role family, keyed by the role key of project_role_family."
  value       = local.project_role_family
}

output "project_role_boundaries" {
  description = "The permissions boundary ARN each project role carries, keyed by role name."
  value       = local.project_role_boundaries
}

locals {
  project_boundary_unprintable_keys  = join(", ", sort([for key, names in local.project_boundary_names : key if !alltrue([for name in names : can(regex("^[ -~]*$", name)) && !can(regex("[\\\\\"&<>]", name))])]))
  project_boundary_oversize_families = join(", ", sort([for key, size in local.project_boundary_size : key if size > local.managed_policy_characters]))
}

# No input limit keeps every boundary under the limit (each parameter name may sit in its own folder of up to 512 characters), so the plan refuses an input
# set whose boundary does not fit. The message names the families, never an input value.
output "project_boundary_size" {
  description = "Characters of each family boundary without white space, as the administrator renders it with the real names; IAM allows 6,144."
  value       = local.project_boundary_size

  # Every name the boundaries take from the inputs is printable ASCII without a backslash, quote, & , < or >, whatever feature is off, so no JSON writer escapes
  # it and this count equals the administrator's. The message names the placeholders, never a value.
  precondition {
    condition     = alltrue([for names in values(local.project_boundary_names) : alltrue([for name in names : can(regex("^[ -~]*$", name)) && !can(regex("[\\\\\"&<>]", name))])])
    error_message = "The names for ${local.project_boundary_unprintable_keys} must be printable ASCII without a backslash, quote, ampersand or angle bracket."
  }

  precondition {
    condition     = alltrue([for size in values(local.project_boundary_size) : size <= local.managed_policy_characters])
    error_message = "The ${local.project_boundary_oversize_families} family boundary is over the 6,144 characters IAM allows for one managed policy. Shorten the names that the boundaries take from the inputs, or keep the parameters in fewer folders."
  }
}
