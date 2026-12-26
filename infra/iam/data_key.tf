# Customer managed key of the data bucket (owner decisions, Dec 9 and Dec 15 2026): every writer names one KMS key of the storage stack on each write, while the
# bucket's default encryption stays SSE-S3 (infra/main.tf). A role that reads the bucket therefore needs kms:Decrypt on the key and a role that writes needs
# kms:GenerateDataKey and kms:Decrypt (multipart uploads and reads of its own objects need Decrypt).
# The actions of a grant follow the S3 statements of the role's policies: every IAM policy resource of this stack is listed once in data_key_policies below, a
# statement that allows a read (or a write) of the data bucket makes its role a reader (or a writer), and each such role gets one inline policy, data_key, on the
# key. Which roles get one is the static map data_key_role_candidates: the instances come from the switches that create each role's bucket access, never from
# policy text, so a secret name, the region or another name in a policy cannot make the instance count unknown. The output data_key_gaps fails the plan while the
# map and the policies differ, and a test (tests/test_data_key_terraform.py) fails when a policy resource of this stack is missing from the list, so a new role
# cannot skip the grant.
# Existing object versions stay SSE-S3 and are not copied: only new writes use the key. The key ARN is null until the storage stack has created the key.
variable "data_bucket_kms_key_arn" {
  description = "ARN of the customer managed KMS key that every write to the data bucket names, from the storage stack output data_key_arn. The bucket default stays SSE-S3. Null until the key exists: no role holds a key grant then. Set it before the storage stack denies the writes that do not name the key."
  type        = string
  default     = null

  validation {
    condition     = var.data_bucket_kms_key_arn == null || can(regex("^arn:aws:kms:${var.aws_region}:${var.expected_account_id}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", coalesce(var.data_bucket_kms_key_arn, "-")))
    error_message = "Use the ARN of a key in the project account and region, as arn:aws:kms:REGION:ACCOUNT:key/KEY_ID. An alias ARN does not name a key."
  }
}

locals {
  data_bucket_arn = "arn:aws:s3:::${var.data_bucket_name}"
  # Reads that need kms:Decrypt and writes that need kms:GenerateDataKey. Deletes, aborts, listings and tagging never touch the key. s3:PutObject also authorizes
  # the parts of a multipart upload.
  data_key_read_actions  = ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes"]
  data_key_write_actions = ["s3:PutObject"]
  # The plain String parameters of the project: Parameter Store encrypts none of them, so a role that reaches only these uses no key. A name that a secret also
  # has, or that starts with the pseudonym key prefix, is no String parameter, so the role that reaches it is a gap by name.
  data_key_string_parameters = [
    for name in [var.host_launch_hold_parameter_name, var.services_apply_lock_parameter_name, "/${var.project_name}/current_code_run"] :
    "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${name}"
    if !contains(local.project_secret_names, name) && !startswith(name, var.pseudonym_key_prefix)
  ]

  # Every IAM policy resource of this stack: its role and its policy document, keyed by resource and instance. The Python test lists the resources of the .tf
  # files and fails when one is missing here. A role named by id is listed by name, because the id of a new role is unknown until it exists.
  data_key_policies = merge(
    { for key, policy in aws_iam_role_policy.airflow_launch_jobs : "airflow_launch_jobs/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_records : "airflow_launch_records/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_lineage : "airflow_launch_lineage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_policy.airflow_launch_lineage_read : "managed/airflow_launch_lineage_read/${key}" => { role = aws_iam_role.airflow_launch_task[0].name, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_requests : "airflow_launch_requests/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_bronze_record : "airflow_launch_bronze_record/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_code_runs : "airflow_launch_code_runs/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_research_records : "airflow_launch_research_records/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.airflow_launch_drift_records : "airflow_launch_drift_records/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.athena_mirror_writer : "athena_mirror_writer/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.athena_reader : "athena_reader/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.openmetadata_glue_read : "openmetadata_glue_read/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.bronze_writer : "bronze_writer/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_policy.bronze_writer : "managed/bronze_writer/${key}" => { role = aws_iam_role.bronze_writer[0].name, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.drift_task : "drift_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.drift_image_pull : "drift_image_pull/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.drift_parameter : "drift_parameter/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.drift_records_read : "drift_records_read/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.evidently_ui_restore_read : "evidently_ui_restore_read/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.github : "github/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.host_catalog_setup_task : "host_catalog_setup_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.host_code_fetch_task : "host_code_fetch_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_publisher_keys : "job_publisher_keys/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_publisher : "job_publisher/${key}" => { role = policy.role, policy = policy.policy } },
    { "job_execution" = { role = aws_iam_role.job["execution"].name, policy = aws_iam_role_policy.job_execution.policy } },
    { "job_try_writer" = { role = aws_iam_role.job["try_writer"].name, policy = aws_iam_role_policy.job_try_writer.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_e2e_storage : "job_writer_e2e_storage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_e2e_stage : "job_writer_e2e_stage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_e2e_execution : "job_writer_e2e_execution/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_storage : "job_writer_layer_storage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_stage : "job_writer_stage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_execution : "job_writer_execution/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_input : "job_writer_layer_input/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_upload : "job_writer_layer_upload/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_dbt : "job_writer_layer_dbt/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_lease : "job_writer_layer_lease/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_layer_state : "job_writer_layer_state/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_features_feast : "job_writer_features_feast/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_writer_features_activation : "job_writer_features_activation/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_features_image_pull : "job_features_image_pull/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.model_api_read : "model_api_read/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.model_api_prediction_writes : "model_api_prediction_writes/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.grafana_alerts : "grafana_alerts/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.host_state_read : "host_state_read/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.openmetadata_task : "openmetadata_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.openmetadata_images : "openmetadata_images/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.openmetadata_parameter : "openmetadata_parameter/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.openmetadata_host_task : "openmetadata_host_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.task_execution_openmetadata : "task_execution_openmetadata/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.task_execution_airflow_lineage : "task_execution_airflow_lineage/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_execution_openmetadata_ingestion_token : "job_execution_openmetadata_ingestion_token/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_execution_mlflow_metadata_reader : "job_execution_mlflow_metadata_reader/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.job_execution_lineage_token : "job_execution_lineage_token/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.prometheus_history_task : "prometheus_history_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.prometheus_restore_task : "prometheus_restore_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.restore_after_teardown : "restore_after_teardown/${key}" => { role = policy.role, policy = policy.policy } },
    { "lakehouse_reader" = { role = aws_iam_role.lakehouse_reader.name, policy = aws_iam_role_policy.lakehouse_reader.policy } },
    { "lakehouse_writer" = { role = aws_iam_role.lakehouse_writer.name, policy = aws_iam_role_policy.lakehouse_writer.policy } },
    { "ecs_host" = { role = aws_iam_role.ecs_host.name, policy = aws_iam_role_policy.ecs_host.policy } },
    { "task_execution" = { role = aws_iam_role.task_execution.name, policy = aws_iam_role_policy.task_execution.policy } },
    { for key, policy in aws_iam_role_policy.task_execution_monitoring : "task_execution_monitoring/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.task_execution_model_api : "task_execution_model_api/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.task_execution_redis_acl : "task_execution_redis_acl/${key}" => { role = policy.role, policy = policy.policy } },
    { "polaris_task" = { role = aws_iam_role.polaris_task.name, policy = aws_iam_role_policy.polaris_task.policy } },
    { "snapshots" = { role = aws_iam_role.snapshots.name, policy = aws_iam_role_policy.snapshots.policy } },
    { for key, policy in aws_iam_role_policy.serve_task : "serve_task/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.serving_execution : "serving_execution/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.train_policy : "train_policy/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.mlflow_artifacts : "mlflow_artifacts/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.train_image_pull : "train_image_pull/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.train_parameter : "train_parameter/${key}" => { role = policy.role, policy = policy.policy } },
    { for key, policy in aws_iam_role_policy.mlflow_parameter : "mlflow_parameter/${key}" => { role = policy.role, policy = policy.policy } },
  )

  data_key_documents = {
    for id, item in local.data_key_policies : id => {
      role       = item.role
      statements = flatten([jsondecode(item.policy).Statement])
    }
  }

  data_key_statement_reaches = {
    for id, document in local.data_key_documents : id => [
      for statement in document.statements : {
        volume_role = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || startswith(resource, "arn:aws:ec2:${var.aws_region}:${var.expected_account_id}:volume/")]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for target in ["ec2:AttachVolume", "ec2:CreateSnapshot", "ec2:CreateSnapshots"] : can(regex("(?i)^${replace(action, "*", ".*")}$", target))])])
        )
        log_role = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || startswith(resource, "arn:aws:logs:${var.aws_region}:${var.expected_account_id}:log-group:${var.project_name}_")]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for target in ["logs:GetLogEvents", "logs:FilterLogEvents", "logs:PutLogEvents"] : can(regex("(?i)^${replace(action, "*", ".*")}$", target))])])
        )
        alert_publisher_role = (
          try(statement.Effect, "") == "Allow" && var.alerts_topic_arn != null &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || resource == var.alerts_topic_arn]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : can(regex("(?i)^${replace(action, "*", ".*")}$", "sns:Publish"))])
        )
        parameter_reader_role = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || (startswith(resource, "arn:aws:ssm:") && !contains(local.data_key_string_parameters, resource))]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for target in ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath", "ssm:GetParameterHistory"] : can(regex("(?i)^${replace(action, "*", ".*")}$", target))])])
        )
        parameter_writer_role = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || (startswith(resource, "arn:aws:ssm:") && !contains(local.data_key_string_parameters, resource))]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for target in ["ssm:PutParameter"] : can(regex("(?i)^${replace(action, "*", ".*")}$", target))])])
        )
        read = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || startswith(resource, local.data_bucket_arn)]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for read in local.data_key_read_actions : can(regex("^${replace(action, "*", ".*")}$", read))])])
        )
        write = (
          try(statement.Effect, "") == "Allow" &&
          anytrue([for resource in flatten([try(statement.Resource, [])]) : resource == "*" || startswith(resource, local.data_bucket_arn)]) &&
          anytrue([for action in flatten([try(statement.Action, [])]) : anytrue([for write in local.data_key_write_actions : can(regex("^${replace(action, "*", ".*")}$", write))])])
        )
      }
    ]
  }

  data_key_role_table = jsondecode(file("${path.module}/../kms_key_roles.json"))
  data_key_service_reaches = {
    for kind in ["volume_role", "log_role", "alert_publisher_role", "parameter_reader_role", "parameter_writer_role"] : kind => sort(distinct([
      for id, reaches in local.data_key_statement_reaches : local.data_key_documents[id].role if anytrue([for reach in reaches : reach[kind]])
    ]))
  }
  # A parameter writer has the reader's use too, so it is no parameter reader.
  data_key_service_roles = merge(local.data_key_service_reaches, {
    parameter_reader_role = [for name in local.data_key_service_reaches.parameter_reader_role : name if !contains(local.data_key_service_reaches.parameter_writer_role, name)]
  })
  data_key_service_gaps = flatten([
    for kind, names in local.data_key_service_roles : [
      for name in names : "${name}: missing from ${kind}" if !contains([for suffix in local.data_key_role_table[kind] : format(local.platform_name, suffix)], name)
    ]
  ])

  data_key_roles = distinct([for id, document in local.data_key_documents : document.role])

  # What each role does with the data bucket, from every policy it holds.
  data_key_needs = {
    for role in local.data_key_roles : role => {
      read  = anytrue([for id, document in local.data_key_documents : anytrue([for reach in local.data_key_statement_reaches[id] : reach.read]) if document.role == role])
      write = anytrue([for id, document in local.data_key_documents : anytrue([for reach in local.data_key_statement_reaches[id] : reach.write]) if document.role == role])
    }
  }

  # Every role that reads or writes the data bucket, under a fixed key, present exactly while the role holds that access. A role that always has the access is
  # written out, and every other role comes from its own resource instances, so the keys follow that resource's count or for_each. The control plane role
  # exists always and reads the bucket only through drift_records_read, so it follows that policy's instance.
  data_key_role_candidates = merge(
    {
      job_try_writer   = aws_iam_role.job["try_writer"].name
      lakehouse_reader = aws_iam_role.lakehouse_reader.name
      lakehouse_writer = aws_iam_role.lakehouse_writer.name
      polaris_task     = aws_iam_role.polaris_task.name
    },
    { for policy in aws_iam_role_policy.drift_records_read : "control_plane_task" => aws_iam_role.control_plane_task.name },
    { for role in aws_iam_role.airflow_launch_task : "airflow_launch_task" => role.name },
    { for role in aws_iam_role.athena_reader : "athena_reader" => role.name },
    { for role in aws_iam_role.bronze_writer : "job_write_bronze_task" => role.name },
    { for role in aws_iam_role.drift_task : "job_drift_task" => role.name },
    { for role in aws_iam_role.evidently_ui_task : "evidently_ui_task" => role.name },
    { for key, role in aws_iam_role.github : "gh_${key}" => role.name if contains(["code_staging", "terraform_plan"], key) },
    { for role in aws_iam_role.host_catalog_setup_task : "host_catalog_setup_task" => role.name },
    { for role in aws_iam_role.host_code_fetch_task : "host_code_fetch_task" => role.name },
    { for role in aws_iam_role.job_publisher : "job_publisher_task" => role.name },
    { for role in aws_iam_role.job_write_e2e_task : "job_write_e2e_task" => role.name },
    { for layer, role in aws_iam_role.job_write_layer_task : "job_write_${layer}_task" => role.name },
    { for role in aws_iam_role.mlflow_task : "mlflow_task" => role.name },
    { for role in aws_iam_role.model_api_task : "model_api_task" => role.name },
    { for role in aws_iam_role.openmetadata_task : "job_openmetadata_task" => role.name },
    { for role in aws_iam_role.prometheus_history_task : "prometheus_history_task" => role.name },
    { for role in aws_iam_role.prometheus_restore_task : "prometheus_restore_task" => role.name },
    { for key, role in aws_iam_role.restore_after_teardown : "${key}_task" => role.name if contains(["postgres_backup", "postgres_restore"], key) },
    { for role in aws_iam_role.serve_task : "job_serve_task" => role.name },
    { for role in aws_iam_role.train_task : "job_train_task" => role.name },
  )
  data_key_grants = var.data_bucket_kms_key_arn == null ? {} : local.data_key_role_candidates

  # The inline policies of one role count together against a 10240 character quota. This is the size of every inline policy of the role, the key grant included.
  # An attached managed policy (the ids that start with "managed/") has its own limit and does not count here.
  data_key_policy_chars = {
    for role in local.data_key_roles : role => sum(concat([0], [
      for id, document in local.data_key_documents : length(jsonencode(jsondecode(local.data_key_policies[id].policy))) if document.role == role && !startswith(id, "managed/")
    ]))
  }
}

resource "aws_iam_role_policy" "data_key" {
  for_each = local.data_key_grants

  name = "data_key"
  role = each.value
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "UseTheDataBucketKeyThroughS3"
      Effect = "Allow"
      # A role in the map that no policy gives bucket access gets the read action here and is a fault of data_key_gaps.
      Action    = try(local.data_key_needs[each.value].write, false) ? ["kms:Decrypt", "kms:GenerateDataKey"] : ["kms:Decrypt"]
      Resource  = var.data_bucket_kms_key_arn
      Condition = { StringEquals = { "kms:ViaService" = "s3.${var.aws_region}.amazonaws.com" } }
    }]
  })
}

locals {
  # The planned grant of each role that has one, by role name.
  data_key_grant_of = { for policy in aws_iam_role_policy.data_key : policy.role => jsondecode(policy.policy).Statement[0] }

  # One entry per fault. A service is selected while the stack holds no data key, a role with data bucket access has no key grant, a role with a key grant has no
  # data bucket access, a reader or writer's grant lacks an action it needs, a grant holds an action the role does not need, a grant names another resource, or
  # the policies of a role with the grant are over the 10240 character quota.
  data_key_gaps = var.data_bucket_kms_key_arn == null ? [for service in var.data_key_services : "${service}: selected in data_key_services without data_bucket_kms_key_arn"] : concat(
    local.data_key_service_gaps,
    [
      for role in keys(local.data_key_grant_of) : "${role}: has a key grant and no data bucket access"
      if !try(local.data_key_needs[role].read || local.data_key_needs[role].write, false)
    ],
    flatten([
      for role, need in local.data_key_needs : concat(
        (need.read || need.write) && !contains(keys(local.data_key_grant_of), role) ? ["${role}: reads or writes the data bucket and has no key grant"] : [],
        (need.read || need.write) && contains(keys(local.data_key_grant_of), role) ? concat(
          !contains(flatten([local.data_key_grant_of[role].Action]), "kms:Decrypt") ? ["${role}: the key grant lacks kms:Decrypt"] : [],
          need.write && !contains(flatten([local.data_key_grant_of[role].Action]), "kms:GenerateDataKey") ? ["${role}: writes the data bucket and the key grant lacks kms:GenerateDataKey"] : [],
          !need.write && contains(flatten([local.data_key_grant_of[role].Action]), "kms:GenerateDataKey") ? ["${role}: only reads the data bucket and the key grant holds kms:GenerateDataKey"] : [],
          local.data_key_grant_of[role].Resource != var.data_bucket_kms_key_arn ? ["${role}: the key grant names a resource other than the data key"] : [],
          local.data_key_policy_chars[role] + length(jsonencode({ Version = "2012-10-17", Statement = [local.data_key_grant_of[role]] })) > 10240 ? ["${role}: its inline policies with the key grant are over the 10240 character quota"] : [],
        ) : [],
      )
    ]),
  )
}

output "data_key_gaps" {
  description = "Faults of the data key grants and of the selected services, one line each. Must be empty: the output fails the plan while it is not."
  value       = local.data_key_gaps

  precondition {
    condition     = length(local.data_key_gaps) == 0
    error_message = "A role's key grant does not match its use of the data bucket or a selected service has no data key. The data_key_gaps output names each fault."
  }
}

output "data_key_roles" {
  description = "Every role with data bucket access and its use of the key, for the storage stack's key policy. Empty until data_bucket_kms_key_arn is set."
  value       = { for role, grant in local.data_key_grant_of : role => contains(flatten([grant.Action]), "kms:GenerateDataKey") ? "write" : "read" }
}


output "data_key_service_roles" {
  description = "Roles with volume, log, alert or secret parameter access, derived from their IAM statements."
  value       = local.data_key_service_roles
}
