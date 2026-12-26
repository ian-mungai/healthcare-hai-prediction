variable "airflow_launch_prepared" {
  description = "Prepare the role of the Airflow scheduler that launches the batch jobs on the host. It may run, stop and describe the host definitions of the named job families only, pass their roles, check the cluster's container instances, read the code digest and the job logs, read the staged code archive of a run, read the layer run records below lakehouse/layer_runs/ and list the object versions below lakehouse/ and describe the host auto scaling group (the automatic layer acceptance report), read and create once the code run binding of a run, read the run record of each bronze run when bronze is named and the drift records when drift is named, and write each launch record once under its own prefix."
  type        = bool
  default     = false
  nullable    = false
}

variable "airflow_launch_families" {
  description = "The job families the launch role may start. Each family is one host task definition <project>_job_<family>_host_<environment> and one task role. The Airflow DAG launches need train, promote, serve and drift."
  type        = list(string)
  default     = ["train"]
  nullable    = false

  validation {
    condition     = alltrue([for family in var.airflow_launch_families : contains(["train", "bronze", "bronze_stage", "source_objects", "silver", "gold", "features", "drift", "promote", "serve", "metadata", "publisher"], family)]) && length(var.airflow_launch_families) == length(distinct(var.airflow_launch_families))
    error_message = "Name distinct job families from train, bronze, bronze_stage, source_objects, silver, gold, features, drift, promote, serve, metadata and publisher."
  }

  validation {
    condition     = !var.airflow_launch_prepared || length(var.airflow_launch_families) > 0
    error_message = "Name at least one job family, or set airflow_launch_prepared to false."
  }
}

variable "airflow_launch_record_prefix" {
  description = "Key prefix in the data bucket under which the launch role creates, lists and reads its launch records. A record is created once, by a conditional write that fails when the object exists, and is never deleted. Only the decision.json of a run and job may be replaced, and only by a write that carries a version check (If-Match). The list grant lets a missing record read as absent instead of as a refusal."
  type        = string
  default     = "lakehouse/launch_records/"
  nullable    = false

  validation {
    condition     = length(var.airflow_launch_record_prefix) <= 256 && can(regex("^[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*/$", var.airflow_launch_record_prefix)) && !strcontains(var.airflow_launch_record_prefix, "..")
    error_message = "Use a key prefix of at most 256 characters that does not start with a slash, ends with a slash and has parts of letters, digits, underscores, dots and dashes. Wildcards, policy variables, spaces and parent steps are not allowed."
  }
}

variable "host_launch_hold_parameter_name" {
  description = "Parameter Store name of the launch hold that the services apply command sets and clears (the services variable of the same name). The Airflow launch role may read this one name; the project user may put and read it."
  type        = string
  default     = "/healthcare_hai_prediction/host_launch_hold"
  nullable    = false

  validation {
    condition     = length(var.host_launch_hold_parameter_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.host_launch_hold_parameter_name)) && !can(regex("^/(?i:aws|ssm)", var.host_launch_hold_parameter_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores. Dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "services_apply_lock_parameter_name" {
  description = "Parameter Store name of the services apply lock. scripts/infrastructure/services_apply.py creates it without overwrite before each services apply (so a second apply anywhere is refused) and deletes it after the apply settles. The project user may create, read and delete this one name."
  type        = string
  default     = "/healthcare_hai_prediction/services_apply_lock"
  nullable    = false

  validation {
    condition     = length(var.services_apply_lock_parameter_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.services_apply_lock_parameter_name)) && !can(regex("^/(?i:aws|ssm)", var.services_apply_lock_parameter_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores. Dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

locals {
  # The task role each family runs with, as the host definitions of infra/jobs take them. Promote reuses the training role.
  airflow_launch_family_roles = {
    train    = "job_train_task"
    train_m1 = "job_train_task"
    train_m2 = "job_train_task"
    train_m4 = "job_train_task"
    train_m5 = "job_train_task"
    train_m6 = "job_train_task"
    bronze   = "job_write_bronze_task"
    # The bronze stage job (infra/jobs/bronze.tf) runs the bronze task role: it writes the run's request and source inventory (infra/iam/bronze_writer.tf).
    bronze_stage = "job_write_bronze_task"
    # The source_objects job runs the bronze task role too: it lists the captured versions and commits the inventory table bronze.source_objects.
    source_objects = "job_write_bronze_task"
    silver         = "job_write_silver_task"
    gold           = "job_write_gold_task"
    features       = "job_write_features_task"
    features_m1    = "job_write_features_task"
    features_m2    = "job_write_features_task"
    features_m3    = "job_write_features_task"
    features_m4    = "job_write_features_task"
    features_m5    = "job_write_features_task"
    features_m6    = "job_write_features_task"
    drift          = "job_drift_task"
    promote        = "job_train_task"
    serve          = "job_serve_task"
    metadata       = "job_openmetadata_task"
    publisher      = "job_publisher_task"
  }
  # The staged request a family's run reads before it starts. Only the bronze and publisher families stage one: a serving deployment is a closed launch request. The launch
  # reads the publisher's (orchestration/publisher_launch.py) and binds every attempt to its digest.
  airflow_launch_request_files = {
    bronze    = "bronze_request.json"
    publisher = "publisher_request.json"
  }
  # The six model sets of the features job and the five training families beside train are host families of their own (infra/jobs/host_sets.tf) that run as the
  # features or training task role. A launch role that may start the features or train family may start theirs too, so no family list has to name them.
  airflow_launch_set_families = concat(
    contains(var.airflow_launch_families, "features") ? [for set in ["m1", "m2", "m3", "m4", "m5", "m6"] : "features_${set}"] : [],
    contains(var.airflow_launch_families, "train") ? [for model in ["m1", "m2", "m4", "m5", "m6"] : "train_${model}"] : []
  )
  airflow_launch_families_sorted = sort(concat(var.airflow_launch_families, local.airflow_launch_set_families))
  airflow_launch_request_arns = [
    for family in local.airflow_launch_families_sorted : "arn:aws:s3:::${var.data_bucket_name}/lakehouse/run_stage/*/inputs/${local.airflow_launch_request_files[family]}"
    if contains(keys(local.airflow_launch_request_files), family)
  ]
  airflow_launch_policy_values = merge(local.owner_policy_values, {
    PROJECT_TAG                     = local.platform_project_tag
    CLUSTER_ARN                     = "${local.ecs_arn}:cluster/${local.cluster_name}"
    CONTAINER_INSTANCE_ARN_PATTERN  = "${local.ecs_arn}:container-instance/${local.cluster_name}/*"
    TASK_ARN_PATTERN                = "${local.ecs_arn}:task/${local.cluster_name}/*"
    LOG_GROUP_NAME                  = format(local.platform_name, "jobs")
    DATA_BUCKET_NAME                = var.data_bucket_name
    HOST_LAUNCH_HOLD_PARAMETER_NAME = var.host_launch_hold_parameter_name
    # The launch role reads the services apply lock (ReadLaunchHoldAndApplyLock); the project user's ssm policy grants its create, read and delete.
    SERVICES_APPLY_LOCK_PARAMETER_NAME = var.services_apply_lock_parameter_name
    RECORD_PREFIX                      = var.airflow_launch_record_prefix
    REQUEST_OBJECT_ARNS                = jsonencode(local.airflow_launch_request_arns)
    FAMILIES                           = jsonencode(local.airflow_launch_families_sorted)
    TASK_DEFINITION_ARNS               = jsonencode([for family in local.airflow_launch_families_sorted : "${local.ecs_arn}:task-definition/${var.project_name}_job_${family}_host_${var.environment}:*"])
    ROLE_ARNS = jsonencode(sort(distinct(concat(
      ["arn:aws:iam::${var.expected_account_id}:role/${format(local.platform_name, "job_execution")}"],
      [for family in local.airflow_launch_families_sorted : "arn:aws:iam::${var.expected_account_id}:role/${format(local.platform_name, local.airflow_launch_family_roles[family])}"]
    ))))
  })
}

locals {
  # The inline policies of the launch role, each rendered once, so the quota check below counts exactly what the role gets. A policy that no named family needs
  # is left out, as its resource is. IAM counts the characters of all inline policies of one role together, white space left out (10,240 at most).
  airflow_launch_inline_documents = merge(
    {
      jobs      = templatefile("${path.module}/owner_policies/airflow_launch_jobs.json", local.airflow_launch_policy_values)
      records   = templatefile("${path.module}/owner_policies/airflow_launch_records.json", local.airflow_launch_policy_values)
      code_runs = templatefile("${path.module}/owner_policies/airflow_launch_code_runs.json", local.airflow_launch_policy_values)
    },
    { for name in ["requests"] : name => templatefile("${path.module}/owner_policies/airflow_launch_requests.json", local.airflow_launch_policy_values) if length(local.airflow_launch_request_arns) > 0 },
    { for name in ["bronze_record"] : name => templatefile("${path.module}/owner_policies/airflow_launch_bronze_record.json", local.airflow_launch_policy_values) if contains(var.airflow_launch_families, "bronze") },
    { for name in ["research_records"] : name => templatefile("${path.module}/owner_policies/airflow_launch_research_records.json", local.airflow_launch_policy_values) if contains(var.airflow_launch_families, "promote") },
    { for name in ["drift_records"] : name => local.drift_policy_documents.drift_records_read if contains(var.airflow_launch_families, "drift") }
  )
  # The lineage policy is a customer managed policy (below), so it is not in the map and does not count against the inline quota.
  airflow_launch_lineage_document    = templatefile("${path.module}/owner_policies/airflow_launch_lineage.json", local.airflow_launch_policy_values)
  airflow_launch_inline_policy_chars = sum([for document in values(local.airflow_launch_inline_documents) : length(jsonencode(jsondecode(document)))])
}

output "airflow_launch_inline_policy_chars" {
  description = "The characters of the inline policies of the Airflow launch role that count against the 10240 quota of one role. 0 until airflow_launch_prepared is true."
  value       = var.airflow_launch_prepared ? local.airflow_launch_inline_policy_chars : 0
}

resource "aws_iam_role" "airflow_launch_task" {
  count = var.airflow_launch_prepared ? 1 : 0

  name                 = format(local.platform_name, "airflow_launch_task")
  permissions_boundary = lookup(local.project_role_boundary, format(local.platform_name, "airflow_launch_task"), local.project_boundary_arn.role)
  description          = "Airflow scheduler: runs, stops and describes the host definitions of the named job families only, passes their roles, writes each launch record once and reads the code digest, the staged code archive, the job logs, the layer run records and the lakehouse object versions, and describes the host auto scaling group."
  max_session_duration = 3600
  assume_role_policy   = local.ecs_tasks_trust
  tags                 = local.project_tags
}

resource "aws_iam_role_policy" "airflow_launch_jobs" {
  count = var.airflow_launch_prepared ? 1 : 0

  name   = "airflow_launch_jobs"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.jobs

  # This policy grows with each family, and an applied role holds the old inline lineage policy (below) until this apply deletes it. Both do not fit the quota.
  depends_on = [aws_iam_role_policy.airflow_launch_lineage]

  lifecycle {
    precondition {
      condition     = local.airflow_launch_inline_policy_chars <= 10240
      error_message = "The inline policies of the Airflow launch role together are ${local.airflow_launch_inline_policy_chars} characters (white space left out), over the IAM limit of 10240 for the inline policies of one role. Use a shorter data bucket name or name fewer families. The family ARN, task tag and role conditions stay as they are."
    }
  }
}

resource "aws_iam_role_policy" "airflow_launch_records" {
  count = var.airflow_launch_prepared ? 1 : 0

  name   = "airflow_launch_records"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.records
}

# The lineage of a layer job rebuilds its dataset versions from the run's pin file, its pin claim and its output record
# (orchestration/ecs_lineage.py). The launch jobs policy already reads those under lakehouse/layer_runs/ (ReadLayerRunRecords), so this policy adds only the
# per-table inputs record of the dbt copy under metadata/dbt/, with no write. It is a customer managed policy: the inline policies of the role share one 10240
# character quota, which the job families fill.
# For the same reason it holds the one list grant of the research records (ListResearchRecordNames). The chain of the research DAG and the serve preflight
# read a record that may not be stored yet: the canary result and the notice receipts. The reader lists the exact key first and reads only a key that the
# listing names (orchestration/airflow_steps.py, object_reader), so it never rests on what S3 answers for the read of an absent key. The grant names each
# key that the reader lists and no folder: research/<run>/<kind>_HAI_<n>.json for a research run ID of each of its three lengths (no attempt, one digit, two
# digits) and the four kinds that the scheduler reads. A ? stands for exactly one character, so a longer name, a deeper folder and another kind are
# refused as the prefix of a listing. A name of the same length with another character in the place of a ? is accepted. The answer to an accepted prefix also
# names the longer keys that begin with it. The role gets no object under any of them except under research/.
# The name and the description of the policy stay as they were applied: IAM replaces a managed policy to change either of them.
# Owner apply order for the move, once, on a stack where the lineage statements are still inline:
#   1. Apply with -target=aws_iam_role_policy_attachment.airflow_launch_lineage_read. It creates the managed policy and attaches it; the inline policies stay.
#   2. Read the attachment back: aws iam list-attached-role-policies --role-name <project>_airflow_launch_task_<environment> must list <project>_airflow_launch_lineage_<environment>. Stop if it does not.
#   3. Apply without a target and without -refresh=false (a plan that does not refresh orders nothing). It deletes the inline policy airflow_launch_lineage
#      and only then widens airflow_launch_jobs (its depends_on). scripts/infrastructure/run_iam_upgrade_plan_e2e.py reads this order from the real plan.
# Terraform deletes a resource that left the configuration in no order relative to the others, so the block below keeps the old address at count 0: that is
# what gives the jobs policy something to wait for. It creates nothing and can go once step 3 has been applied.
resource "aws_iam_role_policy" "airflow_launch_lineage" {
  count = 0

  name   = "airflow_launch_lineage"
  role   = one(aws_iam_role.airflow_launch_task[*].name)
  policy = local.airflow_launch_lineage_document
}

resource "aws_iam_policy" "airflow_launch_lineage_read" {
  count = var.airflow_launch_prepared ? 1 : 0

  name        = format(local.platform_name, "airflow_launch_lineage")
  description = "Read the per-table inputs record of each silver, gold and features dbt copy, which the lineage of a layer run rebuilds its events from."
  policy      = local.airflow_launch_lineage_document
  tags        = local.project_tags

  lifecycle {
    precondition {
      condition     = length(jsonencode(jsondecode(local.airflow_launch_lineage_document))) <= 6144
      error_message = "The managed lineage policy of the Airflow launch role is over the 6144 character quota of one managed policy. Split it."
    }
  }
}

resource "aws_iam_role_policy_attachment" "airflow_launch_lineage_read" {
  count = var.airflow_launch_prepared ? 1 : 0

  role       = aws_iam_role.airflow_launch_task[0].name
  policy_arn = aws_iam_policy.airflow_launch_lineage_read[0].arn
}

# The staged request of a bronze run holds its tables, target and dry run flag, and that of a Run 3 publisher run names its inputs, queue, resumed sources and prior state. Only a launch role that may start the bronze or publisher family can read them.
resource "aws_iam_role_policy" "airflow_launch_requests" {
  count = var.airflow_launch_prepared && length(local.airflow_launch_request_arns) > 0 ? 1 : 0

  name   = "airflow_launch_requests"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.requests
}

# The bronze check container writes lakehouse/bronze_runs/<run>/check.json once. The launch mode reads it as the bronze job's evidence: the table snapshots
# and the objects the run loaded. Only a launch role that may start the bronze family can read it, and only that record name.
resource "aws_iam_role_policy" "airflow_launch_bronze_record" {
  count = var.airflow_launch_prepared && contains(var.airflow_launch_families, "bronze") ? 1 : 0

  name   = "airflow_launch_bronze_record"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.bronze_record
}

# Every job's launch reads lakehouse/run_stage/<run>/inputs/code_run.json, the run whose staged code the run uses (orchestration/ecs_preflight.py,
# S3CodeRuns). The pipeline binding gate and the drift step create it once. The list grant on that key alone makes a missing binding answer 404, which reads as the
# run's own code, instead of 403, which the step never reads as missing. The same list grant on code.sha256 lets the binding gate see that a bronze run has no
# hand-staged code (404) and take its ingestion run's code, instead of waiting on a 403.
resource "aws_iam_role_policy" "airflow_launch_code_runs" {
  count = var.airflow_launch_prepared ? 1 : 0

  name   = "airflow_launch_code_runs"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.code_runs
}

# The research DAG's chain step runs in the Airflow scheduler and reads the records that the research and canary phases of the promote task store under
# research/ (the research record of each type and the canary result), to decide which types have a challenger and which passed their canary. A launch role that
# may start the promote family gets the get action here, with no write and no other prefix. The list grant on the names of these records is in the managed
# policy of the role (airflow_launch_lineage_read, above).
resource "aws_iam_role_policy" "airflow_launch_research_records" {
  count = var.airflow_launch_prepared && contains(var.airflow_launch_families, "promote") ? 1 : 0

  name   = "airflow_launch_research_records"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.research_records
}

# The drift DAG's decision step runs in the Airflow scheduler and reads the records the drift task published under drift/. The scheduler runs as the launch
# role, so a launch role that may start the drift family reads them with the same document as the drift stack's read. The control-plane role gains nothing.
resource "aws_iam_role_policy" "airflow_launch_drift_records" {
  count = var.airflow_launch_prepared && contains(var.airflow_launch_families, "drift") ? 1 : 0

  name   = "airflow_launch_drift_records"
  role   = aws_iam_role.airflow_launch_task[0].name
  policy = local.airflow_launch_inline_documents.drift_records
}

output "airflow_launch_roles" {
  description = "The prepared launch role name, ARN and unique ID, the job families it may start and its record prefix. Empty until airflow_launch_prepared is true. The services stack takes the ARN as airflow_launch_task_role_arn, the task role of the Airflow scheduler."
  value = {
    for role in aws_iam_role.airflow_launch_task : "airflow_launch_task" => {
      name          = role.name
      arn           = role.arn
      unique_id     = role.unique_id
      families      = local.airflow_launch_families_sorted
      record_prefix = var.airflow_launch_record_prefix
    }
  }
}
