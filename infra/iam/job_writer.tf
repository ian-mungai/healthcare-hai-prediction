locals {
  # The qualification job reads under raw only when its collection follows the ingestion records.
  job_writer_e2e_reads_raw      = contains(local.bronze_raw_read_collections, var.bronze_qualification_collection)
  job_writer_e2e_source_roots   = local.job_writer_e2e_reads_raw ? local.bronze_source_roots : [""]
  job_writer_e2e_record_folders = local.job_writer_e2e_reads_raw ? local.bronze_record_folders : []
  job_writer_e2e_namespaces     = concat(["silver_e2e", "gold_e2e", "features_e2e", "silver_dictionary_e2e", "gold_dictionary_e2e"], local.bronze_test_namespaces)
  job_writer_e2e_parameters     = [var.aws_polaris_e2e_client_id_name, var.aws_polaris_e2e_client_secret_name]
  job_writer_e2e_inputs = {
    BUCKET_ARN                = local.bronze_bucket_arn
    TEST_OBJECT_ARNS          = jsonencode([for name in local.job_writer_e2e_namespaces : "${local.bronze_bucket_arn}/lakehouse/${name}/*"])
    TEST_LIST_PREFIXES        = jsonencode([for name in local.job_writer_e2e_namespaces : "lakehouse/${name}/*"])
    BRONZE_TEST_OBJECT_ARNS   = jsonencode([for name in local.bronze_test_namespaces : "${local.bronze_bucket_arn}/lakehouse/${name}/*"])
    BRONZE_TEST_LIST_PREFIXES = jsonencode([for name in local.bronze_test_namespaces : "lakehouse/${name}/*"])
    SOURCE_OBJECT_ARNS        = jsonencode(concat([for root in local.job_writer_e2e_source_roots : "${local.bronze_bucket_arn}/${root}${var.bronze_qualification_collection}/*"], [for folder in local.job_writer_e2e_record_folders : "${local.bronze_bucket_arn}/${folder}*"]))
    SOURCE_LIST_PREFIXES      = jsonencode(concat([for root in local.job_writer_e2e_source_roots : "${root}${var.bronze_qualification_collection}/*"], [for folder in local.job_writer_e2e_record_folders : "${folder}*"]))
    E2E_PARAMETER_ARNS        = jsonencode([for name in local.job_writer_e2e_parameters : "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${name}"])
  }
}

resource "aws_iam_role" "job_write_e2e_task" {
  count = var.job_writer_e2e_prepared ? 1 : 0

  name                 = format(local.platform_name, "job_write_e2e_task")
  permissions_boundary = lookup(local.project_role_boundary, format(local.platform_name, "job_write_e2e_task"), local.project_boundary_arn.role)
  description          = "Qualification writer: nine test namespaces and versioned reads of one selected source collection."
  max_session_duration = 3600
  assume_role_policy   = local.ecs_tasks_trust
  tags                 = local.project_tags

  lifecycle {
    precondition {
      condition     = local.bronze_table_map.namespace == "bronze" && contains(local.bronze_collections, var.bronze_qualification_collection)
      error_message = "Test writer preparation requires one qualification source collection from the bronze table map."
    }

    precondition {
      condition     = length(distinct(local.job_writer_credential_names)) == length(local.job_writer_credential_names)
      error_message = "Every AWS reader and writer pair must be distinct from every other pair and the configured Mac reader, writers and administrator."
    }
  }
}

resource "aws_iam_role_policy" "job_writer_e2e_storage" {
  count = var.job_writer_e2e_prepared ? 1 : 0

  name   = "qualification_objects_and_versioned_source"
  role   = aws_iam_role.job_write_e2e_task[0].name
  policy = templatefile("${path.module}/owner_policies/job_writer_e2e_storage.json", local.job_writer_e2e_inputs)
}

resource "aws_iam_role_policy" "job_writer_e2e_stage" {
  count = var.job_writer_e2e_prepared ? 1 : 0

  name   = "stage_read"
  role   = aws_iam_role.job_write_e2e_task[0].name
  policy = local.job_policy_documents.job_stage_read
}

resource "aws_iam_role_policy" "job_writer_e2e_execution" {
  count = var.job_writer_e2e_prepared ? 1 : 0

  name   = "inject_qualification_pair"
  role   = aws_iam_role.job["execution"].name
  policy = templatefile("${path.module}/owner_policies/job_writer_e2e_execution.json", local.job_writer_e2e_inputs)
}

output "job_writer_e2e_contract" {
  description = "Prepared qualification identity, scoped parameter names and source selection. Catalog admission remains separate."
  value = {
    prepared              = var.job_writer_e2e_prepared
    principal             = "e2e_writer"
    task_role             = try({ name = aws_iam_role.job_write_e2e_task[0].name, arn = aws_iam_role.job_write_e2e_task[0].arn, unique_id = aws_iam_role.job_write_e2e_task[0].unique_id }, null)
    parameter_names       = local.job_writer_e2e_parameters
    namespaces            = local.job_writer_e2e_namespaces
    source_collection     = var.bronze_qualification_collection
    production_activation = false
  }
}

locals {
  job_writer_layer_definitions = {
    silver = {
      prefixes        = ["silver", "silver_dictionary"]
      parameter_names = [var.aws_polaris_silver_client_id_name, var.aws_polaris_silver_client_secret_name]
    }
    gold = {
      prefixes        = ["gold", "gold_dictionary", "catalog_backups"]
      parameter_names = [var.aws_polaris_gold_client_id_name, var.aws_polaris_gold_client_secret_name]
    }
    features = {
      prefixes        = ["features"]
      parameter_names = [var.aws_polaris_features_client_id_name, var.aws_polaris_features_client_secret_name]
    }
  }
  job_writer_credential_names = concat(
    [var.aws_polaris_reader_client_id_name, var.aws_polaris_reader_client_secret_name],
    local.job_writer_e2e_parameters,
    flatten([for layer in ["silver", "gold", "features"] : local.job_writer_layer_definitions[layer].parameter_names]),
    local.bronze_parameter_names,
    [
      var.polaris_root_secret_name,
      var.polaris_reader_client_id_name, var.polaris_reader_client_secret_name,
      var.polaris_silver_client_id_name, var.polaris_silver_client_secret_name,
      var.polaris_gold_client_id_name, var.polaris_gold_client_secret_name
    ]
  )
  job_writer_production_parameters = concat(
    var.job_writer_layers_prepared ? flatten([for layer in ["silver", "gold", "features"] : local.job_writer_layer_definitions[layer].parameter_names]) : [],
    var.bronze_writer_prepared ? local.bronze_parameter_names : []
  )
  job_writer_production_roles = merge(
    { for layer, role in aws_iam_role.job_write_layer_task : layer => role.name },
    { for role in aws_iam_role.bronze_writer : "bronze" => role.name }
  )
}

resource "aws_iam_role" "job_write_layer_task" {
  for_each = var.job_writer_layers_prepared ? local.job_writer_layer_definitions : {}

  name                 = format(local.platform_name, "job_write_${each.key}_task")
  permissions_boundary = lookup(local.project_role_boundary, format(local.platform_name, "job_write_${each.key}_task"), local.project_boundary_arn.role)
  description          = "${title(each.key)} table and backup access. Catalog writes remain separately gated."
  max_session_duration = 3600
  assume_role_policy   = local.ecs_tasks_trust
  tags                 = local.project_tags

  lifecycle {
    precondition {
      condition     = length(distinct(local.job_writer_credential_names)) == length(local.job_writer_credential_names)
      error_message = "Every AWS reader and writer pair must be distinct from every other pair and the configured Mac reader, writers and administrator."
    }
  }
}

resource "aws_iam_role_policy" "job_writer_layer_storage" {
  for_each = aws_iam_role.job_write_layer_task

  name = "layer_tables_and_backups"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_storage.json", {
    BUCKET_ARN          = local.bronze_bucket_arn
    TABLE_OBJECT_ARNS   = jsonencode([for prefix in local.job_writer_layer_definitions[each.key].prefixes : "${local.bronze_bucket_arn}/lakehouse/${prefix}/*"])
    TABLE_LIST_PREFIXES = jsonencode([for prefix in local.job_writer_layer_definitions[each.key].prefixes : "lakehouse/${prefix}/*"])
  })
}

resource "aws_iam_role_policy" "job_writer_stage" {
  for_each = local.job_writer_production_roles

  name   = "stage_read"
  role   = each.value
  policy = local.job_policy_documents.job_stage_read
}

resource "aws_iam_role_policy" "job_writer_execution" {
  count = length(local.job_writer_production_parameters) > 0 ? 1 : 0

  name = "inject_production_writer_pairs"
  role = aws_iam_role.job["execution"].name
  policy = templatefile("${path.module}/owner_policies/job_writer_execution.json", {
    WRITER_PARAMETER_ARNS = jsonencode([for name in local.job_writer_production_parameters : "arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${name}"])
  })
}

output "job_writer_layer_contract" {
  description = "Prepared production roles and pair names with activation off. Fence inputs are requests only and attach no fence statements in this batch."
  value = {
    prepared = {
      silver   = var.job_writer_layers_prepared
      gold     = var.job_writer_layers_prepared
      features = var.job_writer_layers_prepared
      bronze   = var.bronze_writer_prepared
    }
    parameter_names       = merge({ for layer, definition in local.job_writer_layer_definitions : layer => definition.parameter_names }, { bronze = local.bronze_parameter_names })
    production_activation = false
    fence_requests = {
      catalog_cutover_fenced = var.catalog_cutover_fenced
      aws_writers_fenced     = var.aws_writers_fenced
    }
  }
}

locals {
  job_layer_run_inputs         = { silver = "bronze", gold = "silver", features = "gold" }
  job_layer_run_upload_layers  = ["silver", "gold"]
  job_layer_run_registry_key   = "lakehouse/feast/registry.pb"
  job_layer_run_prepared_roles = var.job_layer_runs_prepared ? aws_iam_role.job_write_layer_task : {}
}

# The records of a features run that its release phase reads (scripts/features/online_release.py).
locals {
  job_layer_run_release_records = ["online_hold.json", "online_release.json", "feast_materialize.json"]
  # The Feast phase puts the apply record once and, on a retry, reads the stored one back to tell a repeat from another publication
  # (scripts/lakehouse/layer_run.py put_record_once). The key exists by then, so this record needs the read and no list (owner, Nov 14 2026).
  job_layer_run_readback_records = ["feast_apply.json"]
}

resource "aws_iam_role_policy" "job_writer_layer_input" {
  for_each = local.job_layer_run_prepared_roles

  name = "layer_input_read"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_input.json", {
    BUCKET_ARN          = local.bronze_bucket_arn
    INPUT_OBJECT_ARNS   = jsonencode(["${local.bronze_bucket_arn}/lakehouse/${local.job_layer_run_inputs[each.key]}/*"])
    INPUT_LIST_PREFIXES = jsonencode(["lakehouse/${local.job_layer_run_inputs[each.key]}/*"])
    # A model set pins the published features base, so the features task also lists the versions of its own prefix (scripts/lakehouse/layer_run.py input_prefix).
    INPUT_VERSION_PREFIXES = jsonencode(concat(["lakehouse/${local.job_layer_run_inputs[each.key]}/*"], each.key == "features" ? ["lakehouse/features/*"] : []))
  })
}

resource "aws_iam_role_policy" "job_writer_layer_upload" {
  for_each = { for layer, role in local.job_layer_run_prepared_roles : layer => role if contains(local.job_layer_run_upload_layers, layer) }

  name = "layer_run_upload"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_upload.json", {
    # Gold also copies its dbt files to the three fixed keys under metadata/dbt/ that the catalog task reads today, and to no other key there; the per-run
    # copies have their own grant (job_writer_layer_dbt). The fixed keys go when the catalog reads the per-run copies.
    UPLOAD_OBJECT_ARNS = jsonencode(concat(
      ["${local.bronze_bucket_arn}/lakehouse/layer_runs/${each.key}/*"],
      [for name in ["manifest.json", "catalog.json", "run_results.json"] : "${local.bronze_bucket_arn}/metadata/dbt/${name}" if each.key == "gold"]
    ))
  })
}

# Each layer run copies its dbt files once to metadata/dbt/<layer>/<run>/ for the catalog (scripts/lakehouse/layer_run.py, a write-once put). The writer reads
# a copy back only to compare a repeat. Gold's three fixed keys (job_writer_layer_upload) stay until the catalog reads the per-run copies.
resource "aws_iam_role_policy" "job_writer_layer_dbt" {
  for_each = local.job_layer_run_prepared_roles

  name = "layer_run_dbt_copy"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_dbt.json", {
    DBT_OBJECT_ARNS = jsonencode(["${local.bronze_bucket_arn}/metadata/dbt/${each.key}/*"])
  })
}

# One publish of a layer target runs at a time: the publish phase (and gold maintenance) holds the lease object lakehouse/publish_locks/<namespace>.json, read
# and written only with conditional puts (scripts/lakehouse/layer_run.py publish_lease, scripts/lakehouse/object_lease.py). Each layer role reaches only the lease
# of the real namespace of its own publish contract. A fixture publish holds its lease only in a local warehouse, so no role reaches an E2E namespace's lease.
locals {
  job_layer_run_lease_keys = { for layer, path in local.athena_contracts : layer => "lakehouse/publish_locks/${jsondecode(file(path)).publish.namespaces.real}.json" }
}

resource "aws_iam_role_policy" "job_writer_layer_lease" {
  for_each = local.job_layer_run_prepared_roles

  name = "layer_publish_lease"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_lease.json", {
    LEASE_OBJECT_ARNS = jsonencode(["${local.bronze_bucket_arn}/${local.job_layer_run_lease_keys[each.key]}"])
  })
}

resource "aws_iam_role_policy" "job_writer_layer_state" {
  for_each = { for layer, role in local.job_layer_run_prepared_roles : layer => role if layer == "features" }

  name = "layer_run_state"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_layer_upload.json", {
    UPLOAD_OBJECT_ARNS = jsonencode(["${local.bronze_bucket_arn}/lakehouse/layer_runs/${each.key}/*/state/*"])
  })
}

resource "aws_iam_role_policy" "job_writer_features_feast" {
  for_each = { for layer, role in local.job_layer_run_prepared_roles : layer => role if layer == "features" }

  name = "feast_registry_and_redis_password"
  role = each.value.name
  policy = templatefile("${path.module}/owner_policies/job_writer_features_feast.json", {
    REGISTRY_OBJECT_ARNS = jsonencode(["${local.bronze_bucket_arn}/${local.job_layer_run_registry_key}"])
    REDIS_PARAMETER_ARNS = jsonencode(["arn:aws:ssm:${var.aws_region}:${var.expected_account_id}:parameter${var.redis_password_name}"])
    # The Feast phase of an online model set reads the Production record of each infection type, which the promote job writes (scripts/training/production_record.py).
    BUCKET_ARN               = local.bronze_bucket_arn
    PRODUCTION_OBJECT_ARNS   = jsonencode(["${local.bronze_bucket_arn}/promote/production/*"])
    PRODUCTION_LIST_PREFIXES = jsonencode(["promote/production/*"])
    # Before it loads or releases an online set, the phase lists the promotion lease generations of each model and refuses an unresolved promotion
    # (scripts/features/feast_sets.py unresolved_promotion). It lists promote/models/<model>/ and reads no lease record.
    LEASE_LIST_PREFIXES = jsonencode(["promote/models/*/"])
    # The release phase of the features task (scripts/features/online_release.py) reads the hold, release and load records of a features run. It lists each exact
    # key first, because a read of a missing key is AccessDenied for a role that may not list the bucket (scripts/features/feast_sets.py S3HoldStore). The role
    # already puts under lakehouse/layer_runs/features/; this adds the read and the list of those three names, the read of the apply record, and no other
    # record of a run.
    RUN_RECORD_OBJECT_ARNS   = jsonencode([for name in concat(local.job_layer_run_release_records, local.job_layer_run_readback_records) : "${local.bronze_bucket_arn}/lakehouse/layer_runs/features/*/${name}"])
    RUN_RECORD_LIST_PREFIXES = jsonencode([for name in local.job_layer_run_release_records : "lakehouse/layer_runs/features/*/${name}"])
  })
}

output "job_layer_runs_contract" {
  description = "Prepared run grants of the silver, gold and features jobs: the input layer each reads and the upload prefix of each layer that uploads. Activation stays off."
  value = {
    prepared              = var.job_layer_runs_prepared
    inputs                = var.job_layer_runs_prepared ? local.job_layer_run_inputs : {}
    uploads               = var.job_layer_runs_prepared ? { for layer in concat(local.job_layer_run_upload_layers, var.job_features_image_prepared ? ["features"] : []) : layer => "lakehouse/layer_runs/${layer}/" } : {}
    production_activation = false
  }
}

# The features job uploads its run records for the acceptance report. Feast reads its registry through the project registry store with GetObject and
# PutObject only (scripts/features/feast_registry_store.py), so no unprefixed s3:ListBucket is granted (owner, Nov 6 2026). This grant belongs to the
# features activation, so a silver or gold window changes nothing on this role.
resource "aws_iam_role_policy" "job_writer_features_activation" {
  count = var.job_features_image_prepared ? 1 : 0

  name = "features_run_upload"
  role = aws_iam_role.job_write_layer_task["features"].name
  policy = templatefile("${path.module}/owner_policies/job_writer_features_activation.json", {
    BUCKET_ARN      = local.bronze_bucket_arn
    RUN_OBJECT_ARNS = jsonencode(["${local.bronze_bucket_arn}/lakehouse/layer_runs/features/*"])
  })
}

# The shared execution policy names three image repositories. The features layer job also runs the feature store image, and the training grant for that
# repository belongs to the training flag, so this one grant stands alone and names that single repository.
resource "aws_iam_role_policy" "job_features_image_pull" {
  count = var.job_features_image_prepared ? 1 : 0

  name   = "features_image"
  role   = aws_iam_role.job["execution"].name
  policy = templatefile("${path.module}/owner_policies/job_features_image.json", local.job_policy_inputs)
}
