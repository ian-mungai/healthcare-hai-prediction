locals {
  athena_mirror_config = jsondecode(file("${path.module}/../../config/lakehouse/athena_mirror.json"))
  # The mirror covers the silver, gold and features layers (every table their publishes write), the bronze layer (every table of config/lakehouse/bronze_tables.json
  # and the inventory table bronze.source_objects, which the source_objects job registers)
  # and the generated dictionaries of the bronze, silver and gold tables (the bronze_dictionary, silver_dictionary and gold_dictionary layers, owner decisions of
  # Nov 20 and Dec 16 2026), and no qualification or other test namespace and no runs table. The OpenMetadata Glue connector catalogs the registrations of every
  # layer, the dictionaries included (OpenMetadata 2.0.7 has no Iceberg connector), so its task role reads the databases of every configured layer.
  athena_layers         = { for layer, spec in local.athena_mirror_config.layers : layer => merge(spec, { database = format(var.glue_name_format, spec.database) }) }
  athena_workgroup_name = format(var.glue_name_format, local.athena_mirror_config.workgroup.name)
  athena_account_arn    = "arn:aws:glue:${var.aws_region}:${var.expected_account_id}"
  athena_catalog_arn    = "${local.athena_account_arn}:catalog"
  athena_results_path   = "${local.athena_mirror_config.workgroup.results_prefix}*"
  athena_workgroup_arn  = "arn:aws:athena:${var.aws_region}:${var.expected_account_id}:workgroup/${local.athena_workgroup_name}"
  athena_table_arns     = { for layer, spec in local.athena_layers : layer => "${local.athena_account_arn}:table/${spec.database}/*" }
  # The reader reads the folder of each configured mirror layer, bronze and the three dictionary layers included, one grant each, and of the rest of the bucket
  # only the query results: not a test namespace and not a folder that only starts with a layer name. Each grant ends at the directory boundary,
  # lakehouse/<namespace>/*. The bookkeeping table publish_runs of a layer sits inside its layer folder and stays unreadable by an explicit deny, which wins over
  # the layer grant. Per-table folders would not fit one inline role policy, which is why the grant is per layer.
  athena_contracts = {
    silver   = "${path.module}/../../data_contracts/lakehouse/silver_publish.json"
    gold     = "${path.module}/../../data_contracts/lakehouse/gold_contract.json"
    features = "${path.module}/../../data_contracts/lakehouse/features_publish.json"
  }
  # Bronze has no publish contract and no publish_runs table; it gets the same deny for uniformity.
  athena_runs_tables   = { for layer, path in local.athena_contracts : layer => jsondecode(file(path)).publish.runs_table }
  athena_layer_folders = [for layer, spec in local.athena_layers : "lakehouse/${spec.namespace}/*"]
  athena_runs_folders  = [for layer, spec in local.athena_layers : "lakehouse/${spec.namespace}/${lookup(local.athena_runs_tables, layer, "publish_runs")}/*"]
  # Every mirrored layer has a writer role that registers its tables when a load or publish commits: the silver, gold and features layer writers and the bronze
  # writer. A dictionary layer names its writer in the config: the bronze load registers bronze_dictionary, and the silver and gold publishes register their own.
  # A writer reaches only the databases of the layers it writes (the grants below); the endpoint lets each of them use the four mirror actions, so its resources
  # are the databases of every configured layer.
  athena_mirror_arns        = concat([local.athena_catalog_arn], flatten([for layer, spec in local.athena_layers : ["${local.athena_account_arn}:database/${spec.database}", local.athena_table_arns[layer]]]))
  athena_writer_mirror_arns = local.athena_mirror_arns
  # The layer whose writer role registers a layer's tables: the layer itself, unless the config names a writer (the dictionary layers).
  athena_writer_layer  = { for layer, spec in local.athena_layers : layer => lookup(spec, "writer", layer) }
  athena_glue_endpoint = var.athena_mirror_prepared && var.job_endpoints_enabled
  athena_reader_policy = templatefile("${path.module}/owner_policies/athena_reader.json", {
    WORKGROUP_ARN      = local.athena_workgroup_arn
    GLUE_ARNS          = jsonencode(local.athena_mirror_arns)
    TABLE_OBJECT_ARNS  = jsonencode([for folder in local.athena_layer_folders : "${local.bronze_bucket_arn}/${folder}"])
    DENIED_OBJECT_ARNS = jsonencode([for folder in local.athena_runs_folders : "${local.bronze_bucket_arn}/${folder}"])
    LIST_PREFIXES      = jsonencode(concat(local.athena_layer_folders, [local.athena_results_path]))
    BUCKET_ARN         = local.bronze_bucket_arn
    RESULTS_OBJECT_ARN = "${local.bronze_bucket_arn}/${local.athena_results_path}"
  })
  athena_writer_arns = distinct([for layer, writer in local.athena_writer_layer : "arn:aws:iam::${var.expected_account_id}:role/${format(local.platform_name, "job_write_${writer}_task")}"])
  # The role that each layer's grant attaches to, behind its own switches: the layer writers follow job_writer_layers_prepared, the bronze writer follows
  # bronze_writer_prepared (its own role in bronze_writer.tf, not one of the layer writer definitions). A role carries the grant of every layer it writes, one
  # policy each. All need the mirror itself.
  athena_writer_policies = {
    for layer, spec in local.athena_layers : layer => templatefile("${path.module}/owner_policies/job_writer_glue_mirror.json", {
      CATALOG_ARN       = local.athena_catalog_arn
      DATABASE_ARN      = "${local.athena_account_arn}:database/${spec.database}"
      REGISTRATION_ARNS = jsonencode([local.athena_catalog_arn, "${local.athena_account_arn}:database/${spec.database}", local.athena_table_arns[layer]])
    })
  }
  athena_writer_roles = merge(
    var.athena_mirror_prepared && var.job_writer_layers_prepared ? { for layer, writer in local.athena_writer_layer : layer => aws_iam_role.job_write_layer_task[writer].name if contains(keys(local.job_writer_layer_definitions), writer) } : {},
    var.athena_mirror_prepared && var.bronze_writer_prepared ? { for layer, writer in local.athena_writer_layer : layer => aws_iam_role.bronze_writer[0].name if writer == "bronze" } : {},
  )
  # The catalog task role of the OpenMetadata ingestion (the metadata host task) reads the registrations and writes nothing.
  athena_catalog_reader     = var.athena_mirror_prepared && var.openmetadata_prepared
  athena_catalog_reader_arn = "arn:aws:iam::${var.expected_account_id}:role/${format(local.platform_name, "job_openmetadata_task")}"
  athena_glue_read_actions  = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
}

resource "aws_glue_catalog_database" "athena_mirror" {
  for_each = var.athena_mirror_prepared ? local.athena_layers : {}

  name        = each.value.database
  description = "Read-only Glue registrations of every published ${each.key} table, all Public research data. Polaris is the catalog and the source of truth."
  tags        = local.project_tags
}

resource "aws_athena_workgroup" "athena_mirror" {
  count = var.athena_mirror_prepared ? 1 : 0

  name          = local.athena_workgroup_name
  description   = "Queries over the Glue mirror of published tables. A query that scans past the configured bytes is cancelled."
  force_destroy = true
  tags          = local.project_tags

  lifecycle {
    precondition {
      condition     = local.athena_mirror_config.workgroup.bytes_scanned_limit >= 10485760
      error_message = "Athena accepts a per-query limit of 10 MB or more."
    }
  }

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = local.athena_mirror_config.workgroup.bytes_scanned_limit

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${var.data_bucket_name}/${local.athena_mirror_config.workgroup.results_prefix}"

      # Athena names this encryption on every result it writes. The data bucket's policy denies a put that names any encryption but the data key, so once
      # the key ARN is set the results use it (data_key.tf); before that the results stay SSE-S3.
      encryption_configuration {
        encryption_option = var.data_bucket_kms_key_arn == null ? "SSE_S3" : "SSE_KMS"
        kms_key_arn       = var.data_bucket_kms_key_arn
      }
    }
  }
}

resource "aws_iam_role_policy" "athena_mirror_writer" {
  for_each = local.athena_writer_roles

  # One inline policy per layer on a role. A layer written by its own role keeps the name it always had; a dictionary layer, which its layer's writer role also
  # writes, gets its own name, so the policy that is already applied is not changed.
  name   = each.key == local.athena_writer_layer[each.key] ? "glue_mirror_registrations" : "glue_mirror_registrations_${each.key}"
  role   = each.value
  policy = local.athena_writer_policies[each.key]
}

# The owner's one way in. The role trusts the one user the owner names and carries the reader policy inline. The stack attaches nothing to a user or
# a group, and the policy names no principal.
resource "aws_iam_role" "athena_reader" {
  count = var.athena_mirror_prepared && var.athena_owner_user != "" ? 1 : 0

  name                 = format(local.platform_name, "athena_reader")
  permissions_boundary = lookup(local.project_role_boundary, format(local.platform_name, "athena_reader"), local.project_boundary_arn.role)
  description          = "Athena review of the mirror databases that config/lakehouse/athena_mirror.json configures, for the owner's user only."
  max_session_duration = 3600
  tags                 = local.project_tags
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { AWS = "arn:aws:iam::${var.expected_account_id}:user/${var.athena_owner_user}" }
    }]
  })
}

resource "aws_iam_role_policy" "athena_reader" {
  count = var.athena_mirror_prepared && var.athena_owner_user != "" ? 1 : 0

  name   = "mirror_review"
  role   = aws_iam_role.athena_reader[0].name
  policy = local.athena_reader_policy

  lifecycle {
    precondition {
      condition     = length(replace(replace(local.athena_reader_policy, " ", ""), "\n", "")) <= 10240
      error_message = "The reader policy is over the 10240 character limit of an inline role policy. Move the layer folders into a managed policy."
    }
  }
}

output "athena_mirror_contract" {
  description = "The Athena mirror: whether it is prepared, the database and workgroup names and the one reader role, which trusts only the owner user."
  value = {
    prepared            = var.athena_mirror_prepared
    databases           = { for layer, spec in local.athena_layers : layer => spec.database }
    workgroup           = local.athena_workgroup_name
    bytes_scanned_limit = local.athena_mirror_config.workgroup.bytes_scanned_limit
    reader_role_arn     = try(aws_iam_role.athena_reader[0].arn, null)
    writer_layers       = sort(keys(local.athena_layers))
    owner_user          = var.athena_owner_user
  }
}

resource "aws_iam_role_policy" "openmetadata_glue_read" {
  count = local.athena_catalog_reader ? 1 : 0

  name   = "glue_mirror_catalog_read"
  role   = aws_iam_role.openmetadata_task[0].name
  policy = templatefile("${path.module}/owner_policies/openmetadata_glue_read.json", { MIRROR_ARNS = jsonencode(local.athena_mirror_arns) })
}

# The private layer writers have no route to the public Glue API. This endpoint is the one way, restricted to the bronze, silver, gold and features writer roles
# and the four mirror actions on the mirror databases (the dictionary databases included), plus reads for the catalog task
# role on the mirror databases when the catalog is prepared. It follows the reviewed private endpoint switch.
resource "aws_security_group" "athena_glue_endpoint" {
  count = local.athena_glue_endpoint ? 1 : 0

  name        = format(local.platform_name, "athena_glue_endpoint")
  description = "Glue endpoint for the Athena mirror: HTTPS from the lakehouse job group only."
  vpc_id      = aws_vpc.platform.id
  tags        = merge(local.project_tags, { Name = format(local.platform_name, "athena_glue_endpoint") })
}

resource "aws_vpc_endpoint" "athena_glue" {
  count = local.athena_glue_endpoint ? 1 : 0

  vpc_id              = aws_vpc.platform.id
  service_name        = "com.amazonaws.${var.aws_region}.glue"
  vpc_endpoint_type   = "Interface"
  private_dns_enabled = true
  subnet_ids          = [aws_subnet.public[0].id]
  security_group_ids  = [aws_security_group.athena_glue_endpoint[0].id]
  tags                = merge(local.project_tags, { Name = format(local.platform_name, "athena_glue") })
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{
        Effect    = "Allow"
        Principal = { AWS = "*" }
        Action    = ["glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"]
        Resource  = local.athena_writer_mirror_arns
        Condition = { ArnEquals = { "aws:PrincipalArn" = local.athena_writer_arns } }
      }],
      [for reader in [local.athena_catalog_reader_arn] : {
        Effect    = "Allow"
        Principal = { AWS = "*" }
        Action    = local.athena_glue_read_actions
        Resource  = local.athena_mirror_arns
        Condition = { ArnEquals = { "aws:PrincipalArn" = reader } }
      } if local.athena_catalog_reader]
    )
  })
}

# The metadata host task runs on the host in bridge mode, so its Glue calls leave from the host. Private DNS sends them to this endpoint, which must accept
# the host while the persistent catalog is prepared. The host already sends HTTPS anywhere (network.tf host_https).
resource "aws_vpc_security_group_ingress_rule" "athena_glue_from_host" {
  count = local.athena_glue_endpoint && local.athena_catalog_reader && var.openmetadata_persistent_prepared ? 1 : 0

  security_group_id            = aws_security_group.athena_glue_endpoint[0].id
  description                  = "Glue HTTPS from the container host for the catalog ingestion"
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
  referenced_security_group_id = aws_security_group.host.id
}
