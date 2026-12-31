variable "admin_profile" {
  description = "Administrator profile of a bootstrap apply, never stored as the project profile. Empty (the default) runs the stack as the project profile, the project's administrator inside the permissions boundary."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = var.admin_profile == "" || (length(trimspace(var.admin_profile)) > 0 && var.admin_profile != var.aws_profile)
    error_message = "Name an administrator profile that is not the project profile, or leave admin_profile empty to run as the project profile."
  }
}

variable "aws_region" {
  description = "Approved region for project storage."
  type        = string

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.aws_region)) && length(var.aws_region) <= 14
    error_message = "Supply an AWS region code of at most 14 characters, such as eu-west-1, without surrounding whitespace. The delivery boundary size check is set for that length."
  }
}

variable "expected_account_id" {
  description = "Verified account in which the existing project IAM user resides."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "Supply the verified 12-digit AWS account ID."
  }
}

variable "data_bucket_name" {
  description = "The exact bucket the policies may manage."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.data_bucket_name))
    error_message = "Use a 3-63 character bucket name containing lowercase letters, digits and hyphens."
  }
}

variable "project_name" {
  description = "Underscore project identifier from .env; it prefixes every resource name and is the value of the Project tag."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,36}$", var.project_name))
    error_message = "Use a lowercase project name of 3 to 37 characters containing letters, digits and underscores. The longest role name, <project>_job_openmetadata_task_prod, must fit the 64 characters of an IAM role name, and the delivery boundary size check is set for that length."
  }
}

variable "aws_profile" {
  description = "Project profile and same-named existing IAM user from AWS_PROFILE; no separate deployment identity."
  type        = string
  nullable    = false

  validation {
    condition     = var.aws_profile == "${var.project_name}_${var.environment}" && length(var.aws_profile) <= 64
    error_message = "AWS_PROFILE must be PROJECT_NAME, an underscore and ENVIRONMENT, and a valid IAM username."
  }
}

locals {
  # The environments the stack supports. scripts/infrastructure/role_boundary_matrix.py plans every case of config/iam/activation_cases.json in each one.
  supported_environments = ["dev", "prod"]
  # The longest name of a shared secret (the four API keys and the Docker read token). The delivery boundary and the project user's Secrets Manager policy repeat each name,
  # and a managed policy holds 6,144 characters: at the longest region, account, project and bucket names the delivery boundary is 5,883 characters with names of 9
  # characters and grows by 5 for each more, so 60 keeps it at 6,138. The test run "the_delivery_boundary_fits_at_the_longest_shared_secret_names" and
  # tests/test_iam_policy_scripts.py check the size at this limit, so a higher limit that does not fit is refused.
  shared_secret_name_max = 60
}

variable "environment" {
  description = "Deployment environment; also the suffix of the project profile and its IAM user."
  type        = string
  nullable    = false

  validation {
    condition     = contains(local.supported_environments, var.environment)
    error_message = "ENVIRONMENT must be dev or prod."
  }
}

variable "glue_name_format" {
  description = "Form of the names of the Glue databases and the Athena workgroup, which exist once in an account and region: the short name of config/lakehouse/athena_mirror.json takes the place of %s. The .env renderer supplies it, except for a set that keeps the short names (GLUE_SHORT_NAMES in .env)."
  type        = string
  default     = "%s"
  nullable    = false

  validation {
    condition     = contains(["%s", "${var.project_name}_%s_${var.environment}"], var.glue_name_format)
    error_message = "Use <project>_%s_<environment>, or %s alone for a set that keeps the short names."
  }
}

variable "census_secret_name" {
  description = "Secrets Manager name of the Census API key; the project may read it."
  type        = string
  default     = "census_api_key"

  validation {
    condition     = can(regex("^[A-Za-z0-9/_+=.@-]+$", var.census_secret_name)) && length(var.census_secret_name) <= local.shared_secret_name_max
    error_message = "Use 1-60 characters from letters, digits and /_+=.@-; wildcards are not allowed. 60 is the longest name for which every policy and boundary that repeats the name fits in 6,144 characters."
  }
}

variable "bls_secret_name" {
  description = "Secrets Manager name of the BLS API key; the project may read it."
  type        = string
  default     = "bls_api_key"

  validation {
    condition     = can(regex("^[A-Za-z0-9/_+=.@-]+$", var.bls_secret_name)) && length(var.bls_secret_name) <= local.shared_secret_name_max
    error_message = "Use 1-60 characters from letters, digits and /_+=.@-; wildcards are not allowed. 60 is the longest name for which every policy and boundary that repeats the name fits in 6,144 characters."
  }
}

variable "hud_secret_name" {
  description = "Secrets Manager name of the HUD USPS crosswalk token; the project may read it."
  type        = string
  default     = "hud_api_key"

  validation {
    condition     = can(regex("^[A-Za-z0-9/_+=.@-]+$", var.hud_secret_name)) && length(var.hud_secret_name) <= local.shared_secret_name_max
    error_message = "Use 1-60 characters from letters, digits and /_+=.@-; wildcards are not allowed. 60 is the longest name for which every policy and boundary that repeats the name fits in 6,144 characters."
  }
}

variable "jev_secret_name" {
  description = "Secrets Manager name of the TypeSafe Jev API key; the project may read it."
  type        = string
  default     = "jev_api_key"

  validation {
    condition     = can(regex("^[A-Za-z0-9/_+=.@-]+$", var.jev_secret_name)) && length(var.jev_secret_name) <= local.shared_secret_name_max
    error_message = "Use 1-60 characters from letters, digits and /_+=.@-; wildcards are not allowed. 60 is the longest name for which every policy and boundary that repeats the name fits in 6,144 characters."
  }
}

variable "dhi_token_secret_name" {
  description = "Secrets Manager name of the Docker Hardened Images read token, a shared secret that the owner creates by hand; the image push role and the project user may read it."
  type        = string
  default     = "dhi_token"

  validation {
    condition     = can(regex("^[A-Za-z0-9/_+=.@-]+$", var.dhi_token_secret_name)) && length(var.dhi_token_secret_name) <= local.shared_secret_name_max
    error_message = "Use 1-60 characters from letters, digits and /_+=.@-; wildcards are not allowed. 60 is the longest name for which every policy and boundary that repeats the name fits in 6,144 characters."
  }
}

variable "airflow_admin_secret_name" {
  description = "Parameter Store SecureString name of the Airflow administrator password; the project user may create, read and tag it."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_admin"

  validation {
    condition     = length(var.airflow_admin_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.airflow_admin_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.airflow_admin_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "postgres_password_name" {
  description = "Parameter Store SecureString name of the local catalog database password; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/postgres_password"

  validation {
    condition     = length(var.postgres_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.postgres_password_name)) && !can(regex("^/(?i:aws|ssm)", var.postgres_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_db_password_name" {
  description = "Parameter Store SecureString name of the database password of the Polaris service account; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_db_password"

  validation {
    condition     = length(var.polaris_db_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_db_password_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_db_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_root_secret_name" {
  description = "Parameter Store SecureString name of the catalog root client secret; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_root_secret"

  validation {
    condition     = length(var.polaris_root_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_root_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_root_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_reader_client_id_name" {
  description = "Parameter Store SecureString name of the read-only catalog principal's client ID; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_reader_client_id"

  validation {
    condition     = length(var.polaris_reader_client_id_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_reader_client_id_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_reader_client_id_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_reader_client_secret_name" {
  description = "Parameter Store SecureString name of the read-only catalog principal's client secret; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_reader_client_secret"

  validation {
    condition     = length(var.polaris_reader_client_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_reader_client_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_reader_client_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_gold_client_id_name" {
  description = "Parameter Store SecureString name of the gold writer principal's client ID; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_gold_client_id"

  validation {
    condition     = length(var.polaris_gold_client_id_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_gold_client_id_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_gold_client_id_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_gold_client_secret_name" {
  description = "Parameter Store SecureString name of the gold writer principal's client secret; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_gold_client_secret"

  validation {
    condition     = length(var.polaris_gold_client_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_gold_client_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_gold_client_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_silver_client_id_name" {
  description = "Parameter Store SecureString name of the silver writer principal's client ID; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_silver_client_id"

  validation {
    condition     = length(var.polaris_silver_client_id_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_silver_client_id_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_silver_client_id_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "polaris_silver_client_secret_name" {
  description = "Parameter Store SecureString name of the silver writer principal's client secret; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_silver_client_secret"

  validation {
    condition     = length(var.polaris_silver_client_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.polaris_silver_client_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.polaris_silver_client_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "airflow_db_password_name" {
  description = "Parameter Store SecureString name of the Airflow metadata database password; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_db_password"

  validation {
    condition     = length(var.airflow_db_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.airflow_db_password_name)) && !can(regex("^/(?i:aws|ssm)", var.airflow_db_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "airflow_fernet_key_name" {
  description = "Parameter Store SecureString name of the Airflow Fernet key; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_fernet_key"

  validation {
    condition     = length(var.airflow_fernet_key_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.airflow_fernet_key_name)) && !can(regex("^/(?i:aws|ssm)", var.airflow_fernet_key_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "airflow_jwt_secret_name" {
  description = "Parameter Store SecureString name of the Airflow JSON Web Token secret; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_jwt_secret"

  validation {
    condition     = length(var.airflow_jwt_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.airflow_jwt_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.airflow_jwt_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "airflow_api_secret_key_name" {
  description = "Parameter Store SecureString name of the Airflow API server secret key; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_api_secret_key"

  validation {
    condition     = length(var.airflow_api_secret_key_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.airflow_api_secret_key_name)) && !can(regex("^/(?i:aws|ssm)", var.airflow_api_secret_key_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "redis_password_name" {
  description = "Parameter Store SecureString name of the Redis password; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/redis_password"

  validation {
    condition     = length(var.redis_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.redis_password_name)) && !can(regex("^/(?i:aws|ssm)", var.redis_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "mlflow_db_password_name" {
  description = "Parameter Store SecureString name of the MLflow database password; the project may read, create and put it."
  type        = string
  default     = "/healthcare_hai_prediction/mlflow_db_password"

  validation {
    condition     = length(var.mlflow_db_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.mlflow_db_password_name)) && !can(regex("^/(?i:aws|ssm)", var.mlflow_db_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "mlflow_admin_password_name" {
  description = "Parameter Store SecureString name of the MLflow administrator password; the project may read, create and put it. The training jobs and the owner log in to MLflow with it."
  type        = string
  default     = "/healthcare_hai_prediction/mlflow_admin_password"

  validation {
    condition     = length(var.mlflow_admin_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.mlflow_admin_password_name)) && !can(regex("^/(?i:aws|ssm)", var.mlflow_admin_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "grafana_admin_password_name" {
  description = "Parameter Store SecureString name of the Grafana administrator password; the project may read, create and put it, and the task execution role injects it into the Grafana container."
  type        = string
  default     = "/healthcare_hai_prediction/grafana_admin_password"

  validation {
    condition     = length(var.grafana_admin_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.grafana_admin_password_name)) && !can(regex("^/(?i:aws|ssm)", var.grafana_admin_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "redis_exporter_password_name" {
  description = "Parameter Store SecureString name of the password of the Redis exporter, which logs in as the Redis user exporter; the project may read, create and put it, and the task execution role injects it into the Redis or Postgres task and the exporter container while monitoring is on."
  type        = string
  default     = "/healthcare_hai_prediction/redis_exporter_password"

  validation {
    condition     = length(var.redis_exporter_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.redis_exporter_password_name)) && !can(regex("^/(?i:aws|ssm)", var.redis_exporter_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "postgres_exporter_password_name" {
  description = "Parameter Store SecureString name of the password of the Postgres exporter, which logs in as the Postgres role postgres_exporter; the project may read, create and put it, and the task execution role injects it into the Redis or Postgres task and the exporter container while monitoring is on."
  type        = string
  default     = "/healthcare_hai_prediction/postgres_exporter_password"

  validation {
    condition     = length(var.postgres_exporter_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.postgres_exporter_password_name)) && !can(regex("^/(?i:aws|ssm)", var.postgres_exporter_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "aws_polaris_serving_client_id_name" {
  description = "Name of the AWS serving writer client ID parameter, which the model API appends predictions with. The owner issues its value through the catalog setup."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_serving_client_id"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_serving_client_id_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_serving_client_id$", var.aws_polaris_serving_client_id_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_serving_client_id_name))
    )
    error_message = "Use the dedicated aws_polaris_serving_client_id parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_serving_client_secret_name" {
  description = "Name of the AWS serving writer client secret parameter, which the model API appends predictions with. The owner issues its value through the catalog setup."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_serving_client_secret"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_serving_client_secret_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_serving_client_secret$", var.aws_polaris_serving_client_secret_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_serving_client_secret_name))
    )
    error_message = "Use the dedicated aws_polaris_serving_client_secret parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "model_api_key_hashes_name" {
  description = "Parameter Store SecureString name of the JSON object that maps each model API key identifier to the SHA-256 hash of its key. The project may read, create and put it, and the task execution role injects it into the model API while model_api_prepared is true."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_key_hashes"

  validation {
    condition     = length(var.model_api_key_hashes_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.model_api_key_hashes_name)) && !can(regex("^/(?i:aws|ssm)", var.model_api_key_hashes_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "model_api_mlflow_user_name" {
  description = "Parameter Store SecureString name of the MLflow user the model API loads models with. The project may read, create and put it, and the task execution role injects it into the model API while model_api_prepared is true."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_mlflow_user"

  validation {
    condition     = length(var.model_api_mlflow_user_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.model_api_mlflow_user_name)) && !can(regex("^/(?i:aws|ssm)", var.model_api_mlflow_user_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "model_api_mlflow_credential_name" {
  description = "Parameter Store SecureString name of the credential of the MLflow user the model API loads models with. The project may read, create and put it, and the task execution role injects it into the model API while model_api_prepared is true."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_mlflow_credential"

  validation {
    condition     = length(var.model_api_mlflow_credential_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.model_api_mlflow_credential_name)) && !can(regex("^/(?i:aws|ssm)", var.model_api_mlflow_credential_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "model_api_redis_password_name" {
  description = "Parameter Store SecureString name of the password of the read-only Redis user the model API reads the Feast online store with (D18). The Redis task creates the user from it. The project may read, create and put it, the shared execution role injects it into the Redis task and the serving execution role into the model API while model_api_prepared is true. The shared Redis password stays with the control plane."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_redis_password"

  validation {
    condition     = length(var.model_api_redis_password_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.model_api_redis_password_name)) && !can(regex("^/(?i:aws|ssm)", var.model_api_redis_password_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }

  validation {
    condition     = var.model_api_redis_password_name != var.redis_password_name
    error_message = "The model API's Redis user has a password of its own: the shared Redis password stays with the control plane."
  }
}

variable "streamlit_model_api_key_name" {
  description = "Parameter Store SecureString name of the API key the page presents to the model API. The project may read, create and put it, and the task execution role injects it into the page while model_api_prepared is true."
  type        = string
  default     = "/healthcare_hai_prediction/streamlit_model_api_key"

  validation {
    condition     = length(var.streamlit_model_api_key_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.streamlit_model_api_key_name)) && !can(regex("^/(?i:aws|ssm)", var.streamlit_model_api_key_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "canary_replay_model_api_key_name" {
  description = "Parameter Store SecureString name of the API key the canary phase of the promote job presents to the model API. The project may read, create and put it, and the job execution role injects it into the promote task only."
  type        = string
  default     = "/healthcare_hai_prediction/canary_replay_model_api_key"

  validation {
    condition     = length(var.canary_replay_model_api_key_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.canary_replay_model_api_key_name)) && !can(regex("^/(?i:aws|ssm)", var.canary_replay_model_api_key_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "lakehouse_reader_role_name" {
  description = "IAM role name of the lakehouse reader; only the project user may assume it, and the launcher asks for a short session of it for a read job."
  type        = string
  default     = "healthcare_hai_prediction_lakehouse_reader"

  validation {
    condition     = can(regex("^[A-Za-z0-9+=,.@_-]{1,64}$", var.lakehouse_reader_role_name))
    error_message = "Use 1-64 characters from letters, digits and +=,.@_-."
  }
}

variable "lakehouse_writer_role_name" {
  description = "IAM role name of the lakehouse writer; only the project user may assume it, and the launcher asks for a short session of it for a write job."
  type        = string
  default     = "healthcare_hai_prediction_lakehouse_writer"

  validation {
    condition     = can(regex("^[A-Za-z0-9+=,.@_-]{1,64}$", var.lakehouse_writer_role_name))
    error_message = "Use 1-64 characters from letters, digits and +=,.@_-."
  }
}

variable "lakehouse_session_max_seconds" {
  description = "Longest session either lakehouse role can give, in seconds. It must exceed the longest pipeline job deadline (3600 seconds) plus the launcher's margin."
  type        = number
  default     = 7200

  validation {
    condition     = var.lakehouse_session_max_seconds >= 3600 && var.lakehouse_session_max_seconds <= 43200 && var.lakehouse_session_max_seconds == floor(var.lakehouse_session_max_seconds)
    error_message = "Use a whole number of seconds from 3600 to 43200, the range IAM accepts."
  }
}

variable "owner_ip_cidrs" {
  description = "The owner's public IPv4 addresses, each as a /32; the only sources the host accepts. Empty keeps the host closed."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for cidr in var.owner_ip_cidrs : can(cidrhost(cidr, 0)) && endswith(cidr, "/32") && !strcontains(cidr, ":")])
    error_message = "Each owner address must be a single IPv4 address written as a /32."
  }
}

variable "host_ingress_ports" {
  description = "TCP ports the host opens to the owner addresses."
  type        = list(number)
  default     = []

  validation {
    condition     = alltrue([for port in var.host_ingress_ports : port >= 1 && port <= 65535 && floor(port) == port])
    error_message = "Each port must be a whole number from 1 to 65535."
  }
}

variable "budget_limit_usd" {
  description = "Quarterly amount for the resources that carry the Project tag; the owner tracks it and the alerts only inform."
  type        = number
  default     = 150

  validation {
    condition     = var.budget_limit_usd > 0 && var.budget_limit_usd <= 1000
    error_message = "Use a budget from 1 to 1000 US dollars."
  }
}

variable "budget_alert_percentages" {
  description = "Actual-spend percentages of the budget that send an alert to the budget topic."
  type        = set(number)
  default     = [50, 80]

  validation {
    condition     = length(var.budget_alert_percentages) > 0 && alltrue([for value in var.budget_alert_percentages : value > 0 && value <= 100])
    error_message = "Alert percentages must be above 0 and at most 100."
  }
}

variable "aws_polaris_reader_client_id_name" {
  description = "Name of the AWS catalog reader client ID parameter. No parameter value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_reader_client_id"
  nullable    = false

  validation {
    condition     = length(var.aws_polaris_reader_client_id_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.aws_polaris_reader_client_id_name)) && !can(regex("^/(?i:aws|ssm)", var.aws_polaris_reader_client_id_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "aws_polaris_reader_client_secret_name" {
  description = "Name of the AWS catalog reader client secret parameter. No parameter value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_reader_client_secret"
  nullable    = false

  validation {
    condition     = length(var.aws_polaris_reader_client_secret_name) <= 512 && can(regex("^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$", var.aws_polaris_reader_client_secret_name)) && !can(regex("^/(?i:aws|ssm)", var.aws_polaris_reader_client_secret_name))
    error_message = "Use a parameter path of at most 512 characters that starts with a slash and has up to 15 parts of letters, digits and underscores; dashes, wildcards, spaces and the prefixes aws and ssm are not allowed."
  }
}

variable "aws_polaris_e2e_client_id_name" {
  description = "Name of the dedicated AWS qualification client ID parameter. The owner issues its value outside Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_e2e_client_id"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_e2e_client_id_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_e2e_client_id$", var.aws_polaris_e2e_client_id_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_e2e_client_id_name))
    )
    error_message = "Use the dedicated aws_polaris_e2e_client_id parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_e2e_client_secret_name" {
  description = "Name of the dedicated AWS qualification client secret parameter. No secret value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_e2e_client_secret"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_e2e_client_secret_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_e2e_client_secret$", var.aws_polaris_e2e_client_secret_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_e2e_client_secret_name))
    )
    error_message = "Use the dedicated aws_polaris_e2e_client_secret parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_bronze_client_id_name" {
  description = "Name of the bronze writer client ID parameter. The owner issues its value outside Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_bronze_client_id"
  nullable    = false

  validation {
    condition     = can(regex("^/[A-Za-z0-9_]+(/[A-Za-z0-9_]+)*/aws_polaris_bronze_client_id$", var.aws_polaris_bronze_client_id_name))
    error_message = "Use the dedicated aws_polaris_bronze_client_id parameter name."
  }
}

variable "aws_polaris_bronze_client_secret_name" {
  description = "Name of the bronze writer client secret parameter. No secret value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_bronze_client_secret"
  nullable    = false

  validation {
    condition     = can(regex("^/[A-Za-z0-9_]+(/[A-Za-z0-9_]+)*/aws_polaris_bronze_client_secret$", var.aws_polaris_bronze_client_secret_name))
    error_message = "Use the dedicated aws_polaris_bronze_client_secret parameter name."
  }
}

variable "aws_polaris_silver_client_id_name" {
  description = "Name of the AWS silver writer client ID parameter, separate from the Mac polaris_silver_* pair. The owner issues its value through the catalog setup."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_silver_client_id"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_silver_client_id_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_silver_client_id$", var.aws_polaris_silver_client_id_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_silver_client_id_name))
    )
    error_message = "Use the dedicated aws_polaris_silver_client_id parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_silver_client_secret_name" {
  description = "Name of the AWS silver writer client secret parameter, separate from the Mac polaris_silver_* pair. No secret value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_silver_client_secret"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_silver_client_secret_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_silver_client_secret$", var.aws_polaris_silver_client_secret_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_silver_client_secret_name))
    )
    error_message = "Use the dedicated aws_polaris_silver_client_secret parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_gold_client_id_name" {
  description = "Name of the AWS gold writer client ID parameter, separate from the Mac polaris_gold_* pair. The owner issues its value through the catalog setup."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_gold_client_id"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_gold_client_id_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_gold_client_id$", var.aws_polaris_gold_client_id_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_gold_client_id_name))
    )
    error_message = "Use the dedicated aws_polaris_gold_client_id parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "aws_polaris_gold_client_secret_name" {
  description = "Name of the AWS gold writer client secret parameter, separate from the Mac polaris_gold_* pair. No secret value enters Terraform."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_gold_client_secret"
  nullable    = false

  validation {
    condition = (
      length(var.aws_polaris_gold_client_secret_name) <= 512 &&
      can(regex("^/(?:[A-Za-z0-9_]+/){0,14}aws_polaris_gold_client_secret$", var.aws_polaris_gold_client_secret_name)) &&
      !can(regex("^/(?i:aws|ssm)", var.aws_polaris_gold_client_secret_name))
    )
    error_message = "Use the dedicated aws_polaris_gold_client_secret parameter path with at most 15 underscore-compatible parts and 512 characters."
  }
}

variable "monitoring_enabled" {
  description = "Prepare the monitoring permissions: the task execution role may inject the Grafana administrator password and the managed parameter inventory names it. Keep false until monitoring is enabled in the platform and services stacks. While false the IAM stack carries no monitoring permission."
  type        = bool
  default     = false
  nullable    = false
}

variable "data_key_services" {
  description = "Select the host root volume and budget topic only after the service key policy is recorded."
  type        = set(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for service in var.data_key_services : contains(["host_root", "budget_alerts"], service)])
    error_message = "Select only supported services for the data key."
  }
}
