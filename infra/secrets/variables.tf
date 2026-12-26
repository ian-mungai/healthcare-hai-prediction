variable "aws_profile" {
  description = "Only the project deployment profile may run this root; IAM administration is a separate root."
  type        = string
  nullable    = false

  validation {
    condition     = var.aws_profile == "${var.project_name}_${var.environment}" && length(var.aws_profile) <= 64
    error_message = "AWS_PROFILE must be PROJECT_NAME, an underscore and ENVIRONMENT, and a valid IAM username; use iam/ for permission updates."
  }
}

variable "environment" {
  description = "Deployment environment; also the suffix of the project profile and its IAM user."
  type        = string
  nullable    = false

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "ENVIRONMENT must be dev or prod."
  }
}

variable "project_name" {
  description = "Underscore project identifier supplied from .env."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,79}$", var.project_name))
    error_message = "Use a lowercase project name containing letters, digits and underscores."
  }
}

variable "aws_region" {
  description = "User-selected AWS region; the parameters are in the same region as the platform."
  type        = string

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.aws_region))
    error_message = "Supply an AWS region code such as eu-west-1, without surrounding whitespace."
  }
}

variable "expected_account_id" {
  description = "Account verified through the project profile before planning or applying."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "Supply the verified 12-digit AWS account ID."
  }
}

variable "writes" {
  description = "KMS key and value_wo_version of each secret, by the keys of local.secret_names, as scripts/infrastructure/secret_metadata_apply.py chooses them. Empty: every secret is taken over on the AWS managed key of Parameter Store."
  type        = map(object({ key_id = string, value_wo_version = number }))
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for write in var.writes : write.key_id == "alias/aws/ssm" || can(regex("^arn:aws:kms:${var.aws_region}:${var.expected_account_id}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", write.key_id))])
    error_message = "Use alias/aws/ssm or the ARN of a key in the project account and region, as arn:aws:kms:REGION:ACCOUNT:key/KEY_ID."
  }
}

variable "postgres_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/postgres_password"
  nullable    = false
}

variable "polaris_db_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_db_password"
  nullable    = false
}

variable "polaris_root_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_root_secret"
  nullable    = false
}

variable "polaris_reader_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_reader_client_id"
  nullable    = false
}

variable "polaris_reader_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_reader_client_secret"
  nullable    = false
}

variable "polaris_gold_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_gold_client_id"
  nullable    = false
}

variable "polaris_gold_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_gold_client_secret"
  nullable    = false
}

variable "polaris_silver_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_silver_client_id"
  nullable    = false
}

variable "polaris_silver_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/polaris_silver_client_secret"
  nullable    = false
}

variable "airflow_db_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_db_password"
  nullable    = false
}

variable "airflow_fernet_key_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_fernet_key"
  nullable    = false
}

variable "airflow_jwt_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_jwt_secret"
  nullable    = false
}

variable "airflow_api_secret_key_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_api_secret_key"
  nullable    = false
}

variable "redis_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/redis_password"
  nullable    = false
}

variable "mlflow_db_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/mlflow_db_password"
  nullable    = false
}

variable "mlflow_admin_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/mlflow_admin_password"
  nullable    = false
}

variable "grafana_admin_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/grafana_admin_password"
  nullable    = false
}

variable "redis_exporter_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/redis_exporter_password"
  nullable    = false
}

variable "postgres_exporter_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/postgres_exporter_password"
  nullable    = false
}

variable "aws_polaris_serving_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_serving_client_id"
  nullable    = false
}

variable "aws_polaris_serving_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_serving_client_secret"
  nullable    = false
}

variable "model_api_key_hashes_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_key_hashes"
  nullable    = false
}

variable "model_api_mlflow_user_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_mlflow_user"
  nullable    = false
}

variable "model_api_mlflow_credential_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_mlflow_credential"
  nullable    = false
}

variable "model_api_redis_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/model_api_redis_password"
  nullable    = false
}

variable "streamlit_model_api_key_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/streamlit_model_api_key"
  nullable    = false
}

variable "canary_replay_model_api_key_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/canary_replay_model_api_key"
  nullable    = false
}

variable "aws_polaris_reader_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_reader_client_id"
  nullable    = false
}

variable "aws_polaris_reader_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_reader_client_secret"
  nullable    = false
}

variable "aws_polaris_e2e_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_e2e_client_id"
  nullable    = false
}

variable "aws_polaris_e2e_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_e2e_client_secret"
  nullable    = false
}

variable "aws_polaris_bronze_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_bronze_client_id"
  nullable    = false
}

variable "aws_polaris_bronze_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_bronze_client_secret"
  nullable    = false
}

variable "aws_polaris_silver_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_silver_client_id"
  nullable    = false
}

variable "aws_polaris_silver_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_silver_client_secret"
  nullable    = false
}

variable "aws_polaris_gold_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_gold_client_id"
  nullable    = false
}

variable "aws_polaris_gold_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_gold_client_secret"
  nullable    = false
}

variable "aws_polaris_features_client_id_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_features_client_id"
  nullable    = false
}

variable "aws_polaris_features_client_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/aws_polaris_features_client_secret"
  nullable    = false
}

variable "airflow_admin_secret_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/airflow_admin"
  nullable    = false
}

variable "openmetadata_admin_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/openmetadata_admin_password"
  nullable    = false
}

variable "openmetadata_db_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/openmetadata_db_password"
  nullable    = false
}

variable "mlflow_metadata_reader_password_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/mlflow_metadata_reader_password"
  nullable    = false
}

variable "openmetadata_lineage_token_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/openmetadata_bot_lineage"
  nullable    = false
}

variable "openmetadata_ingestion_token_name" {
  description = "Parameter Store name of one project secret; Terraform owns the metadata of the parameter and never its value."
  type        = string
  default     = "/healthcare_hai_prediction/openmetadata_bot_ingestion"
  nullable    = false
}
