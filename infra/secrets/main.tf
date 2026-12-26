# The secret metadata root. Project setup or host bootstrap code creates every project secret as a Parameter Store SecureString and is the only writer of its value
# (scripts/infrastructure/secret_store.py and the setup commands). This root brings each existing parameter under Terraform by a reviewed import, so Terraform owns
# its metadata (type, tier, key, tags) and never holds its value: the value is read by an ephemeral resource, passed through the write-only argument value_wo
# and appears in no state, plan or output. A name that does not exist yet fails the plan and creates nothing: run the setup that creates it first.
#
# The first apply imports and must be one direct apply with no saved plan (scripts/infrastructure/secret_metadata_apply.py): the provider reads an imported
# SecureString with its value, so a saved plan or a state left by a failed apply would hold it. The wrapper runs the apply against a private copy of the state,
# reads the whole state document, and publishes it only when it is complete and holds no value; a failed apply publishes nothing and leaves the published state
# as it was. The project user has no DeleteParameter grant, and prevent_destroy refuses a destroy: end this root with terraform state rm.
# Setup and host bootstrap own the values. Excluded on purpose: the pseudonym key versions (the bronze writer creates them), the launch hold and apply lock
# (operational state), the current code run and the shared Secrets Manager secrets.
provider "aws" {
  profile             = var.aws_profile
  region              = var.aws_region
  allowed_account_ids = [var.expected_account_id]

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
    }
  }
}

locals {
  secret_names = {
    postgres_password                  = var.postgres_password_name
    polaris_db_password                = var.polaris_db_password_name
    polaris_root_secret                = var.polaris_root_secret_name
    polaris_reader_client_id           = var.polaris_reader_client_id_name
    polaris_reader_client_secret       = var.polaris_reader_client_secret_name
    polaris_gold_client_id             = var.polaris_gold_client_id_name
    polaris_gold_client_secret         = var.polaris_gold_client_secret_name
    polaris_silver_client_id           = var.polaris_silver_client_id_name
    polaris_silver_client_secret       = var.polaris_silver_client_secret_name
    airflow_db_password                = var.airflow_db_password_name
    airflow_fernet_key                 = var.airflow_fernet_key_name
    airflow_jwt_secret                 = var.airflow_jwt_secret_name
    airflow_api_secret_key             = var.airflow_api_secret_key_name
    redis_password                     = var.redis_password_name
    mlflow_db_password                 = var.mlflow_db_password_name
    mlflow_admin_password              = var.mlflow_admin_password_name
    grafana_admin_password             = var.grafana_admin_password_name
    redis_exporter_password            = var.redis_exporter_password_name
    postgres_exporter_password         = var.postgres_exporter_password_name
    aws_polaris_serving_client_id      = var.aws_polaris_serving_client_id_name
    aws_polaris_serving_client_secret  = var.aws_polaris_serving_client_secret_name
    model_api_key_hashes               = var.model_api_key_hashes_name
    model_api_mlflow_user              = var.model_api_mlflow_user_name
    model_api_mlflow_credential        = var.model_api_mlflow_credential_name
    model_api_redis_password           = var.model_api_redis_password_name
    streamlit_model_api_key            = var.streamlit_model_api_key_name
    canary_replay_model_api_key        = var.canary_replay_model_api_key_name
    aws_polaris_reader_client_id       = var.aws_polaris_reader_client_id_name
    aws_polaris_reader_client_secret   = var.aws_polaris_reader_client_secret_name
    aws_polaris_e2e_client_id          = var.aws_polaris_e2e_client_id_name
    aws_polaris_e2e_client_secret      = var.aws_polaris_e2e_client_secret_name
    aws_polaris_bronze_client_id       = var.aws_polaris_bronze_client_id_name
    aws_polaris_bronze_client_secret   = var.aws_polaris_bronze_client_secret_name
    aws_polaris_silver_client_id       = var.aws_polaris_silver_client_id_name
    aws_polaris_silver_client_secret   = var.aws_polaris_silver_client_secret_name
    aws_polaris_gold_client_id         = var.aws_polaris_gold_client_id_name
    aws_polaris_gold_client_secret     = var.aws_polaris_gold_client_secret_name
    aws_polaris_features_client_id     = var.aws_polaris_features_client_id_name
    aws_polaris_features_client_secret = var.aws_polaris_features_client_secret_name
    airflow_admin                      = var.airflow_admin_secret_name
    openmetadata_admin_password        = var.openmetadata_admin_password_name
    openmetadata_db_password           = var.openmetadata_db_password_name
    mlflow_metadata_reader_password    = var.mlflow_metadata_reader_password_name
    openmetadata_bot_lineage           = var.openmetadata_lineage_token_name
    openmetadata_bot_ingestion         = var.openmetadata_ingestion_token_name
  }
}

module "secret_metadata" {
  source = "../modules/secret_metadata"

  secret_names        = local.secret_names
  project_name        = var.project_name
  aws_region          = var.aws_region
  expected_account_id = var.expected_account_id
  writes              = var.writes
}

import {
  for_each = local.secret_names

  to = module.secret_metadata.aws_ssm_parameter.secret[each.key]
  id = each.value
}
