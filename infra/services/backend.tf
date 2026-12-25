# Remote state of the services stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/services/terraform.tfstate"
    workspace_key_prefix = "terraform_state/services/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
