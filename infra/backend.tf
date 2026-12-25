# Remote state of the storage stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/storage/terraform.tfstate"
    workspace_key_prefix = "terraform_state/storage/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
