# Remote state of the jobs stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.
terraform {
  backend "s3" {
    key                  = "terraform_state/jobs/terraform.tfstate"
    workspace_key_prefix = "terraform_state/jobs/workspaces"
    use_lockfile         = true
    encrypt              = true
  }
}
