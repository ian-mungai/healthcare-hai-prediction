---
title: Remove the project
description: What a person can turn off and remove of a setup of this project, in AWS and in GitHub.
last_updated: 2026-12-31
---

# Remove the project

This document is for a person who built a setup with [Set up the project](bootstrap.md). The marks and the names before each step are those of [How to read the steps](bootstrap.md#how-to-read-the-steps).

This version has commands that turn the host off, remove the alert subscriptions and remove the GitHub part. It has no command that removes the servers, the stored files, the data key or the roles. Do not remove them by hand in the AWS console: the Terraform state then names resources that are gone. A `terraform destroy` stops at the protected resources and leaves a part behind.

## Contents

- [Turn the host off](#turn-the-host-off)
- [Remove the alert subscriptions](#remove-the-alert-subscriptions)
- [Remove the GitHub part](#remove-the-github-part)

## Turn the host off

**Project:** stop the host. The stop saves the databases, so a later start brings them back:

```sh
bash scripts/host.sh stop
```

The host then bills nothing. The volumes, their snapshots, the public IP address, the stored files, the data key and the image registries still bill.

## Remove the alert subscriptions

**Project:** run these scripts one after the other. Each prints status words. Leave them out when `ALERT_EMAIL` is empty:

```sh
bash scripts/infrastructure/owner/alert_email_teardown_1_state.sh
```

```sh
bash scripts/infrastructure/owner/alert_email_teardown_2_plan.sh
```

```sh
bash scripts/infrastructure/owner/alert_email_teardown_3_apply.sh
```

```sh
bash scripts/infrastructure/owner/alert_email_teardown_4_subscriptions.sh
```

## Remove the GitHub part

Leave this out when you did not set up the GitHub side. You need `gh`, signed in as an administrator of your copy. The `origin` remote must name the repository of `GITHUB_REPOSITORY`.

1. **You:** delete the secret that you set by hand:

   ```sh
   gh secret delete AWS_ROLE_CODE_STAGING --env code-staging --repo <OWNER>/<NAME>
   ```

2. **You:** remove what the setup script created. The command lists the variables `OIDC_DELIVERY_ENABLED`, `CODE_RUN_PARAMETER` and `AWS_REGION` and the environment `code-staging`, then asks for the full repository name:

   ```sh
   .venv/bin/python -m scripts.infrastructure.github_code_staging_bootstrap --remove
   ```

   Each part reads `removed` or `absent`. If anything was removed, the last line is `read back: every part is gone`. If the environment `holds` something, nothing was changed. When you do not need the named part, delete it yourself and run the command again.
3. **You:** delete the environments that you created by hand, with their secrets. `<ENVIRONMENT_NAME>` is `ci-image-checks`, `image-push` or `model-api-deploy`:

   ```sh
   gh api -X DELETE repos/<OWNER>/<NAME>/environments/<ENVIRONMENT_NAME>
   ```

4. **You:** delete the variable of the Docker read token:

   ```sh
   gh variable delete DHI_TOKEN_SECRET_NAME --repo <OWNER>/<NAME>
   ```
