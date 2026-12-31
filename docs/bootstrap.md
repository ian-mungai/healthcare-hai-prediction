---
title: Set up the project
description: The steps of a person with a clone of this repository and an AWS account, up to the first pipeline run.
last_updated: 2026-12-31
---

# Set up the project

This document is for a person who builds their own copy of the project in an AWS account. You need nothing from the authors: only a clone, your own accounts and your own keys. [Remove the project](teardown.md) says what this version can remove again.

## Contents

- [What you need](#what-you-need)
- [How to read the steps](#how-to-read-the-steps)
- [An account that you use already](#an-account-that-you-use-already)
- [Part 1: your computer](#part-1-your-computer)
- [Part 2: the AWS account](#part-2-the-aws-account)
- [Part 3: the state, the key and the roles](#part-3-the-state-the-key-and-the-roles)
- [Part 4: secrets, images and stacks](#part-4-secrets-images-and-stacks)
- [Part 5: the first start](#part-5-the-first-start)
- [Part 6: the pipeline](#part-6-the-pipeline)
- [When a step stops](#when-a-step-stops)

## What you need

1. A computer with the prerequisites of the [README](../README.md#install). Terraform must be a 1.16 release from 1.16.1 on. Package managers can hold a newer one, which the project refuses. HashiCorp keeps every release at [releases.hashicorp.com](https://releases.hashicorp.com/terraform/).
2. An AWS account and its 12-digit ID. A new account and one that you use already both work. When yours holds a set of this project or a GitHub sign-in provider, read [An account that you use already](#an-account-that-you-use-already) first.
3. A GitHub account and your own copy of this repository. Your copy is the `origin` remote of your checkout.
4. A Docker ID with a read-only access token for the hardened base images of `dhi.io`.
5. API keys of the Bureau of Labor Statistics (BLS), the Census Bureau and the U.S. Department of Housing and Urban Development (HUD). They are free. A Jev key is optional.
6. A budget. The host bills while it is on. The volumes, their snapshots, the public IP address, the stored files, the data key and the image registries bill until you remove them. The stack creates a budget of 150 US dollars for each quarter, which sends alerts and stops nothing.

## How to read the steps

Each step names who runs it:

- **You:** in a browser or in a shell without AWS.
- **Administrator:** a command with `<ADMIN>`, the AWS profile of an administrator of the account.
- **Project:** a command with the project profile of `.env`. The commands read it from there.

Run every command from the root of your checkout. `<PLAN>` is an absolute path for a saved plan outside the repository. Read each plan before you apply it. When you see something else than the step says, stop there and read [When a step stops](#when-a-step-stops).

## An account that you use already

Skip this section for a new account.

One account and Region can hold more than one set of this project. Each set has its own checkout, `.env`, bucket and GitHub repository. Neither set reads or changes a part of the other.

1. **You:** in part 1, give this set its own values for `PROJECT_NAME`, `S3_BUCKET`, `AWS_PROFILE` and the five secret names of `.env`. The [README](../README.md#install) says which project names fit together. Leave `GLUE_SHORT_NAMES` at `false`.
2. **Administrator:** look for a GitHub sign-in provider:

   ```sh
   aws iam list-open-id-connect-providers --profile <ADMIN>
   ```

   When the list holds a name that ends in `oidc-provider/token.actions.githubusercontent.com`, write that name in `.env` as `GITHUB_OIDC_PROVIDER_ARN`. The provider must accept the audience `sts.amazonaws.com`. Otherwise leave the setting empty, so this set makes the provider. If you miss this step, the plan of the roles is refused before anything changes and names the setting.
3. **Administrator:** check the quotas of the Region. Each set makes one virtual private cloud (VPC), one internet gateway and one Elastic IP address. The usual limit of each is 5. Each host needs 4 vCPUs, so two hosts that run at the same time need 8.

The network of every set uses the address range `10.40.0.0/16`. Do not connect the networks of two sets.

The set that made the GitHub sign-in provider keeps it for all sets of the account. When that provider is gone, the workflows of the other sets cannot sign in.

## Part 1: your computer

1. **You:** run `git lfs install`, then clone your copy.
2. **You:** install everything with `bash scripts/install.sh`. A second run changes nothing.
3. **You:** fill `.env`. The [README](../README.md#install) explains each setting. Choose `PROJECT_NAME` and `S3_BUCKET` now, because every AWS name comes from them and a later change means a new setup. Together they must fit the policies of AWS: a pair that is too long is refused with the longest bucket name that fits. Keep `BRONZE_RAW_WITHOUT_HISTORY=true`: your bucket starts empty, so the bronze load reads every source from your own download.
4. **You:** set `GITHUB_REPOSITORY` in `.env` to your copy as `<owner>/<name>` and sign in with `gh auth login`. The project asks GitHub for the rest of the sign-in rule, so the roles of part 3 trust only your repository.

## Part 2: the AWS account

1. **You:** sign in to the AWS console as the root user, turn on multi-factor authentication and create an IAM user for the administrator with the AWS managed policy `AdministratorAccess`. Create no access key for the root user.
2. **You:** create an access key for the administrator and save it as a profile:

   ```sh
   aws configure --profile <ADMIN>
   ```

   This command prints your account ID:

   ```sh
   aws sts get-caller-identity --profile <ADMIN> --query Account --output text
   ```

3. **Administrator:** read how many vCPUs the account may run. The host needs 4. The usual limit is 5, but a new account can start lower:

   ```sh
   aws service-quotas get-service-quota --service-code ec2 --quota-code L-1216C47A --region <REGION> --profile <ADMIN> --query Quota.Value --output text
   ```

   When the answer is below 4, ask for more now, because AWS reviews each request. In the Service Quotas console, choose your region and Amazon EC2, then request an increase of "Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances".
4. **Administrator:** create the project user. Its name is the value of `AWS_PROFILE` in `.env`:

   ```sh
   aws iam create-user --user-name <PROJECT_NAME>_<ENVIRONMENT> --profile <ADMIN>
   ```

   Create its access key in the console, so that no key appears in a shell. Save it with `aws configure --profile <PROJECT_NAME>_<ENVIRONMENT>`.
5. **Administrator:** create the two service-linked roles that Auto Scaling and Amazon ECS need. The project user may not create them. The answer `has been taken in this account` means that the role exists:

   ```sh
   aws iam create-service-linked-role --aws-service-name autoscaling.amazonaws.com --profile <ADMIN>
   ```

   ```sh
   aws iam create-service-linked-role --aws-service-name ecs.amazonaws.com --profile <ADMIN>
   ```

6. **Administrator and project:** do the [first storage of a new account](terraform_state_migration.md#first-storage-of-a-new-account). It is done when its step 5 prints `No changes`.

## Part 3: the state, the key and the roles

Before you start, choose the five shared secret names in `.env`. The roles name these secrets, so a later change needs a new apply of the roles.

Do steps 1 to 9 of the [order of a new account](terraform_state_migration.md#order-of-a-new-account). They protect the Terraform state, create the data key, create the roles, name the roles in the key policy and turn on the access logs.

Its step 6 creates the permissions boundaries. The commands for them are:

1. **Project:** render the eight boundaries into a new folder outside the repository:

   ```sh
   .venv/bin/python -m infra.iam.scripts.render_policy --boundary --data-key-arn "$(terraform -chdir=infra output -raw data_key_arn)" --output-directory <FOLDER>
   ```

2. **Administrator:** create the five boundaries of the project roles:

   ```sh
   for family in role host launch catalog ingest; do
     aws iam create-policy --policy-name "<PROJECT_NAME>_<ENVIRONMENT>_${family}_boundary" --policy-document "file://$(ls <FOLDER>/*_"${family}"_boundary_policy.json)" --profile <ADMIN> --query Policy.PolicyName --output text
   done
   ```

3. **Administrator:** create the three boundaries of the delivery roles:

   ```sh
   for family in delivery deploy code_staging; do
     aws iam create-policy --policy-name "<PROJECT_NAME>_${family}_boundary" --policy-document "file://$(ls <FOLDER>/*_"${family}"_boundary_policy.json)" --profile <ADMIN> --query Policy.PolicyName --output text
   done
   ```

Each command prints one policy name for each boundary. `EntityAlreadyExists` means that an earlier run created it.

This is a good place for a pause. Only storage, the key and the roles exist and no server has run. The key and the stored files bill.

## Part 4: secrets, images and stacks

1. **You:** create the shared secrets in AWS Secrets Manager under the names of `.env`, each as one plain text value.
2. **Project:** check that each one can be read:

   ```sh
   .venv/bin/python -m scripts.infrastructure.external_secrets
   ```

   It asks for your Docker ID and the five names. Press Enter to keep each value of `.env`. It prints `readable` for each secret and never shows a value.

3. **Project:** list the project secrets, then create them. The command makes each value itself and prints none:

   ```sh
   .venv/bin/python -m scripts.infrastructure.create_project_secrets --list
   ```

   ```sh
   .venv/bin/python -m scripts.infrastructure.create_project_secrets
   ```

   The last line is `Every secret that this command creates is in place (22).`
4. **Project:** apply and move the `platform` stack as step 10 of the [order of a new account](terraform_state_migration.md#order-of-a-new-account) says. It creates the image registries and the host group, which holds no host yet.
5. **Project:** apply and move the `alerts` stack in the same way. When `ALERT_EMAIL` is set, AWS sends a message to that address. Confirm it there.
6. **Project:** build and push the images. The computer needs Docker and builds for linux/arm64.
   1. Save the addresses of the registries:

      ```sh
      terraform -chdir=infra/platform output -json ecr_repository_urls > <URLS>
      ```

   2. Check the image list, then print the commands of one image. `<NAME>` is a name of `infra/services/images.json`:

      ```sh
      .venv/bin/python -m scripts.infrastructure.push_images check
      ```

      ```sh
      .venv/bin/python -m scripts.infrastructure.push_images plan --repository-urls <URLS> --profile <PROJECT_NAME>_<ENVIRONMENT> --region <REGION> --only <NAME> > <SCRIPT>
      ```

   3. Read the script and run it with `bash <SCRIPT>`. It builds or pulls the image, starts it once without a network, pushes it and prints its digest last.
   4. Record the digest:

      ```sh
      .venv/bin/python -m scripts.infrastructure.push_images record <NAME>=sha256:<DIGEST>
      ```

   Repeat this for every image of the list. An image that is in the registry already is not pushed again.
7. **Project:** plan the `services` stack and apply it for the first time. No host runs yet, so the option keeps new runs on hold:

   ```sh
   bash scripts/infrastructure/terraform.sh --services plan -out <PLAN>
   ```

   ```sh
   bash scripts/infrastructure/terraform.sh --services --first-start apply <PLAN>
   ```

   The plan only creates. The apply ends with `launch hold: kept until the services run on the host` and `apply lock: released`. Then move the stack as step 10 says.
8. **Project:** apply and move the `jobs` stack as step 10 says.

A new setup does not apply `infra/secrets`. That stack only moves older secrets to the data key. Step 3 wrote yours with it.

## Part 5: the first start

The host bills from step 1 on.

1. **Project:** put the code on the host and start it for the first time:

   ```sh
   scripts/infrastructure/owner/code_checkout.sh --first-start
   ```

   It asks nothing. It first prints `first_start_ready` and, near the end, `code_verified` and `services_stable`. The catalog of the lakehouse does not exist yet, so it ends in success with `catalog_absent` and a list of the next commands. The host stays on.

   When it prints commands to build and push an image, run them, record the digest and run it again.

   When it prints `host_kept_on`, the start failed and the host is on and bills. Fix the cause that it names, stop the host and run the command again:

   ```sh
   bash scripts/host.sh stop
   ```

2. **Project:** end the hold on new runs. The statement says what you checked:

   ```sh
   .venv/bin/python -m scripts.infrastructure.services_apply resolve --statement '<STATEMENT>'
   ```

3. **Project:** run the commands that the first start printed as `next_command_1` to `next_command_10`, one after the other, while the host is on. Put a short word of your choice in place of `APPROVAL_ID`. It records your approval of the new namespaces. In this order, the commands:

   1. create the realm of the catalog (`bootstrap --again --keep-on`) and the catalog (`catalog-setup catalog`),
   2. create one login for each reader and writer (`catalog-setup principal`) and
   3. start the services again with the new catalog (`start --catalog-recovery`). Run this one at once after the last login.

   The last start ends in success with `features_tables_absent`: the online store has nothing to load before the first features run.

   When it says that a table `is lost`, a model is in production but its table of runs is missing. This does not happen in a new setup. Stop the host and look at the catalog before you go on.

   When the host stopped before the last login was made, run the command of step 1 again. It then fails at the reload of the online store and leaves the host on. Go on with the first command that is still open.

4. **Project:** create the read-only login of the model registry. Keep `bash scripts/open_ui.sh mlflow` open in a second window:

   ```sh
   DATA_KEY_ARN="$(terraform -chdir=infra output -raw data_key_arn)" MLFLOW_TRACKING_URI=http://localhost:5100 .venv/bin/python -m scripts.infrastructure.mlflow_reader_setup
   ```

5. **You:** set up the GitHub side when your copy delivers code through GitHub Actions: the environment secrets of the [README](../README.md#install), then this script:

   ```sh
   scripts/infrastructure/owner/code_staging_github.sh
   ```

6. **Project:** finish the protection of the bucket with step 11 of the [order of a new account](terraform_state_migration.md#order-of-a-new-account). From then on, the bucket refuses a write that does not use the data key.

## Part 6: the pipeline

1. **Project:** start the whole pipeline. It downloads every source from its publisher, then builds the tables, the features and the models:

   ```sh
   .venv/bin/python -m scripts.orchestration.trigger_dag --dag pipeline_dag --mode real --run-kind bootstrap --capture-root raw/ --wait-seconds 14400
   ```

   The command waits for at most four hours. The run goes on in Airflow after that. Write down the run ID that it prints.
2. **Project:** read the state of the run:

   ```sh
   .venv/bin/python -m scripts.orchestration.trigger_dag --dag pipeline_dag --run-id <RUN> --status --wait-seconds 60
   ```

3. **You:** open the web interfaces ([README](../README.md#web-interfaces)): Airflow shows the run, MLflow the models and Streamlit the predictions.
4. **Project:** stop the host when you do not use it. The stop saves the databases and the next `bash scripts/host.sh start` brings them back:

   ```sh
   bash scripts/host.sh stop
   ```

## When a step stops

Every command of this document can run again. It changes nothing that it already changed. A refusal names its cause and changes nothing.

- **Terraform state and key:** [If a step fails](terraform_state_migration.md#if-a-step-fails) and the tables of the first storage.
- **A start of the host:** [Restore after a teardown](restore_after_teardown.md).
- **A failed services apply:** it keeps its lock on purpose. Check the plan and the services, then run the command that the failure printed.
- **The first services apply stopped part way:** correct the cause that it shows. Then run the commands that it printed, in their order. When it printed three, the first one only gives back the apply lock: it removes no service and keeps the hold on new runs. When it printed one, run that one. It either ends the step or reads the state and names the command that does. When it printed none, run the same apply again.
- **The terminal closed during the first services apply:** run `.venv/bin/python -m scripts.infrastructure.services_apply status`.
  - It shows no lock: make a new plan and repeat the first apply. When it answers "This is not a first services apply", the step was done.
  - It shows a lock whose token starts with `first_services_apply`: run `.venv/bin/python -m scripts.infrastructure.services_apply status --token '<TOKEN>' --first-start` with that token. It changes nothing and names the one command that goes on. After an `end-teardown` command, make a new plan and repeat the first apply.
- **"This is not a first services apply" or "the first services apply is over":** the first apply already ended and nothing changed. Go on with the next step.
- **"The services are not stable yet" when you end the hold:** nothing changed. Wait and run the command again.
- **A pipeline stage:** fix the cause and go on from that stage with `--run-id <RUN> --start-from <STAGE>`. The stages are `ingestion`, `bronze`, `silver`, `gold` and `features`.
- **BLS downloads:** the project sends at most 450 requests in 24 hours. The download stops with that reason. Start the ingestion stage again after the oldest request is a day old.
