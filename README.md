# healthcare-hai-prediction

Predicts hospital healthcare-associated infection rates from public CMS, Census, BLS and state data on AWS.

**Status:** In development.

## Install

On an Intel Mac, use the repository for source review and standalone checks only. The Python lock excludes Intel macOS. With Python 3.12 on your path, run this command from the repository root to install the pinned native tools in `.tools/bin` and initialize the AWS ruleset for TFLint.

```sh
bash scripts/install.sh --native-only
```

Use Apple silicon for Python suites, container runs and image builds.

Prerequisites: macOS on Apple silicon, Python 3.12, Git 2.54 or later, Terraform 1.16.1 or a later 1.16 release, AWS CLI v2, the AWS Session Manager plugin (it opens the web interfaces), Node.js 22 or later and Docker Desktop.

1. Create the environment and install the pinned tools, the hash-locked host dependencies, the hooks and the push gate. The script also copies `.env.example` to `.env`. It checks the prerequisites first and names any that is missing. A rerun on an installed checkout changes nothing and never overwrites `.env`. The `check-tools` hook runs before every commit and push. It compares the copy of its lock group that the installer of SQLFluff, DVC, import-linter or check-jsonschema saved in `.tools/<tool>` (DVC saves two) with the export of that group of `uv.lock` now. It does not inspect the installed packages. It fails when a saved copy differs, is missing or cannot be read, when the lock cannot be read or when an export does not finish within its own timeout (120 s). Its message names the command to rerun, for example `.venv/bin/python -m scripts.quality.install_dvc`. It also asks the yamllint that the lint command runs for its version, always, even when `.tools/bin/yamllint` exists. Both commands pick it with one function (`yamllint_environment` in `scripts/quality/lint_sources.py`): the `.tools/yamllint` python when that path exists (executable or not), else the `.venv` python. The check fails when that yamllint is not the pinned one. For `.venv` the fix is `bash scripts/install.sh`. No installer creates `.tools/yamllint` (the host lock installs yamllint in `.venv`), so a `.tools/yamllint` that fails is a leftover: the fix is to remove `.tools/yamllint` and rerun `bash scripts/install.sh`. When the stop of the probe process is not confirmed (for example `/bin/ps` is blocked), the check names that problem and the process still ends with status 70. To install everything:

   ```sh
   bash scripts/install.sh
   ```

2. Fill every value in `.env`. Git ignores the file. `.env.example` lists the settings:

   | Setting | Value |
   | --- | --- |
   | `AWS_REGION` | The AWS Region of the project |
   | `AWS_PROFILE` | The project profile, named `<PROJECT_NAME>_<ENVIRONMENT>` after its same-named IAM user |
   | `AWS_ACCOUNT_ID` | The AWS account ID |
   | `PROJECT_NAME` | The project name |
   | `ENVIRONMENT` | The environment name (`dev`) |
   | `S3_BUCKET` | The project data bucket |
   | `ALERT_EMAIL` | Optional. One address for every project alert topic (run failures and cost alerts). Empty creates no subscription |
   | `DHI_USERNAME` | Optional until an image build. The Docker ID that signs in to `dhi.io` for the hardened base images. Not a secret. The bootstrap step `scripts.infrastructure.external_secrets` asks for it |
   | `DHI_TOKEN_SECRET_NAME`, `BLS_SECRET_NAME`, `CENSUS_SECRET_NAME`, `HUD_SECRET_NAME`, `JEV_SECRET_NAME` | Optional. The Secrets Manager names of the five shared secrets (the Docker read token and the BLS, Census, HUD and Jev API keys). Empty keeps the committed default name. Names only, never a value |

3. Store no secret in `.env` or in any other file on the host. Project secrets live in AWS Systems Manager Parameter Store. The five shared secrets (the Docker read token `dhi_token` and the BLS, Census, HUD and Jev API keys) live in AWS Secrets Manager. You create each one by hand, because several projects share them and no project's teardown may delete one. Then set up their names in this order:

   1. Record the names: `.venv/bin/python -m scripts.infrastructure.external_secrets`. It asks only for the Docker ID and the five secret names (never a value) and writes them to this checkout's own `.env`. Each name is at most 60 characters. It refuses a `.env` or a checkout folder that is a symbolic link and takes no other file.
   2. Render the Terraform inputs: `.venv/bin/python -m scripts.infrastructure.render_project_config --stack both`.
   3. Apply the project user's policies with the administrator profile, then the IAM stack with the project profile (owner steps, in this order), so that the project user may read all five secrets and the image push role and the CI image role may each read only the Docker read token (`dhi_token`).
   4. Run the step from item 1 again. It checks that each secret exists and can be read. If one cannot, it stops with the missing names and the steps to create them by hand. Before the render exists or when the render holds other names than `.env`, it records the names, makes no call and repeats this order.

   The image push workflow and the `Orchestration Image Checks` job of the CI workflow (`.github/workflows/image_checks.yml`) also read two GitHub Actions repository variables that you set: `DHI_USERNAME` (your Docker ID) and `DHI_TOKEN_SECRET_NAME` (the token's secret name). Each assumes its own IAM role from a repository variable that holds the role's ARN: `AWS_ROLE_IMAGE_PUSH` for the push workflow and `AWS_ROLE_CI_IMAGE` for the CI job, with the region in `AWS_REGION`. None of them is a secret. The CI job runs in the GitHub environment `ci-image-checks`, which needs no approval and must allow every branch.

## Usage

Hosted CI runs every check group in full on each push to a branch other than `main`. `main` moves to a commit only after that run is green. The push gate (`scripts/quality/pre_push.py`) runs a short set before every push: the changed-file checks, the commit messages, the removed names and the OSV scan, plus the secret scan and the privacy scan of the files, every commit the push sends and the messages of pushed tags. The commit scans do not read the payload of a Git LFS file of an earlier commit or a file that cannot be read as text (it is listed as unreviewed and does not fail), so GitHub push protection is the backstop for secrets there. Run the full local checks on demand, without AWS credentials. The script sets its own environment. Each run writes its report under `data/e2e/`.

```sh
bash scripts/run_ci.sh
```

Run one end-to-end (E2E) check on its own. A runner that takes an output directory needs a new one:

```sh
bash scripts/run_checks_e2e.sh
```

## Gold identity limits

- Each diagnosis-related group (DRG) code has one identity in `dim_drg` with the label of its latest release. A calendar-year Medicare Inpatient public use file (PUF) release can mix two fiscal-year grouper versions. Earlier stays are not regrouped (CMS methodology, May 2024). One code and one label can therefore cover different definitions across data years. The gold contract states the same limit. No per-(DRG, year) mixed-definition flag is built.
- PSI_09 and OP_18b are renames: one `dim_measure` identity each, with the latest label. CMS PSI software v12 and later versions of PSI_09 are a separate check under the per-vintage rule.

## Retraining and research

Each model set's drift check (`drift_monitoring_dag`) runs after its features DAG. Its gate trains a HAI type when the model drifted, its feature schema changed or it has no Production model. m3 (Mixed effects) and m5 (Spatial) train from their own gate as soon as it decides. The drift training group, m1 (OLS baseline), m2 (Elastic Net), m4 (Gradient boosting) and m6 (Fixed effects), retrains together, because research compares the first three on one base run and scores them on the hospitals that m6 saw:

1. Their drift runs start nothing until the drift check of all four passed on the base. The last one to pass starts all four training runs. A failed drift check of m6 holds the training of the other three too.
2. Each of the four trains every type that any of their four gates trains, so m1, m2 and m4 retrain when only m6 drifted. A repeated drift run starts nothing new.
3. `research_dag` runs after those four training runs. Each of them starts it with the same HAI types. It ends skipped until all four passed on the base, so the last one to pass starts research and the promotion after it. The pipeline run waits for it.

The training runs share the host in two slots. Only the three launch tasks of `training_dag` take the host jobs pool. Each runs one at a time across runs. m3 (Mixed effects) trains alone and first. A training run that a drift run started waits while m3 (Mixed effects) may still launch a training of the same base, also while the features base is still creating m3's features run. When a launch of the shared slot is left unresolved, the launcher refuses the next training of that slot while its task may still run. Once ECS shows that task stopped, the next launch judges it with the acceptance checks and records its real outcome, so a passed training stays passed. m4 (Gradient boosting) trains beside one of the other models. m1 (OLS baseline), m2 (Elastic Net), m5 (Spatial) and m6 (Fixed effects) train one after another. Each model trains in its own host family. `config/orchestration/host_jobs.json` holds their sizes and slots.

Accepted limits:

- Only the first drift runs on a base can start this training. A later drift attempt (`trigger_dag --drift-attempt`) of m1, m2, m4 or m6 checks the drift and starts no training of any of the four. After a failed feature build or drift check of one of them, start a new base run.
- A drift run of one model of the drift training group that you start by hand trains nothing until the other three passed on that base.
- A sibling drift run that is not the first check of this base fails the drift decision. Such a run checked another features run or names a later drift attempt in its settings. Attempt 2 on one base can hold the run ID of the first check on a base with attempt 2. Start a new base run.
- `trigger_dag --drift-attempt` takes only an attempt above the features run's own. The command and the launch refuse any other attempt. For a base with attempt 2, the first retry is 3.
- Before its trigger, the drift decision reserves the four training runs in the launch store: one create-only reservation per run, holding the request's settings and the drift run that decided. A second decision on the same base with the same settings reuses the reservations. A reservation or a training launch that the launch store already holds under one of the four run IDs with other settings, such as other HAI types, fails the drift decision before any of the four is triggered or reserved. Start a new base run. The decision reads no training run settings from Airflow.
- The launch of a training run of the four trains only with the settings of its reservation. A run that you start by hand on the base (`trigger_dag --base-run`) is refused when it has other settings or starts before the drift decision reserved it: `trigger_dag` refuses it before it calls Airflow. The launch refuses it if it reached Airflow another way. So a start that takes one of the four run IDs before the trigger creates that run trains nothing. The readiness check of `research_dag` waits for that model. Start it with the reserved settings or start a new base run. A reservation left by a decision whose trigger failed stays: the next decision on the base reuses it. A decision with other settings on that base fails until a new base run. Refusals name the run IDs, the model and the names of the settings that differ, never their values.
- A model set's features run is refused before launch when its run ID names one base run and its `base_snapshot_run` names another. A training launch is refused by name when the features run it trains on records another base run than its run ID names or none. The base comes from the features launch's record, never from the run ID. The drift decision then triggers none of the four. The readiness check of `research_dag` skips the base by name. Start a new base run.
- `trigger_dag --base-run` refuses a features run other than the one of the model's set on the base (`--features-run`) before it starts the training DAG.
- A training launch of one of the four that records other HAI types, another population or another MLflow lane than the research request fails the readiness check of `research_dag` by name (`research_scope_differs`). Research and promotion do not start for that base. Start a new base run. The check reads what each model trained from the claim of its training launch, never from Airflow run settings. A training launch fails the check the same way when it was claimed before claims recorded their scope or before the scope named the base run and the features run. When the four launches agree and only the research request differs, the message says to correct the request. The same HAI types in another order are the same request.
- When a drift run fails after its drift check passed, the pipeline run follows only the training runs that a drift run's training trigger created or found. It waits for them and for their research, then it fails. When the drift decision itself failed and no trigger created or found a run, the route fails at once. The `decide` task log names the cause.
- The pipeline run refuses a training or research run whose HAI types differ from the types that the drift decision asked for.
- Research and promotion wait for m6 (Fixed effects). When its training run fails, research and promotion do not start for that base.
- m1 (OLS baseline), m2 (Elastic Net) and m4 (Gradient boosting) retrain when only m6 (Fixed effects) drifted. A failed drift check of m6 holds their training on that base.

## Web interfaces

Only the listed web interfaces can be opened from your Mac, each through its own Session Manager document. Every other port of the host is internal.

1. List the web interfaces with the port and health path of each:

   ```sh
   bash scripts/open_ui.sh --list
   ```

2. Start the host:

   ```sh
   bash scripts/host.sh start
   ```

   In development, one command can start the host, keep it on for a bounded time, try to stop it and write a record of its status under `data/host_session/sessions/`. At the end of the hold it waits up to 30 minutes for running job tasks. When a job task still runs, the host stays on and needs a later `bash scripts/host.sh stop`. Every stop with the Postgres backup on first tries a final dump of the databases. When it succeeds, the next start restores the state the stop left. A failed or skipped dump leaves the newest usable completed set as the restore point ([restore after a teardown](docs/restore_after_teardown.md#final-dump-at-stop)). Run it in place of `start` and `stop`, then open the web interface from a second window. In production the host is always on and this command refuses:

   ```sh
   bash scripts/host.sh session --hold-seconds 3600
   ```

3. Open one web interface by the name in the list and keep the command running. The command reads `.env`, finds the one running host and prints the browser address:

   ```sh
   bash scripts/open_ui.sh airflow
   ```

4. Press Ctrl+C in that window to close the session. AWS Session Manager's own idle timeout and maximum session duration also end it. This repository sets neither, so the account defaults apply. When a local service already holds the port, add `--local-port` and another port number to the command and use that port in the browser.

## Worktrees

Create each worktree under `.worktrees/` of the main checkout, then run this from the main checkout (or any worktree that has a `.venv`) with the folder of the new worktree to make or check every Git-ignored input of the new one: the `.venv` and `.tools` links, the dbt package folders, the `.terraform` folder of each stack, `.env`, `infra/deployment.auto.tfvars.json` and the generated requirement and pin files, such as `services/orchestration/constraints-3.12.txt`. It copies from the main checkout, never overwrites a file that differs, copies no Terraform state file and changes nothing on a second run. It refuses a destination that a tracked path of the Git index touches (also under another case or Unicode spelling on a case-insensitive volume) and any link or dangling link in a destination path. It writes each file to a staging name, verifies its bytes and publishes it without replacing anything, so a stopped run leaves no partial file. An empty `.env` left by an older run is reported and not overwritten. It calls Terraform for `infra/jobs` only after it has checked that the stack's cache and lock file hold no link (but the one that init makes to the copied providers) and no file with another name. It takes an existing cache as complete only when `terraform modules -json` succeeds, which Terraform does only when every module that the configuration declares is installed from its declared source. Otherwise it runs init again. It runs once at a time. It prints what it did and exits 1 with the missing item named.

```sh
bash scripts/worktree_setup.sh .worktrees/example
```
