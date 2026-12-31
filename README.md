# healthcare-hai-prediction

Predicts hospital healthcare-associated infection (HAI) rates on Amazon Web Services (AWS) from public Medicare, census, labor statistics and state data.

**Status:** In development.

## Install

To build your own copy in your AWS account, follow [Set up the project](docs/bootstrap.md). [Remove the project](docs/teardown.md) says what this version can remove again. This section covers the computer and the settings.

Supported hosts: macOS (Apple silicon and Intel), Linux (x86_64 and arm64) and Windows through WSL 2.

Proven on: Linux arm64 (Debian 13 in a container) and macOS 26.7 on Intel, both on Dec 24 2026. On each host a clean clone was installed and installed again with no change. Every commit hook, the pinned tool checks and the model API checks passed. macOS on Apple silicon is the development host. Hosted CI runs on Linux x86_64.

Prerequisites: Python 3.13, Git 2.54 or later with Git Large File Storage (Git LFS, it holds `uv.lock` and the [source files that no script can download](config/acquisition/bootstrap_seed/README.md)), Terraform 1.16.1 or a later 1.16 release, the AWS Command Line Interface version 2 (AWS CLI v2), version 1.2.764.0 or later of the Session Manager plugin of the AWS CLI (the plugin opens the web interfaces), Node.js 22 or later with npm and Docker (Docker Desktop on macOS). To commit, you also need Go 1.27.3: two commit hooks run `gofmt` and `go vet` with exactly this version. The install script does not check it.

On Windows, work inside a WSL 2 Linux distribution. Clone the repository inside the WSL file system, for example under your Linux home folder and not under `/mnt/c`. Install the prerequisites in that distribution, make sure that the Docker daemon is reachable from it and follow the same steps as on Linux. Native Windows is not supported.

The project's images are for linux/arm64. The steps below do not cover container runs and image builds on an x86_64 host.

The install script builds every environment with one Python 3.13 interpreter, the builder. `config/python_builder.txt` names the default builder, which is Homebrew's path on Apple silicon (`/opt/homebrew/opt/python@3.13/bin/python3.13`). On every other host or for another interpreter, set the environment variable `HAI_PYTHON_BUILDER` to the absolute path of a Python 3.13 interpreter before you run the script.

1. Run `git lfs install` once on the host, before you clone. In a clone that you made without it, run it and then `git lfs pull`. Then install everything from the repository root:

   ```sh
   bash scripts/install.sh
   ```

   The script creates the environment ([details](#how-the-install-script-builds-environments)) and installs the pinned tools, the hash-locked host dependencies, the hooks and the push gate. It also copies `.env.example` to `.env`. It checks the prerequisites first and names each one that is missing. A rerun on an installed checkout changes nothing and never overwrites `.env`. If the `check-tools` hook fails later, read [Fix a failed pinned-tools check](#fix-a-failed-pinned-tools-check).

   To install only the pinned native tools in `.tools/bin` and the AWS ruleset for TFLint, which needs only the builder:

   ```sh
   bash scripts/install.sh --native-only
   ```

2. Fill every value in `.env`. Git ignores the file. Do it before your first commit: the privacy scan reports example values that are still in `.env`. `.env.example` lists the settings:

   | Setting | What you write |
   | --- | --- |
   | `AWS_REGION` | The AWS Region of the project, for example `us-west-2` |
   | `AWS_PROFILE` | The project profile, named `<PROJECT_NAME>_<ENVIRONMENT>` after its Identity and Access Management (IAM) user of the same name. `<PROJECT_NAME>` and `<ENVIRONMENT>` are the values of the two settings below, for example `example_project_dev` |
   | `AWS_ACCOUNT_ID` | The 12 digits of your AWS account ID |
   | `PROJECT_NAME` | Your own name for the project, for example `example_project`. Every AWS resource takes its name from it, so choose it before the first apply. Use 3 to 35 characters: lowercase words of letters and digits, joined by single underscores. Start with a letter. A name that starts with `amazon`, `amzn`, `aws` or `ssm` is refused. When the account and Region already hold another set of this project, give this one its own name. Neither name may be the beginning of the other. For example, `ward` and `ward_reports` do not fit together, because some permissions of `ward` end in `ward_*` and would reach the other set |
   | `ENVIRONMENT` | The environment name: `dev` or `prod` |
   | `S3_BUCKET` | A name for the project data bucket that no other AWS account uses, for example `example-project-dev-0a1b2c`. The policies hold it beside the project name, so a long project name leaves less room. In every Region, a bucket name of 63 characters fits a project name of up to 16. When the two are too long together, the first render stops and prints the longest bucket name that fits |
   | `GITHUB_REPOSITORY` | Your own GitHub repository as `<owner>/<name>`, the only one whose workflows may sign in to AWS. Needed from the first IAM render on (step 3) |
   | `GITHUB_OIDC_PROVIDER_ARN` | Leave it empty in an account without a GitHub sign-in provider: the IAM stack then makes one. AWS allows one for each account, so in an account that has one already, write its Amazon Resource Name (ARN), `arn:aws:iam::<AWS_ACCOUNT_ID>:oidc-provider/token.actions.githubusercontent.com`. This project then uses it and never changes or removes it. Do not add the setting to the project that made the provider, because its next apply would remove it |
   | `GLUE_SHORT_NAMES` | `false` or empty for a new project: the AWS Glue databases and the Athena workgroup are named `<PROJECT_NAME>_<name>_<ENVIRONMENT>`. `true` only for a project that was applied with the names without the project, such as `gold` and `hai_mirror`. Set it once and keep it, because a change replaces the databases |
   | `BRONZE_RAW_WITHOUT_HISTORY` | `true` for a new project, whose bucket starts empty: the bronze load then reads every source from the fresh download. Set it once and keep it. `false` or empty for a bucket that holds files from before the ingestion records |
   | `ALERT_EMAIL` | Optional. One address for the cost alerts. Empty creates no subscription. For a mail about each failed run too, set the default of `run_alert_email` in `infra/alerts/variables.tf` to `true` |
   | `DHI_USERNAME` | Leave it empty until an image build. The Docker ID that signs in to `dhi.io` for the hardened base images. No password, but it names a person, so keep it out of public text. The bootstrap step `scripts.infrastructure.external_secrets` asks for it |
   | `DHI_TOKEN_SECRET_NAME`, `BLS_SECRET_NAME`, `CENSUS_SECRET_NAME`, `HUD_SECRET_NAME`, `JEV_SECRET_NAME` | Optional. The Secrets Manager names of the five shared secrets: the Docker read token and the application programming interface (API) keys of the Bureau of Labor Statistics (BLS), the Census Bureau, the U.S. Department of Housing and Urban Development (HUD) and Jev. Empty keeps the committed default name. Names only, never a value |

   For the workflows to work, your copy of this project needs a GitHub repository of its own that is the `origin` remote of the checkout. The renders that name the GitHub sign-in roles ask GitHub for the subject prefix of that repository, which holds the IDs of the owner and the repository. Install the GitHub command line program `gh` and sign in with `gh auth login` first. The renders stop when `GITHUB_REPOSITORY` is missing or names another repository than `origin`. They also stop when GitHub gives no usable answer. When a later plan changes the ID in the trust of these roles, another repository may have taken over the name: find out why before you apply it.

   GitHub sends the IDs only when the immutable subject setting of the repository is on. A repository created after July 15, 2026 has it on. For an older one, turn it on in the repository's Actions OpenID Connect (OIDC) settings.

3. Store no secret in `.env` or in any other file on the host. Project secrets live in AWS Systems Manager Parameter Store. The five shared secrets (the Docker read token `dhi_token` and the BLS, Census, HUD and Jev API keys) live in AWS Secrets Manager. Create each shared secret by hand, because several projects share them and no project's teardown may delete one. Then set up their names in this order:

   1. Record the names: `.venv/bin/python -m scripts.infrastructure.external_secrets`. The command asks only for the Docker ID and the five secret names, never a value. It writes them to the `.env` of this checkout. Each name is at most 60 characters. The command refuses a `.env` or a checkout folder that is a symbolic link and takes no other file.

   2. Create the project key when it does not exist yet. The IAM inputs name it. When the storage stack is already applied, follow the [owner order](docs/terraform_state_migration.md#owner-order) and then step 1 of the [data key cutover](docs/terraform_state_migration.md#data-key-cutover).

      In a new, empty AWS account, do the [first storage of a new account](docs/terraform_state_migration.md#first-storage-of-a-new-account) and then the [order of a new account](docs/terraform_state_migration.md#order-of-a-new-account), which takes the place of the owner order. Go on with step 3 once the key exists. The wrapper refuses to apply a plan with the write denies before the key exists.

   3. Render the Terraform inputs: `.venv/bin/python -m scripts.infrastructure.render_project_config --stack both`. The command refuses while the storage state holds no key or `GITHUB_REPOSITORY` is not set.

   4. Apply the project user's policies with the administrator profile (an owner step).
   5. Apply the IAM stack (an owner step): the first time with the administrator profile, as step 2 of the data key cutover says, later with the project profile. After steps 4 and 5, the project user may read all five secrets. The image push role and the CI image role may each read only the Docker read token (`dhi_token`).
   6. Run the command of step 1 again. It checks that each secret exists and can be read. If one cannot be read, the command stops with the missing names and the steps to create them by hand. The command records the names, makes no call and repeats this order in two cases: before the render exists and when the render holds other names than `.env`.

   Create the project's own secrets with one command, after the data key and the IAM roles exist and before the services stack is applied (step 10 of the [order of a new account](docs/terraform_state_migration.md#order-of-a-new-account)): `.venv/bin/python -m scripts.infrastructure.create_project_secrets`. It creates what is missing, never overwrites and shows no value. When Parameter Store holds a secret of the project that the command does not list, it names the secret and creates nothing. With `--list` it makes no AWS call and prints every secret with the command that makes it. For each shared secret it also prints where to get it and what stops without it.

   The GitHub Actions workflows of this public repository print every variable in their public logs. GitHub masks secrets. A role's Amazon Resource Name (ARN) holds the AWS account number and the Docker ID names a person, so set these as secrets of the GitHub environment that the job uses:

   | Environment | Workflow | Secrets |
   | --- | --- | --- |
   | `ci-image-checks` | `image_checks.yml`, the `Orchestration Image Checks` job of the continuous integration (CI) workflow | `AWS_ROLE_CI_IMAGE`, `DHI_USERNAME` |
   | `image-push` | `push_image.yml` | `AWS_ROLE_IMAGE_PUSH`, `DHI_USERNAME` |
   | `model-api-deploy` | `deploy_model_api.yml` | `AWS_ROLE_DEPLOY` |
   | `code-staging` | `stage_code.yml` | `AWS_ROLE_CODE_STAGING` |

   Set each one with `gh secret set <NAME> --env <ENVIRONMENT>`. The command asks for the value. The `ci-image-checks` environment needs no approval and must allow every branch.

   Two settings are repository variables: `AWS_REGION` and `DHI_TOKEN_SECRET_NAME`, the secret name of the Docker read token. Logs show both, so use a secret name that holds no account number and no person's name.

### How the install script builds environments

The builder:

- The script never searches `PATH` for a Python. It uses `HAI_PYTHON_BUILDER` when it is set. Otherwise it uses the path in `config/python_builder.txt`. Hosted CI sets `HAI_PYTHON_BUILDER` to its own interpreter.
- The script stops before any change when the builder is missing, is not an absolute path, does not report Python 3.13 or lies inside `.venv`, `.venvs` or `.tools`.

The folders:

- `.venv` is a link to `.venvs/py313-<KEY>`. `<KEY>` is a hash of the builder's path, the version that the builder reports and the exported host lock. `.tools/<TOOL>` is a link to `.tools/<TOOL>-<KEY>` in the same way for SQLFluff, DVC, import-linter, check-jsonschema and Checkov.
- An environment that has the current inputs and passes its checks stays as it is. A rerun on an installed checkout changes nothing and never overwrites `.env`.
- The script builds any other environment in a new folder, checks it and then replaces the link in one rename. It never builds into an existing folder and never replaces or empties one. When a name is taken, it adds `-r2` or `-r3`.
- After a failure or an interrupt, the script puts every link back. It removes only a folder that the same run created and that no link names. It keeps that folder too when it cannot read every link.
- The script removes no earlier environment. In the checkout that owns the environments, its last step lists the folders and names each one that no link reaches. In a linked worktree, it runs the pinned-tools check instead. When it cannot read a place that can hold a link, it says that it cannot tell. You decide what to do with the folders.

Other cases:

- A run that was killed can leave a journal of its link change. The next run then stops and prints the `--resolve-journal` command to run. That command deletes no folder. Its choice `keep-old` is refused when another link would stop resolving.
- A command that changes a link, a journal or a folder works only in the checkout that holds it. For another checkout, it changes nothing and prints the command to run there.
- A `.venv` link that leads outside `.venvs`, as in a linked worktree, is used as it is while its environment is current for the lock. The script installs nothing into it. Otherwise the script stops and says to run it in the checkout that owns the environment.
- When `.venv` is a folder from an older install, the script stops and names the upgrade script. Run `"$HAI_PYTHON_BUILDER" -m scripts.quality.upgrade_environments --apply`. It renames each environment folder. With the default builder, write its path in place of the variable. Then run `bash scripts/install.sh` again.
- In a linked worktree, the script writes nothing into the main checkout's `.venv`, `.venvs` or `.tools`. It keeps the pre-commit store in the worktree's own `.pre_commit_cache`.

### Fix a failed pinned-tools check

The `check-tools` hook runs before every commit and every push. This section covers three of its checks.

The Python version:

- The hook asks the Python of `.venv` and of each tool environment in `.tools` for its version.
- The hook fails when a version is not the project's Python version, which `requires-python` in `pyproject.toml` sets. Its message names the command that builds the environment again.

The saved lock copies:

- The installer of SQLFluff, DVC, import-linter, check-jsonschema or Checkov saves a copy of the tool's group of `uv.lock` in `.tools/<TOOL>`, where `<TOOL>` is the tool name. DVC saves two copies.
- The hook compares each saved copy with a fresh export of that group of `uv.lock`. It does not inspect the installed packages.
- The hook fails when a saved copy differs, is missing or cannot be read. It also fails when the lock cannot be read or when an export does not finish within its timeout of 120 seconds.
- Its message names the command to rerun, for example `.venv/bin/python -m scripts.quality.install_dvc`.

The yamllint version:

- The hook always asks the yamllint that the lint command runs for its version, even when `.tools/bin/yamllint` exists.
- The hook and the lint command choose that yamllint with one function, `yamllint_environment` in `scripts/quality/lint_sources.py`. The function chooses the `.tools/yamllint` Python when that path exists, executable or not. Otherwise it chooses the `.venv` Python.
- The hook fails when that yamllint is not the pinned one.
- For `.venv`, run `bash scripts/install.sh`.
- No installer creates `.tools/yamllint`, because the host lock installs yamllint in `.venv`. So a `.tools/yamllint` that fails is a leftover. Remove `.tools/yamllint` and run `bash scripts/install.sh` again.
- When the hook cannot confirm that the probe process stopped (for example when `/bin/ps` is blocked), it names that problem and the process still ends with status 70.

## Usage

Hosted CI runs every check group in full on each push to a branch other than `main`. `main` moves to a commit only after that hosted run passes.

The push gate (`scripts/quality/pre_push.py`) runs a short set of checks before every push:

- the changed-file checks, the commit messages, the removed names and the Open Source Vulnerabilities (OSV) scan
- the secret scan and the privacy scan of the files, of every commit that the push sends and of the messages of pushed tags

The commit scans do not read the payload of a Git Large File Storage (LFS) file of an earlier commit. The privacy scan of the push does not read a file that a pushed commit changes and that cannot be read as text. It lists that file with the notice "unreviewed: cannot be read as text" and does not fail. GitHub push protection is the backstop for secrets in both cases.

Run the full local checks on demand, without AWS credentials. The script sets its own environment. Each run writes its report under `data/e2e/`. After a run that failed or stopped, set `CI_RESUME` to the run folder that it printed: the next run takes over each worker that passed and always runs the privacy and publication checks again. A resumed run takes over a pass only when the commit, a clean checkout and the content of every listed input are the same at the start of the earlier run, at the start of the resumed run and at its end. Like every ordinary run, it does not see an input that is changed and put back while a run works, so leave the checkout, `.venv` and `.tools` alone while a run works. A clean checkout has no new, changed or staged file. The inputs are listed in `scripts/quality/ci_run_records.py`. One command reads the inputs before the gates. A run whose inputs cannot be read within the time limit of that command says that no later run can resume it and goes on. Any other stop of that command ends the run before the gates. A Git command that is reading at that moment may run on until it has read. It changes no tracked file, no index and no record. With Git LFS it can store a copy of a changed file in the local LFS cache, which is harmless.

```sh
bash scripts/run_ci.sh
```

Run one end-to-end (E2E) check on its own. A runner that takes an output directory needs a new one:

```sh
bash scripts/run_checks_e2e.sh
```

### Web interfaces

Only the listed web interfaces can be opened from your Mac, each through its own Session Manager document. Every other port of the host is internal.

1. List the web interfaces with the port and health path of each:

   ```sh
   bash scripts/open_ui.sh --list
   ```

2. Start the host:

   ```sh
   bash scripts/host.sh start
   ```

   The first start of a new account has empty databases, which `start` refuses. For that start, use the command of [the first start](docs/bootstrap.md#part-5-the-first-start).

   Airflow pauses every DAG in a new database. In production, a start ends with the line `paused_dags`. It names each paused DAG that has a schedule and says how to switch it on. When the DAG list cannot be read, the line says `unknown`. When the list lacks a DAG that should have a schedule, the line says `unknown` and names that DAG. An alert follows when a DAG that has a schedule stays paused for an hour. In development no DAG has a schedule, so neither appears.

   In development, one command can start the host, keep it on for a bounded time, try to stop it and write a record of its status under `data/host_session/sessions/`. At the end of the hold it waits up to 30 minutes for running job tasks. When a job task still runs, the host stays on and needs a later `bash scripts/host.sh stop`. Every stop with the Postgres backup on first tries a final dump of the databases. When it succeeds, the next start restores the state the stop left. A failed or skipped dump leaves the newest usable completed set as the restore point ([restore after a teardown](docs/restore_after_teardown.md#final-dump-at-stop)). Run it in place of `start` and `stop`, then open the web interface from a second window. In production the host is always on and this command refuses:

   ```sh
   bash scripts/host.sh session --hold-seconds 3600
   ```

3. Open one web interface by the name in the list and keep the command running. The command reads `.env`, finds the one running host and prints the browser address:

   ```sh
   bash scripts/open_ui.sh airflow
   ```

4. Press Ctrl+C in that window to close the session. AWS Session Manager's own idle timeout and maximum session duration also end it. This repository sets neither, so the account defaults apply. When a local service already holds the port, add `--local-port` and another port number to the command and use that port in the browser.
