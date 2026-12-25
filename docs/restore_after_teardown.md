---
title: Restore after a teardown
description: What the host backs up, how a start restores an empty volume, the owner steps to enable it and the drill.
last_updated: 2026-12-22
---

# Restore after a teardown

After a teardown or the loss of the host data volume, `host_session start` restores the state that matters with no hand steps, once the owner steps below are done. Creating the data volume from a snapshot stays a documented manual step. Airflow logs and Grafana edits are not restored.

## Contents

- [What is kept](#what-is-kept)
- [How the backup runs](#how-the-backup-runs)
- [Final dump at stop](#final-dump-at-stop)
- [How start restores](#how-start-restores)
- [Enable the backup and restore (owner order)](#enable-the-backup-and-restore-owner-order)
- [Drill (first live proof)](#drill-first-live-proof)
- [Proof against a real server](#proof-against-a-real-server)
- [Limits](#limits)

## What is kept

- **Postgres:** the backup dumps each database that holds tables (`polaris`, `airflow`, `mlflow`, `mlflow_auth` and `openmetadata_db` where they exist) with `pg_dump -Fc`. It uploads each dump to `pg_backups/<DATABASE>/<UTC>.dump` in the data bucket, where `<DATABASE>` is the database name and `<UTC>` is the dump time in Coordinated Universal Time (UTC).
- **Completion marker:** after every dump of a set is uploaded, the backup writes `pg_backups/complete/<UTC>.json`. The marker lists each dump with its size, SHA-256 and table count and records the databases of the set (`members`). A dump without a marker is never restored.
- **Write once:** the backup creates every key with `If-None-Match: *`. Its role may create objects under `pg_backups/` once per key and has no other permission. The project replaces nothing and deletes nothing. A bucket rule expires the prefix after 30 days.
- **Catalog snapshots:** each publish writes `catalog_backup_<RUN>.json` before it commits, so that file is not a recovery source. The commit step also writes `catalog_committed_<RUN>.json` in the same folder after `main` of every table is at the committed snapshot and the run row exists. The commit step creates that snapshot once with a conditional write. A rerun keeps a snapshot whose JSON content is the state of the run and refuses any other. The ledger entry of such a snapshot may hold the rows of other runs but must hold the own row of this run with the same snapshot set. The layer driver checks the snapshot before the upload. A run published before the commit step wrote these snapshots has no snapshot and is not recovered.
- **Code run record:** `host_session` writes the run ID and digest of the code it placed to the object `lakehouse/host_state/code_run_record.json` in the data bucket, which the project user can already write. The record is a plain text line.

## How the backup runs

The `postgres_backup` service runs two containers on the host:

- **Dump container:** it waits 15 minutes after it starts and then dumps every six hours. It refuses a run and uploads nothing when a dump does not read back completely, lists no table or passes its 15-minute deadline. An empty database refuses the run.
- **Upload container:** it checks every dump again, uploads the set and writes the marker last.

The last result of each container is in `last_result.json` and `upload_result.json` in the backup folder of the host, for the monitoring push that merges separately.

## Final dump at stop

The interval dumps leave a gap: whatever the databases gained after the last dump is lost at the next start. The restore never sees it. `host_session stop` closes the gap. It runs these steps in this order:

1. It checks that no job task runs.
2. It scales the `postgres_backup` service to zero and waits until its task stops.
3. It runs the `postgres_final_backup` one-shot. That task runs the same dump and upload scripts as the service, one pass each (`PG_BACKUP_ONCE=1`, no first delay). The upload container starts only when the dump container exits 0. The marker is written last.
4. It drains the catalog.
5. It requests the host off.

A final set that stopped half way has no marker, so the restore never selects it. The final set is the newest marker, so the next start restores from it.

- A failed or late final dump never holds the host on. `stop` reports `final_backup_failed` with the task name and the exit codes of its containers and turns the host off anyway. The newest usable completed set stays the restore point. A failed stop would leave a billed host running with nobody present. The wait for the one-shot ends after 1800 seconds and the wait for the service to stop after 300 seconds.
- An interrupt or SIGTERM during the final dump is reported as `final_backup_interrupted`. The catalog drain still runs. The verified host-off follows. The interrupt then propagates.
- A host-off request that the provider refuses with an error code (for example an Auto Scaling `AccessDeniedException`) leaves the host on. A timeout, a command-line interface (CLI) read error or an unreadable answer is no refusal. The request may have been applied, so nothing is given back and the host is not reported as staying on.
- After a refusal, `stop` can know that the final task ended or never launched. This also covers a refusal of the final `RunTask` while Amazon Elastic Container Service (ECS) lists no final task. In that case `stop` sets the `postgres_backup` service back to its count from before the scale-down and reports `backup_service_restored`. `stop` saves that count before the write, so a lost reply does not lose it. The refusal is the error that `stop` raises. When the call to set the count fails, `stop` reports `backup_service_restore_failed` and the refusal stays the error. While the final task may still run, the service stays at zero, so two dump containers never share the backup folder.
- A dump script that cannot be read in the checkout is a failed final dump, reported by name. The cleanup of a failed `start` then still turns the host off. The start error stays the one that `start` raises.
- `stop` skips the dump and reports `final_backup_skipped` in two cases. The first case is a stack that plans no `postgres_final_backup` task, because the backup is disabled or the services apply that adds the task is not done. The second case is a running task whose postgres setup is not complete, because a dump of databases that did not get their restore would hide the older sets.
- The cleanup of a failed `start` takes the same dump, within 900 seconds, only when the services became stable and never with `--keep-on`.
- The next `start` sets the backup service back to one task.
- **Checked revision and task binding:** before `stop` touches the backup service, it reads the registered `postgres_final_backup` task definition. It compares the dump and upload scripts in it with the files of the checkout. A definition that was applied before a change of the scripts reports `final_backup_failed` ("apply the services stack") and takes no dump. The host still stops. The launch names that revision, not the family name, so ECS cannot start a newer revision that was not checked. The launch also gives both containers a new task ID (`PG_BACKUP_TASK_ID`). The dump step writes the ID into `last_result.json`, which it publishes whole under a temporary name and renames. The upload step takes only the set that this result file names. It refuses a result file of another task. A task that stops without an exit code for both containers is not reported as taken.

### Known limits of the final dump

These are recorded limits, not open defects. The operating rule is **one host sheet at a time**: one `host_session` command runs against the host at a time. No job is launched while it stops. The final dump holds no launch lock and takes no lease, so it does not cover these cases. They wait for the end of the project with the other hardening.

- Two host stops can overlap. A forced stop (`--force-stop`) can also run while another holder has the services apply lock.
- A host job can still run when the host stops and not be visible to ECS. The stop then ends the job with the host. Its launch stays unresolved until the settle records it as cancelled.
- Two final dump containers can race on the shared backup path. Each dump writes its set under a name made from the second. Both containers share one result file. A dump that finds a set of its own second still in the folder (an earlier pass that the upload did not take) is refused and exits 1, so it never nests inside that set.
- A refused final launch retry can resume the interval backup beside a final task that still runs. This happens when the first launch is applied and its reply is lost. The retry with the same token is then refused by the provider, the host-off request is refused too and ECS does not list the task. The interval service gets its count back. These controls still protect the project: the dump step refuses a run key whose set still exists. The upload step takes only the set of its own task. The restore reads only sets that have a marker, which is written last.
- A marker can have a `members` field that is null. The restore reads such a marker like a marker written before the field existed and skips the membership check. These controls still protect the project: only the uploader of the project writes markers and it never writes null. The backup role may create each key once. It may not read or replace the key. Every entry of the marker still has to match its size and SHA-256.
- A complete interval set can still wait for upload when a database is enabled. The upload step compares the set with the new database list, refuses it and sets it aside as `<RUN>.refused`, so nothing of it is uploaded. These controls still protect the project: the published sets stay usable. The next interval dump covers the new list. The final dump at the next stop does too. The refused set stays on the volume until its keep time ends.
- A lock release can have a malformed read-back. The release is reported with the lock name and left in place.
- ECS can acknowledge a final task and then report it as `MISSING` for a while. The stop reports the dump as failed and turns the host off. The newest usable completed set stays the restore point.

## How start restores

1. `start` runs `host_prepare`, then the code checkout. Without `--code-run`, a host that has no checkout or no record reads the code run record from the data bucket and installs that archive.
2. The postgres task starts. `postgres_restore_fetch` reads the newest marker that is well formed and whose every requested dump that the set holds matches its size and SHA-256. A well-formed marker has schema 1, its own run, every entry checked and every database that its own `members` list names present.
   - A set that was whole when it was written stays usable after a database is enabled later. The new database has no dump in it and the databases step creates it empty.
   - A marker that records no `members` (written before the field existed) is read as before. It must hold at least one requested database. Each database that it holds is restored and the databases step creates the others empty.
   - A marker that lacks a database it lists is skipped.
   - The fetch streams each dump to disk in 1 MiB chunks. It falls back to an older set when the newest is malformed or damaged.
3. `postgres_databases` creates the roles. A database that has data is never touched. A missing database that has a dump is restored in one transaction into `<DATABASE>__restore`, checked against the table list of the dump and renamed only after every database passed. `polaris` exists empty from the image, so it is restored in place in one transaction. A missing database with no dump is created empty, as before.
4. `host_session start` does not call the services stable until the fetch container and the databases container of the current deployment both end with exit code 0. A pending or running container is not completion. A task of an older task definition is not completion either. A failed fetch or restore makes `start` stop with the named reason and turn the host off. No database was made visible, so no service starts on half-restored data.
5. After the services are stable, the `mlflow_user` task creates or checks the model application programming interface (API) user and its READ grants.
   - It covers each type that the model API serves, also before the type's first training run. It stores READ on the registered model by name, so the first promoted version is readable at once. It creates a missing experiment empty, because a grant needs the experiment's ID.
   - It refuses a stored password that the existing user does not accept.
   - It refuses a DENY grant, on a model, on an experiment and on an experiment in the trash.
   - It ends at its run deadline even when a closing response stalls. It never reports the account ready after a refusal.
   - When the model API login is not stored, the task checks nothing and exits with code 3. The host session then reports `mlflow_user_skipped` instead of ready. The start goes on.
   - The serving secrets tool runs the same check, from `infra/services/scripts/mlflow_user.py`, after it creates the secrets.
   - The OpenMetadata bootstrap starts one search reindex when the catalog has tables and the index is empty.
6. `start` launches the catalog restore before the online store reload in three cases: the databases container logged a restore, an earlier start left the pending marker `lakehouse/host_state/catalog_recovery_pending.json` or the log or the marker cannot be read.
   - The restore is the `restore` step of `aws_catalog_setup`, the catalog setup one-shot. It runs on the host under its own role with the root credential.
   - It reads the newest post-commit snapshot `catalog_committed_<RUN>.json` of the gold, silver and features folders from the data bucket, never the pre-commit `catalog_backup_<RUN>.json`.
   - It registers absent tables. It advances tables whose catalog file is older. It checks that every table resolves to the committed snapshot.
   - `start` writes the pending marker before the run and removes it only after the run succeeds, so the next start retries a failed recovery.
   - When `start` cannot write the marker, it fails without running the recovery. It keeps the obligation as the file `data/host_session/catalog_recovery.pending` on the Mac, which the next start finds. If even that file cannot be written, the message says to run the restore by hand.
   - A failure fails `start`. A folder with no snapshot contributes nothing.

You can also run the catalog restore by hand once the host is on and the services are stable. Run it first with `--dry-run`, then again without `--dry-run`:

```sh
python -m scripts.infrastructure.host_session catalog-setup restore --dry-run
```

## Enable the backup and restore (owner order)

1. Apply the lifecycle rule `expire_postgres_backups` in the infra root.
2. Set `restore_after_teardown_prepared` and `host_catalog_setup_prepared` in the Identity and Access Management (IAM) stack.
3. Apply the IAM stack. The catalog setup role then also reads the three catalog backup folders.
4. Apply the project user policy that adds the three roles to its pass list.
5. Set these inputs of the services stack, all for one apply:
   - `host_job_cap_mib` at its committed default, 21616 MiB (`infra/services/variables.tf`). The backup and restore add three containers that reserve 64 MiB each, 192 MiB in all: `postgres_restore_fetch` in the postgres task and `postgres_backup_dump` and `postgres_backup_upload` in the backup service. The default leaves room for every optional service, these three included. The output `host_job_memory_mib` in `infra/services/outputs.tf` refuses a cap that does not fit the memory that the services leave.
   - `postgres_backup_enabled` and `postgres_restore_enabled`.
   - The three role Amazon Resource Names (ARNs) from the IAM output `restore_after_teardown_roles`.
   - `postgres_backup_bucket_name`.
   - `catalog_setup_task_role_arn` from the IAM output `host_catalog_setup_role`. Without the catalog setup one-shot, a start that restored a database cannot restore the catalog and says so.
6. Apply the services stack. The same apply registers the one-shot task definition `postgres_final_backup` for the final dump at stop. It needs no IAM change, because the project user may already run tasks of the project's families and pass the backup role.
7. Start the host:

   ```sh
   bash scripts/host.sh start
   ```

8. Wait for the first backup: 15 minutes plus the dump time.

To check the result, look for a marker in `pg_backups/complete/` in the data bucket.

## Drill (first live proof)

1. Wait for one marker.
2. Stop the host.
3. Move the postgres data folder aside on a scratch host or delete the data volume in a test project. Never do this to the live volume without approval.
4. Run `host_session start`.
5. Read the `restored database` lines in the postgres log.
6. Read the `catalog_restored` line of the start or run `catalog-setup restore --dry-run`.
7. Compare the counts of tables in Polaris with the last catalog backup.

## Proof against a real server

`python -m scripts.infrastructure.run_postgres_backup_e2e` runs every script against stand-ins and is part of the configuration checks.

`python -m scripts.infrastructure.run_postgres_restore_real_e2e` runs the same scripts against real PostgreSQL 17 programs. It dumps the databases, wipes them, restores them and compares a hash of every table. It is a heavy run: read its docstring for the programs it needs. It starts its own disposable server in a private temporary folder, on a Unix socket in that folder only. It changes nothing else: every command gets only the connection settings of that server and every libpq setting of the caller's shell is dropped.

The data folder of that server is the marker that sessions check. These sessions check the data folder in that same session before they change anything: every `psql` session of the proof, the session that creates its `polaris` database and every `psql` session of `pg_databases.sh` (the roles session and each statement, through `PG_REQUIRE_DATA_DIRECTORY`). The scripts run with `sh -e`, as the task definitions run them, so the first refusal stops them. One session checks the folder before each script. The `pg_restore` sessions of `pg_databases.sh`, the `pg_dump` sessions of `pg_backup_dump.sh` and the `pg_isready` probe cannot check it: they reach only the private socket.

`python -m scripts.infrastructure.postgres_restore_real_cases` proves that the connection settings of the caller, another server that answers and a later session that reaches another server change nothing. The cases also prove that no case touches the restore or backup folder of the caller.

## Limits

- A bucket rule expires backups after 30 days. A project idle for more than 30 days has none left.
- The dump container of the `postgres_backup` service writes a dump every six hours while the host is on, so a restore returns the state of the last completed set.
- The MLflow and OpenMetadata routes in steps 5 and 6 of [How start restores](#how-start-restores) are unproven against the live servers.
- The catalog restore step is proven against a stand-in Polaris and stand-in snapshots and by policy evaluation of the task role. It is unproven against the live Polaris and the live data bucket.
- The newest snapshot of a folder is the one that Amazon Simple Storage Service (S3) stored last, because a run ID holds no time. Under the task role the step reads only the three backup folders. It writes nothing to S3.
