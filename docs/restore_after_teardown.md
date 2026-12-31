---
title: Restore after a teardown
description: What the host backs up, how a start restores an empty volume, the owner steps to enable it and the drill.
last_updated: 2026-12-29
---

# Restore after a teardown

After a teardown or the loss of the host data volume, `host_session start` restores the state that matters with no hand steps, once the owner steps below are done. Creating the data volume from a snapshot stays a [manual step](#start-on-a-data-volume-from-a-snapshot). Airflow logs and Grafana edits are not restored.

## Contents

- [What is kept](#what-is-kept)
- [How the backup runs](#how-the-backup-runs)
- [Final dump at stop](#final-dump-at-stop)
- [How start restores](#how-start-restores)
- [Start on a data volume from a snapshot](#start-on-a-data-volume-from-a-snapshot)
- [Update an older services stack](#update-an-older-services-stack)
- [Start with new databases](#start-with-new-databases)
- [Sign-in on the host](#sign-in-on-the-host)
- [Enable the backup and restore (owner order)](#enable-the-backup-and-restore-owner-order)
- [Drill (first live proof)](#drill-first-live-proof)
- [Proof against a real server](#proof-against-a-real-server)
- [Limits](#limits)

## What is kept

- **Postgres:** the backup dumps each database that holds tables (`polaris`, `airflow`, `mlflow`, `mlflow_auth` and `openmetadata_db` where they exist) with `pg_dump -Fc`. It uploads each dump to `pg_backups/<DATABASE>/<UTC>.dump` in the data bucket, where `<DATABASE>` is the database name and `<UTC>` is the dump time in Coordinated Universal Time (UTC). When an upload fails or stops half way, the next try sends the whole set again under `<UTC>-2` and the last one under `<UTC>-3`, so it never meets an object of the earlier try. After three tries the set is set aside.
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
- `stop` skips the dump and reports `final_backup_skipped` in two cases. The first case is a stack that plans no `postgres_final_backup` task, because the backup is disabled or the services apply that adds the task is not done. The second case is a running task whose postgres setup is not complete or that has an older task definition than the service, because a dump of databases that did not get their restore would hide the older sets.
- The cleanup of a failed `start` takes the same dump, within 900 seconds, only when the services became stable and never with `--keep-on`.
- The next `start` sets the backup service back to one task.
- **Checked revision and task binding:** before `stop` touches the backup service, it reads the registered `postgres_final_backup` task definition. It compares the dump and upload scripts in it with the files of the checkout. A definition that was applied before a change of the scripts reports `final_backup_failed` ("apply the services stack") and takes no dump. The host still stops. The launch names that revision, not the family name, so ECS cannot start a newer revision that was not checked. The launch also gives both containers a new task ID (`PG_BACKUP_TASK_ID`). The dump step writes the ID into `last_result.json`, which it publishes whole under a temporary name and renames. The upload step takes only the set that this result file names. It refuses a result file of another task. A task that stops without an exit code for both containers is not reported as taken.

### Known limits of the final dump

These are recorded limits, not open defects. The operating rule is **one host sheet at a time**: one `host_session` command runs against the host at a time. No release of the model API and no apply runs during a start or refresh. No job is launched while the host stops. The final dump holds no launch lock and takes no lease, so it does not cover these cases. They wait for the end of the project with the other hardening.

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
3. `postgres_databases` creates the roles. While monitoring is on, that includes `postgres_exporter` with its `pg_monitor` grant and its limit of three connections. A database that has data is never touched. A missing database that has a dump is restored in one transaction into `<DATABASE>__restore`, checked against the table list of the dump and renamed only after every database passed. A missing database with no dump is created empty, as before.
   - `polaris` exists empty from the image, so it is restored in place in one transaction. A swap is not safer: the Polaris service may hold sessions on `polaris`. A swap would have to end them and could replace tables that the service made in the meantime.
   - The Polaris service and its bootstrap sign in as `polaris_service`, with the password in the parameter `polaris_db_password`. The administrator `polaris` stays with the postgres and backup tasks. On every start the script takes every administrator right from `polaris_service`, limits it to 50 connections and gives it the schema `polaris_schema` with its tables. One transaction changes the owners after the restore, because a dump brings the owners of its time back. A table that stays locked for 30 seconds stops the setup by name and no owner changes. The next `start` repeats the step.
   - The script closes the database `postgres`, which holds the owed ID, to every service account. It refuses the setup when `polaris_service` has more rights or an object of `polaris_schema` has another owner.
   - An older services revision still runs on such a volume, because it signs in as the administrator. It cannot restore a dump made after this change onto an empty volume: the role `polaris_service` is missing there and the restore is refused. Create the role by hand (`CREATE ROLE polaris_service`) or apply the newer revision.
   - The same script runs while restore is off. It then looks for no dump and creates every missing database empty. No fetch container runs. The script ends with the same closing line.
   - The local catalog (`python -m scripts.lakehouse.catalog up`) gives its Polaris the same limited account. The health check of its database container runs the same script on every start, with restore off. When a catalog from before a change of `docker-compose.yaml` still runs, `up` refuses by name: run `down` first, then `up`.
4. `host_session start` does not call the services stable until the fetch container and the databases container of its own deployment both end with exit code 0. For every service, `start` and `refresh` count only the deployment that their own call started. When ECS shows another one until the limit, the command ends and names that service. Then run the command again. A pending or running container is not completion. A task of an older task definition, a task without the databases container, a task whose server container does not run and an empty list of database tasks are not completion either. After `start` has read the setup log, it reads the service states again and reports the counts of that answer. A service that is not settled in that answer starts the check again. `start` waits until its limit and then names the last state that it saw. A failed fetch or restore ends `start`, which names what failed and turns the host off. With `--keep-on` the host stays on.
   - A failed setup does not undo what it finished. Each restore is one transaction, so no database is half-restored. After a failed fetch, nothing was restored. After a failed restore, `polaris` can already be restored in place. Databases that were renamed or created empty before the failure are visible too. Correct the cause and run the command again: the setup leaves every database that has data as it is and sets up the others.
   - The setup counts the tables of `polaris` only after its restore in place is stored. When the reason names a wrong number of tables in `polaris`, look at that database before you run the command again, because the next setup leaves it as it is.
   - ECS can stop a database task and start another one in the same deployment. Only the one task that ECS wants to run can finish the setup. The failed setup of a stopped task does not end the command: `start` and `refresh` keep its container and its exit code. When the setup of two tasks failed and no other task finished it, the command ends.
   - The error of a failed command names every failed setup at once: the end of the task ID, the container and the exit code. The command reads the logs for the reasons last, for up to 120 seconds in total. By then a failed `start`, `session` or `stop` has turned the host off and verified that. The exception is `--keep-on`: `start --keep-on` leaves the host on, as `refresh` always does. Both read the logs right after the error. A healthy new task or the end of the host therefore never waits for a log.
   - Each reason is a line of its own, `<COMMAND> reason: task <ID>, container <NAME>: <TEXT>`. The text is the refusal line when a read of the log showed one. Every other text says only what the command read and when, never what the log holds, because a line can reach the log after the last read. `the read of its log that began at <UTC TIME> showed no refusal line` names the newest read that succeeded. The last error line of that read follows, if there is one. `a later read failed` follows when that happened. `no read of its log succeeded` means that every read failed or found no log. A text without a refusal line is therefore not the whole reason: read the log of the named task and container.
   - The command reads no log after Ctrl+C or SIGTERM. It also reads none when the host-off is not verified. The error still names the task and the container, so you can find the log. That holds for a signal during the wait for the services too: its error names the signal and every setup that the command had seen fail by then. The error about empty databases also names a setup that failed before the task that finished. The record of a `session` holds the error without the reasons.
   - `start` and `refresh` check the replies of four ECS operations (`scripts/infrastructure/ecs_answers.py`): `update-service` with a new deployment, `describe-services`, `list-tasks` and `describe-tasks`. A reply that lacks a field or that does not answer exactly what was asked is an error that names the call and the field. In a wait, three failed polls in a row end the command.
   - `start` and `refresh` go on only when the setup log says that the database `polaris` has data or was restored. They accept only the whole lines of `pg_databases.sh` that say so. With every other log they fail with the reason that the databases are empty, before they launch a reload. That is the case on a new data volume with no completed backup. It is also the case on a new data volume while restore is off, because no backup is looked for then. `start` takes no final dump of the empty databases. When you want empty databases, see [Start with new databases](#start-with-new-databases).
   - The AWS CLI sends a call again after a broken connection, so one command can start more than one deployment of a service. Only the last one counts. When the last one stops an earlier database task in the middle of its setup, its own database task does the setup again: `pg_databases.sh` drops each unfinished `<DATABASE>__restore` and restores it from the dump. An unfinished restore in place leaves `polaris` empty, because it is one transaction.
   - `start` requests every service before the database setup has ended. A restore that takes several minutes can therefore fail the deployment of a service that needs the databases. The command then ends and names that service. Run the start again: it finds the restored databases.
   - Another database that is created empty does not stop `start`. That happens when a service was just switched on.
   - Every service must want at least one task. `start` and `refresh` name a service with a wanted count of zero as not settled.
   - The databases container ends its log with the line `postgres_databases: setup complete, catalog recovery owed <ID or none>`. A log that cannot be read to that line does not count. `start` and `refresh` read it again for 180 seconds and then fail with that reason. The owed ID stays on the data volume, so nothing is lost. This holds while restore is off too. Closing lines that name different values are refused. The same line twice is accepted, because the log service can store a line twice.
   - A services stack that was applied before the script printed this line fails in the same way. See [Update an older services stack](#update-an-older-services-stack).
5. After the services are stable, the `mlflow_user` task creates or checks the model application programming interface (API) user and its READ grants.
   - It covers each type that the model API serves, also before the type's first training run. It stores READ on the registered model by name, so the first promoted version is readable at once. It creates a missing experiment empty, because a grant needs the experiment's ID.
   - It refuses a stored password that the existing user does not accept.
   - It refuses a DENY grant, on a model, on an experiment and on an experiment in the trash.
   - It ends at its run deadline even when a closing response stalls. It never reports the account ready after a refusal.
   - When the model API login is not stored, the task checks nothing and exits with code 3. The host session then reports `mlflow_user_skipped` instead of ready. The start goes on.
   - The serving secrets tool runs the same check, from `infra/services/scripts/mlflow_user.py`, after it creates the secrets.

   After the online store reload of step 6, the OpenMetadata bootstrap checks the search index:
   - It starts one search reindex when the catalog has tables and the index is empty. Then it waits until the index holds at least as many documents as the catalog has tables.
   - When the index is complete, the log of the `openmetadata_bootstrap` container holds one line with both counts and a digest. Every successful run prints it, also when no reindex was needed:

     ```text
     openmetadata_persistent_bootstrap: tables=<N> documents=<M> names_sha256=<DIGEST>
     ```

   - The digest is the SHA-256 of the sorted full table names, each with a line end. The line holds no name.
   - A catalog without tables starts no reindex and needs no document. Its line holds `tables=0` and the documents that the index still has, for example `tables=0 documents=4` when old documents are left.
   - A table that is added or deleted while the bootstrap reads the table list makes it read the list once more. A second change fails the bootstrap.
   - The bootstrap fails when the index is not complete 300 seconds after the bootstrap began. The error names the search index, the time limit and both counts. When the last search was refused, the error gives its HTTP status instead of the document count.
   - An answer of the search service without a count is an error and never counts as an empty index. An answer that names a timeout or a failed shard covers only a part of the index. Before a reindex it fails the bootstrap. During the wait the bootstrap asks again.
   - `start` and `refresh` then report `openmetadata_bootstrap_failed` and end well. The host stays on. Every required load is done before the bootstrap starts. Run `refresh` to repeat the bootstrap. When the log holds `search reindex started`, first wait until the application `SearchIndexingApplication` has ended in OpenMetadata, because `refresh` deploys OpenMetadata again and that ends a running reindex.
6. `start` launches the catalog restore before the online store reload when a catalog recovery is owed. A restore of a database owes one until its recovery is recorded as done. The option `--catalog-recovery` owes one too.
   - Before restored data can be seen, the databases container stores a new ID in the table `catalog_recovery_owed` of the database `postgres`. That database is on the data volume and in no dump. Every later setup prints the ID in its last log line.
   - A refused setup puts the former ID back when the server shows that no restored data is visible. In every other case the new ID stays. A setup that is killed also keeps the new ID. The next `start` then runs one recovery more than needed, which is safe.
   - After a successful recovery, `start` writes that ID to `lakehouse/host_state/catalog_recovery_done.json` in the data bucket. A recovery is owed while the two IDs differ. A done record that is missing or cannot be read repeats the recovery. Repeating it is safe.
   - The next `start` therefore finds an owed recovery after a command that was killed, after a rollout that failed and after a restore in a task that ECS started by itself.
   - A recovery counts as not owed only when two things are true. The closing line says `none` or prints the ID that is recorded as done. No marker of `--catalog-recovery` is in the bucket. When the setup was not read, `start` fails with that reason.
   - A volume that was restored before this record existed has no ID, so its closing line says `none`. Give `--catalog-recovery` once for such a volume.
   - The restore is the `restore` step of `aws_catalog_setup`, the catalog setup one-shot. It runs on the host under its own role with the root credential.
   - It reads the newest post-commit snapshot `catalog_committed_<RUN>.json` of the gold, silver and features folders from the data bucket, never the pre-commit `catalog_backup_<RUN>.json`.
   - It registers absent tables. It advances tables whose catalog file is older. It checks that every table resolves to the committed snapshot.
   - `start` and `refresh` report an owed recovery as `catalog_recovery_owed`.
   - A failure fails `start`. What the command read about its reason follows in the same way, after the host is off or, with `--keep-on`, right after the error. A folder with no snapshot contributes nothing.

You can also run the catalog restore by hand once the host is on and the services are stable. Run it first with `--dry-run`, then again without `--dry-run`:

```sh
python -m scripts.infrastructure.host_session catalog-setup restore --dry-run
```

`host_session refresh` also redeploys Redis, which keeps no snapshot. It reloads the online store after the services are stable, with the same launch as `start`. It does not run the catalog restore: when it reports `catalog_recovery_owed`, the next `start` runs it.

## Start on a data volume from a snapshot

The databases of such a volume have data, so nothing is restored and no log line shows that the catalog may be older than S3. After you created the data volume from a snapshot, start the host with the option that runs the catalog restore anyway:

```sh
bash scripts/host.sh start --catalog-recovery
```

- The restore only advances tables whose catalog file is older, so you can run it again.
- `start` writes the marker `lakehouse/host_state/catalog_recovery_pending.json` to the data bucket before it turns the host on and removes it after the restore. No owed ID shows this request, so the marker lets the next `start` finish it. When the marker cannot be written, `start` stops there and the host stays off.
- Compare the `tables=` line of this start with the last one before the snapshot, as in the last step of the [drill](#drill-first-live-proof).
- The move of the data volume to the project key does not need the option: it takes its snapshot while the host is off. Nothing is published before the next start.

## Update an older services stack

The databases script of an older services stack does not print the closing line. `start` then ends after 180 seconds with a message that names this order:

1. Turn the host on and leave it on. This command ends with that message, which is expected here:

   ```sh
   bash scripts/host.sh start --keep-on
   ```

2. Apply the services stack. The postgres task then runs the new script.
3. Run the catalog restore once when the older setup may have restored the databases of this data volume. The older setup recorded no owed ID, so nothing else shows it:

   ```sh
   bash scripts/host.sh start --catalog-recovery
   ```

   Run `bash scripts/host.sh start` instead when the older setup restored nothing.

## Start with new databases

`start` refuses empty databases, because they can mean that the data volume was lost. It does so while restore is on and while it is off. The first start of a new account has no backup yet. It has a command of its own, which also puts the first code on the host ([the first start](bootstrap.md#part-5-the-first-start)). For a new data volume that you want empty, give the option that accepts empty databases:

```sh
bash scripts/host.sh start --new-databases --keep-on
```

- The option skips only this refusal. When a completed backup exists, `start` still restores it. A failed setup still fails.
- The catalog does not exist yet, so the online store cannot be reloaded. When the databases setup says that the database `polaris` is empty, `start` leaves out the reload and the OpenMetadata bootstrap. It ends in success, leaves the host on and prints `catalog_absent` with the next commands.
- Run the printed commands in their order while the host is on: `bootstrap --again --keep-on`, `catalog-setup catalog`, one `catalog-setup principal` for each identity and `start --catalog-recovery`. The last one follows the last `catalog-setup` step at once. No start waits for a features run: until the first one has published, the reload loads nothing and `start` ends in success with the line `features_tables_absent`.
- The reload accepts the missing table of runs only when the catalog answers that it does not exist and answers for its namespace. Every other error fails the start. A set that already has a Production model was published before. Its missing table is then lost and the start fails with that reason.
- Every other failure of this start is a real one. `--keep-on` leaves the host on. Read the failure, run `bash scripts/host.sh stop` and then the same command again.
- When the host stopped after the bootstrap and before the `catalog-setup` step for `features`, run the same command again. The database `polaris` then has data, so this start tries the reload. It fails there with the host on, because the reader or the namespace does not exist yet. Go on with the first command that is still open.
- A `stop` before the bootstrap reports `final_backup_failed`, because the dump refuses a database with no table. The host goes off all the same and the databases stay on the data volume.

## Sign-in on the host

PostgreSQL asks for the password of the account on every connection to `127.0.0.1:5432`. The services share the network of the host, so a server that trusts loopback would let each of them sign in as the administrator.

- **Rules:** the `postgres` container starts through `infra/services/scripts/pg_start.sh`. On every start it writes two fixed rules to the file that `PG_HBA_FILE` names, outside the data volume. The server reads only that file. The socket inside the container needs no password.
- **Older volume:** the volume keeps its own `pg_hba.conf`, which trusts loopback. Only a services revision before this one reads that file.
- **Way back:** an earlier services revision runs on the same volume with no extra step. On an older volume it trusts loopback again, as it did before.
- **Refused start:** when the rules file cannot be written, the server does not start. The log of the `postgres` container holds `pg_start: refused: the rules file <PATH> cannot be written`. When the server cannot use the file, the log holds `could not load <PATH>`.

When the setup has no connection to the server as the administrator, it fails. `start` then stops with this reason:

```text
postgres_databases: setup refused: the administrator session ended without a connection (psql exit 2). If the text above says password authentication failed, the parameter postgres_password does not hold the password of this data volume
```

The text above it in the log of the `postgres_databases` container names the cause. For `password authentication failed for user "polaris"`, put the password of the data volume back in the parameter and run `start` again. A new value in the parameter does not change the password in the database. The project has no command that sets it in the database.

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
7. Start the host. The first start of a new account has [a command of its own](bootstrap.md#part-5-the-first-start):

   ```sh
   bash scripts/host.sh start
   ```

8. Wait for the first backup: 15 minutes plus the dump time.

To check the result, look for a marker in `pg_backups/complete/` in the data bucket.

## Drill (first live proof)

1. Wait for one marker.
2. Run `bash scripts/host.sh refresh`. Save the `tables=` line from the log of the `openmetadata_bootstrap` container. Go on only when that log ends with `ready` and `tables` is above zero, because an empty catalog starts no reindex and proves nothing. Start no metadata run until the drill ends, because a new table changes the line.
3. Stop the host. The final dump holds the catalog that the saved line describes. Go on only when `stop` reports `final_backup_taken`.
4. Move the data folders `postgres` and `opensearch` aside on a scratch host or delete the data volume in a test project. Good names are `postgres_before_drill` and `opensearch_before_drill`. Never do this to the live volume without approval. Move both folders: with the old `opensearch` folder in place, the index is not empty and no reindex runs.
5. Run `host_session start`. It creates both folders again, empty.
6. Read the `restored database` lines in the postgres log.
7. Read the `catalog_restored` line of the start or run `catalog-setup restore --dry-run`.
8. Compare the counts of tables in Polaris with the last catalog backup.
9. Read the log of the `openmetadata_bootstrap` container. It holds `search reindex started`, then the `tables=` line and ends with `ready`. The restore is proven for OpenMetadata when `tables` and `names_sha256` equal the saved values and `documents` is at least `tables`. The drill has failed when `start` reports `openmetadata_bootstrap_failed`.

To undo the drill on a scratch host:

1. Stop the host.
2. Move the new folders `postgres` and `opensearch` aside, for example to `postgres_drill` and `opensearch_drill`. An old folder that you move back while the new one is in place lands inside the new one.
3. Move the old folders back to `postgres` and `opensearch`.
4. Start the host. This start can run one catalog recovery more than needed, which is safe.
5. Compare the new `tables=` line with the saved one. Delete the two drill folders only when both lines are equal.

## Proof against a real server

`python -m scripts.infrastructure.run_postgres_backup_e2e` runs every script against stand-ins and is part of the configuration checks.

`python -m scripts.infrastructure.run_postgres_restore_real_e2e` runs the same scripts against real PostgreSQL 17 programs. It dumps the databases, wipes them, restores them and compares a hash of every table. It is a heavy run: read its docstring for the programs it needs. It starts its own disposable server in a private temporary folder, on a Unix socket in that folder only. It changes nothing else: every command gets only the connection settings of that server and every libpq setting of the caller's shell is dropped.

The data folder of that server is the marker that sessions check. Every `psql` session of the proof checks the data folder in that same session before it changes anything, except the sessions of `polaris_service`. Every `psql` session of `pg_databases.sh` does the same through `PG_REQUIRE_DATA_DIRECTORY`: the roles session and each statement. The sessions of the proof include the one that creates its `polaris` database and the one that holds a lock while it runs `pg_databases.sh`. Only the sessions of `polaris_service` check the identifier of the database cluster instead, in that same session before their statement. The account `polaris_service` may not read the data folder. A session that checks the data folder reads the identifier just before. The scripts run with `sh -e`, as the task definitions run them, so the first refusal stops them. One session checks the folder before each script. The `pg_restore` sessions of `pg_databases.sh`, the `pg_dump` sessions of `pg_backup_dump.sh` and of the proof itself, the `pg_isready` probe and the `pgbench` sessions cannot check either marker: they reach only the private socket. The `pgbench` run opens one session more than the limit of `polaris_service` and sends no statement before one of them is refused.

`python -m scripts.infrastructure.postgres_restore_real_cases` proves that the connection settings of the caller, another server that answers and a later session that reaches another server change nothing. The cases also prove that no case touches the restore or backup folder of the caller.

## Limits

- A bucket rule expires backups after 30 days. A project idle for more than 30 days has none left.
- The dump container of the `postgres_backup` service writes a dump every six hours while the host is on, so a restore returns the state of the last completed set.
- The MLflow and OpenMetadata routes in step 5 of [How start restores](#how-start-restores) are unproven against the live servers.
- The `tables=` line proves the names of the catalog's tables and the number of documents in the search index. It does not compare the names in the index.
- The bootstrap starts a reindex only for an empty index. When a stopped reindex left a part of the documents, every run waits and fails at its deadline. Run the application `SearchIndexingApplication` in OpenMetadata, wait until it has ended and then run `refresh`.
- The time that a full reindex takes on the host is not measured. The limit of 300 seconds leaves room in the 1,500 seconds of `start` and `refresh` for the slowest launch of the bootstrap task.
- The catalog restore step is proven against a stand-in Polaris and stand-in snapshots and by policy evaluation of the task role. It is unproven against the live Polaris and the live data bucket.
- The newest snapshot of a folder is the one that Amazon Simple Storage Service (S3) stored last, because a run ID holds no time. Under the task role the step reads only the three backup folders. It writes nothing to S3.
