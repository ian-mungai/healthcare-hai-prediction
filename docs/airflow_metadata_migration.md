---
title: Airflow metadata migration
description: The rehearsal, rollout order and rollback order for the schema change of Airflow 3.4.0 to 3.4.1.
last_updated: 2026-12-16
---

# Airflow metadata migration

Airflow runs `airflow db migrate` when it starts. From 3.4.0 to 3.4.1 the core schema does not change and the FAB provider goes from 3.10.2 to 3.12.0. That adds the column `ab_user.token_generation` and moves `alembic_version_fab` from `02ca36b0235b` to `20f2f9e27083`. The new image therefore changes the live database on its first start. It is deployed only after a verified backup and a passing rehearsal on that backup.

A rollback is the data volume of before the upgrade plus the prior image. Never run `airflow db downgrade` and never start the 3.4.0 image on the migrated database. On 3.4.0, `airflow db check` only tests the connection and passes on the migrated database, so it is no evidence that 3.4.0 can run there. `airflow db check-migrations` and `airflow db migrate` are the commands that refuse it.

## Parts

- `python -m scripts.infrastructure.airflow_migration_rehearsal` writes `airflow.dump` of one named, completed backup set to an empty folder. It checks the set as a host start does and never takes another set.
- `scripts/infrastructure/airflow_migration_rehearsal.sh` checks a restored database before and after the migration. It only reads.
- `python -m scripts.infrastructure.run_airflow_migration_rehearsal_e2e` runs the rehearsal block below against a Docker stand-in and a disposable local PostgreSQL. It runs no container and no Airflow image.

## Rehearse on the real images

The block below is the whole rehearsal. Set its first two values, then run it in Bash from the repository root. It needs Docker.

- `SOURCE` is the run ID of the backup's completion marker. `BUCKET` is the data bucket. The fetch reads S3 with your AWS credentials. The rollout requires this form.
- `SOURCE='seed'` lets the 3.4.0 image make the database instead, to try the rehearsal before a live backup exists. It needs no AWS access, reads no `BUCKET` and does not replace the run on the live backup.

What it uses:

- One Postgres container, run with `--rm`, `--network none` and its data folder in memory. It holds the server and both restored copies of the dump.
- One Airflow container at a time, also run with `--rm`, first 3.4.1 and then 3.4.0. It shares nothing with the host or another container but the network namespace of the Postgres container (`--network container:<ID>`), so the only server it can reach is that one.
- No named volume, no user-defined network and no mount of a host folder. The server trusts every connection. Nothing outside the two containers can connect to it.
- One new temporary folder that only its owner can read, for the fetched dump.

Every command after a `docker run` names the container by the ID that the `docker run` returned. At the end, also after a failure, each container is removed with `docker rm -f <ID>`, its absence is confirmed with `docker container inspect <ID>` and the temporary folder is removed. A container that is not confirmed removed makes the rehearsal exit nonzero and print its ID. Nothing is ever removed by name.

```bash
(
  set -euo pipefail
  SOURCE='<RUN>'
  BUCKET='<DATA_BUCKET>'
  PG_IMAGE=postgres:17@sha256:d74eeac9a635390a49bc21bd49fccd973de707e2a53a76ac49b552b8712ec46f
  OLD=apache/airflow@sha256:818f94affc5bd7ce0be0cc04f2ace09aa8382e65190a73a08881229ff32700cb
  NEW=apache/airflow@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7
  NAME="hai_airflow_rehearsal_$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
  FOLDER=""
  PG_ID=""
  CLI_ID=""
  DONE=""

  remove_container() {
    local id=$1 output
    timeout 120 docker rm -f "$id" >/dev/null 2>&1 || true
    for _ in 1 2 3 4 5; do
      if ! output=$(timeout 30 docker container inspect "$id" 2>&1) && grep -qiE "no such (container|object): *$id" <<<"$output"; then return 0; fi
      sleep 1
    done
    echo "FAIL the container $id is not confirmed removed. Remove it with: docker rm -f $id" >&2
    return 1
  }
  on_exit() {
    local status=$?
    trap - EXIT
    if [ -n "$CLI_ID" ]; then remove_container "$CLI_ID" || status=1; fi
    if [ -n "$PG_ID" ]; then remove_container "$PG_ID" || status=1; fi
    if [ -n "$FOLDER" ] && ! rm -rf -- "$FOLDER"; then
      echo "FAIL the folder $FOLDER is not removed" >&2
      status=1
    fi
    [ -n "$DONE" ] || status=1
    if [ "$status" = 0 ]; then echo "REHEARSAL PASSED, source $SOURCE"; fi
    exit "$status"
  }
  trap on_exit EXIT

  pg() { timeout 300 docker exec --env PGUSER=polaris --env PGDATABASE=polaris "$PG_ID" "$@"; }
  check() { pg sh /tmp/airflow_migration_rehearsal.sh check "$@"; }
  start_airflow() {
    CLI_ID=$(timeout 120 docker run --detach --rm --pull never --name "${NAME}_airflow" --network "container:$PG_ID" --entrypoint sleep "$1" 3600) || {
      echo "FAIL docker run returned no container ID for ${NAME}_airflow or could not start it" >&2
      return 1
    }
  }
  stop_airflow() {
    remove_container "$CLI_ID"
    CLI_ID=""
  }
  airflow_on() {
    local database=$1
    shift
    timeout 600 docker exec --env COLUMNS=400 --env AIRFLOW__CORE__LOAD_EXAMPLES=false \
      --env "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow@127.0.0.1:5432/$database" "$CLI_ID" /entrypoint "$@"
  }
  refuses() {
    local reason=$1 output
    shift
    if output=$("$@" 2>&1); then echo "FAIL the command was not refused: $*"; return 1; fi
    if ! grep -F -- "$reason" <<<"$output"; then printf '%s\nFAIL the command failed for another reason than: %s\n' "$output" "$reason"; return 1; fi
    echo "PASS refused with: $reason"
  }

  FOLDER=$(mktemp -d "${TMPDIR:-/tmp}/hai_airflow_rehearsal.XXXXXXXX")
  if [ "$SOURCE" != seed ]; then
    timeout 960 .venv/bin/python -m scripts.infrastructure.airflow_migration_rehearsal --run "$SOURCE" --bucket "$BUCKET" --output "$FOLDER"
  fi
  for image in "$PG_IMAGE" "$OLD" "$NEW"; do timeout 900 docker pull --quiet "$image"; done

  PG_ID=$(timeout 120 docker run --detach --rm --pull never --name "${NAME}_postgres" --network none --tmpfs /var/lib/postgresql/data \
    --env POSTGRES_USER=polaris --env POSTGRES_DB=polaris --env POSTGRES_HOST_AUTH_METHOD=trust "$PG_IMAGE") || {
    echo "FAIL docker run returned no container ID for ${NAME}_postgres or could not start it" >&2
    exit 1
  }
  timeout 90 docker exec "$PG_ID" sh -c 'until pg_isready -h 127.0.0.1 -U polaris -d polaris; do sleep 1; done'
  timeout 60 docker cp scripts/infrastructure/airflow_migration_rehearsal.sh "$PG_ID:/tmp/airflow_migration_rehearsal.sh"
  pg psql -X -q -v ON_ERROR_STOP=1 -c 'CREATE ROLE airflow LOGIN'

  if [ "$SOURCE" = seed ]; then
    pg createdb -O airflow seed
    start_airflow "$OLD"
    airflow_on seed db migrate
    stop_airflow
    pg pg_dump -Fc -f /tmp/airflow.dump seed
  else
    timeout 300 docker cp "$FOLDER/airflow.dump" "$PG_ID:/tmp/airflow.dump"
  fi
  for database in airflow_new airflow_untouched; do
    pg createdb -O airflow "$database"
    pg pg_restore --exit-on-error --single-transaction --dbname="$database" /tmp/airflow.dump
  done
  check before airflow_new

  start_airflow "$NEW"
  airflow_on airflow_new db migrate
  check migrated airflow_new airflow_untouched
  airflow_on airflow_new db check-migrations --migration-wait-timeout 30
  stop_airflow

  start_airflow "$OLD"
  airflow_on airflow_untouched db check-migrations --migration-wait-timeout 30
  refuses "still unapplied migrations" airflow_on airflow_new db check-migrations --migration-wait-timeout 15
  refuses "Can't locate revision" airflow_on airflow_new db migrate
  check migrated airflow_new airflow_untouched
  stop_airflow
  DONE=1
)
```

The rehearsal passed when the last line is `REHEARSAL PASSED` with the run ID of the backup. Keep the output.

## Rollout order

1. With the 3.4.0 image still deployed and no DAG run active, run `host_session stop`. It takes the final dump. Record the run ID of the completion marker it wrote. Record the ID of a completed snapshot of the host data volume that was taken after this stop: it is the pre-upgrade snapshot of the rollback. The daily snapshot schedule takes one. A snapshot by hand is an AWS resource of its own and needs the owner's approval. Leave the host off until step 4, so nothing is written after the backup and the snapshot.
2. Verify the backup by that run ID. The command checks the marker, the size and the SHA-256, prints the hash and removes its copy of the dump:

   ```bash
   (
     set -eu
     folder=$(mktemp -d)
     trap 'rm -rf -- "$folder"' EXIT
     .venv/bin/python -m scripts.infrastructure.airflow_migration_rehearsal --run <RUN> --bucket <DATA_BUCKET> --output "$folder"
   )
   ```

3. Rehearse on that run ID with the block above. If it does not end with `REHEARSAL PASSED`, stop. Nothing is deployed.
4. Record the current and the new Airflow image digest, deploy the new one and start the host with `.venv/bin/python -m scripts.infrastructure.host_session start --keep-on`. Without `--keep-on`, a start that fails stops the host, before its state can be read. The `airflow_migrate` container applies the migration and the other Airflow containers wait for it.
5. Accept the rollout when the four Airflow services are healthy and `check-migrations` passed in their logs. Start no DAG run before that. Otherwise roll back. A host that `--keep-on` left on is billed until `host_session stop` runs.

## Rollback order

These are manual steps of the existing procedure. No command of this change touches the live database. Everything written to the data volume after the pre-upgrade snapshot is lost, by every service on it.

1. Stop the host: `.venv/bin/python -m scripts.infrastructure.host_session stop`.
2. Recreate the data volume from the pre-upgrade snapshot of rollout step 1. This is the manual step of [Restore after a teardown](restore_after_teardown.md). The host's boot needs exactly one volume with the data volume's tags. Deleting the replaced volume needs the owner's approval.
3. Redeploy the recorded prior Airflow image digest.
4. Start the host.
5. Check that the FAB revision is the old one: as the Postgres superuser, `SELECT version_num FROM alembic_version_fab` on the database `airflow` prints `02ca36b0235b`.

## Limits

- What the two images do is proven only by the rehearsal above on a real Docker. The E2E proves the commands of the block and the database checks.
- The checks read the two revision tables, the new column and the `ab_user` row count. They do not compare the other tables.
- The rollback has not been run for this change.
- After a rollback, the newest completed backup set can hold the migrated database, because `host_session stop` takes a dump. Until a set taken on 3.4.0 is newer, a start on an empty data volume would restore the migrated database.
