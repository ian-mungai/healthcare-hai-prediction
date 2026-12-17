#!/bin/sh
# The database checks of the Airflow metadata migration rehearsal (docs/airflow_metadata_migration.md). It only reads, with psql and the caller's PG* settings.
#   check before <database>                the database is at the FAB revision of Airflow 3.4.0 and has no ab_user.token_generation
#   check migrated <database> <untouched>  the database is at the FAB revision of Airflow 3.4.1, has the column and keeps the core revision and the user count
#                                          of <untouched>, a restore of the same backup that must pass check before
set -eu

before=02ca36b0235b
after=20f2f9e27083

fail() {
  echo "airflow_migration_rehearsal: $1" >&2
  exit 1
}

read_from() {
  psql -X -v ON_ERROR_STOP=1 -At -d "$1" -c "$2" || fail "the database $1 cannot be read"
}

column_of() {
  read_from "$1" "SELECT data_type || '|' || is_nullable || '|' || coalesce(column_default, '') FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'ab_user' AND column_name = 'token_generation'"
}

check_before() {
  fab=$(read_from "$1" "SELECT version_num FROM alembic_version_fab")
  [ "$fab" = "$before" ] || fail "$1: alembic_version_fab is $fab, expected $before"
  column=$(column_of "$1")
  [ -z "$column" ] || fail "$1: ab_user.token_generation exists ($column), so the database is not as Airflow 3.4.0 left it"
  core=$(read_from "$1" "SELECT version_num FROM alembic_version")
  [ -n "$core" ] || fail "$1: alembic_version holds no core revision"
  echo "PASS $1 is before the migration: alembic_version_fab $fab, no ab_user.token_generation, core revision $core"
}

check_migrated() {
  check_before "$2"
  reference_core=$core
  reference_rows=$(read_from "$2" "SELECT count(*) FROM ab_user")
  fab=$(read_from "$1" "SELECT version_num FROM alembic_version_fab")
  [ "$fab" = "$after" ] || fail "$1: alembic_version_fab is $fab, expected $after"
  column=$(column_of "$1")
  [ -n "$column" ] || fail "$1: ab_user.token_generation is absent"
  [ "$column" = "integer|NO|0" ] || fail "$1: ab_user.token_generation is $column, expected integer|NO|0"
  core=$(read_from "$1" "SELECT version_num FROM alembic_version")
  [ "$core" = "$reference_core" ] || fail "$1: the core revision is $core, the untouched database has $reference_core"
  rows=$(read_from "$1" "SELECT count(*) FROM ab_user")
  [ "$rows" = "$reference_rows" ] || fail "$1: ab_user has $rows rows, the untouched database has $reference_rows"
  echo "PASS $1 is migrated: alembic_version_fab $fab, ab_user.token_generation $column, core revision $core, $rows ab_user rows"
}

case "${1:-} ${2:-} $#" in
  "check before 3") check_before "$3" ;;
  "check migrated 4") check_migrated "$3" "$4" ;;
  *) fail "usage: check before <database> | check migrated <database> <untouched database>" ;;
esac
