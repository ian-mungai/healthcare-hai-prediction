#!/bin/sh
# Roles and databases of the postgres task (postgres image, `sh -ec`), with the restore of an empty database from the newest completed dump while restore is on.
# Restore is on when RESTORE_DIR names a folder: pg_restore_fetch has then written NAME.dump into it for each database that the newest completed backup holds. Without
# RESTORE_DIR no dump is looked for, and every missing database is created empty.
# PG_ROLES is "role:PASSWORD_VARIABLE ..."; the monitoring role postgres_exporter is created with a limit of three connections and holds the built-in
# read-only role pg_monitor and nothing else. The role polaris_service is the sign-in of the Polaris service and its bootstrap: every start sets its limited
# attributes, gives it the schema polaris_schema with the tables in it and nothing else, and closes the database postgres to every service account. The setup
# is refused when an object of that schema has another owner or the role has more rights. PG_DATABASES is "database:owner ..." (polaris exists from the image's first start, so it is the one database that
# may exist and be empty). For each database: one that has any relation is left as it is. A missing one with a dump is restored into NAME__restore
# (one transaction, stop at the first error), checked against the dump's table list and renamed only when every database of the set passed, so a consumer
# can never connect to half-restored data and a failure leaves each database whole or absent. An empty existing one with a dump is restored in place in
# one transaction: the Polaris service may hold sessions on it, and a swap would have to end them and could replace tables that the service made meanwhile.
# A missing one with no dump is created empty. Every restore has a deadline (RESTORE_SECONDS). The dumps are removed when done.
# A restore brings back an older catalog, so a catalog recovery is owed after it. Before restored data can be seen, the script stores a new ID in the table
# catalog_recovery_owed of the database postgres: it is on the same data volume, and no dump holds it, because PG_DATABASES never names that database.
# A setup that is refused puts the former ID back when the server shows that no restored data is visible, and keeps the new one in every other case.
# The last line it prints is "postgres_databases: setup complete, catalog recovery owed ID", with the word none in place of the ID when nothing is owed:
# host_session takes the log for whole only when it holds that line, and compares the ID with the last recovery that it completed.
# With PG_REQUIRE_DATA_DIRECTORY set (the real-server proof sets it to the data folder of the server it started), every psql session first checks, in that
# same session, that the server that answers keeps its data in that folder and runs nothing else when it does not. A pg_restore session cannot run that check.
: "${PG_DATABASES:?PG_DATABASES is not set}"
restore_dir=${RESTORE_DIR:-}
limit=${RESTORE_SECONDS:-1200}
staged=""
inplace=""
former=""
recorded=""

guarded() {
  if [ -z "${PG_REQUIRE_DATA_DIRECTORY:-}" ]; then cat; return; fi
  printf '%s\n' '\set ON_ERROR_STOP on' '\getenv required_data PG_REQUIRE_DATA_DIRECTORY' "SELECT current_setting('data_directory') = :'required_data' AS on_the_required_server \\gset" '\if :on_the_required_server'
  cat
  printf '%s\n' '\else' "DO \$\$BEGIN RAISE EXCEPTION 'the server that answered does not keep its data in PG_REQUIRE_DATA_DIRECTORY; nothing ran'; END\$\$;" '\endif'
}

sql() {
  if [ -z "${PG_REQUIRE_DATA_DIRECTORY:-}" ]; then psql -X -q -At -d "$1" -c "$2"; return; fi
  printf '%s\n' "$2" | guarded | psql -X -q -At -d "$1"
}

drop_staged() {
  for name in $staged; do sql postgres "DROP DATABASE IF EXISTS \"${name}__restore\"" || true; done
}

relations() {
  sql "$1" "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p','v','m','S','f') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'"
}

nothing_visible() {
  for name in $inplace; do
    if [ "$(sql postgres "SELECT count(*) FROM pg_stat_activity WHERE datname = '$name' AND application_name = 'pg_restore'")" != 0 ]; then return 1; fi
    if [ "$(relations "$name")" != 0 ]; then return 1; fi
  done
  for name in $staged; do
    if [ "$(sql postgres "SELECT count(*) FROM pg_database WHERE datname = '$name'")" != 0 ]; then return 1; fi
  done
}

put_former_back() {
  if [ -n "$former" ]; then sql postgres "UPDATE public.catalog_recovery_owed SET id = '$former'"; else sql postgres "DELETE FROM public.catalog_recovery_owed"; fi
}

refuse() {
  echo "postgres_databases: restore refused: $1" >&2
  if [ -n "$recorded" ] && nothing_visible; then put_former_back || echo "postgres_databases: the new owed ID stays, so the next start repeats a catalog recovery" >&2; fi
  drop_staged
  exit 1
}

# Ends a setup in which no restore is under way: the databases stay as they are and no closing line is printed, so the next start does the step again.
stop() {
  echo "postgres_databases: setup refused: $1" >&2
  exit 1
}

# The session sends the role passwords as statements, so it stops reporting its activity first: pg_stat_activity then shows no statement text of it to a role with
# pg_read_all_stats (pg_monitor includes it), which the monitoring role holds from the second start on. The connection user is the superuser, who may set it.
roles() {
  printf '%s\n' '\set ON_ERROR_STOP on' '\set VERBOSITY terse' 'SET track_activities = off;' "SET log_statement = 'none';" "SET log_min_error_statement = 'panic';" 'SET log_min_duration_statement = -1;'
  for pair in $PG_ROLES; do
    role=${pair%%:*}
    variable=${pair#*:}
    printf '%s\n' "\\getenv pw_$role $variable"
    case $role in postgres_exporter) limited=" CONNECTION LIMIT 3" ;; polaris_service) limited=" CONNECTION LIMIT 50" ;; *) limited="" ;; esac
    printf '%s\n' "SELECT 'CREATE ROLE $role LOGIN$limited' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$role') \\gexec"
    printf '%s\n' "ALTER ROLE $role PASSWORD :'pw_$role';"
    if [ "$role" = postgres_exporter ]; then printf '%s\n' "GRANT pg_monitor TO $role;"; fi
    if [ "$role" = polaris_service ]; then printf '%s\n' "ALTER ROLE $role LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 50;"; fi
  done
}

# The table of the owed recovery is in the database postgres, so no service account may connect there or create anything in it.
close_postgres() {
  sql postgres "REVOKE ALL ON DATABASE postgres FROM PUBLIC; REVOKE CREATE ON SCHEMA public FROM PUBLIC" || stop "the database postgres cannot be closed to the service accounts"
}

# One transaction: every table changes its owner or none does. A restored dump brings the owners of its time back, so this runs on every start. An index follows
# its table. An object of any other kind that polaris_service does not own is new in Polaris and needs a look, so the setup is refused.
own_polaris_schema() {
  sql polaris "BEGIN;
SET LOCAL lock_timeout = '30s';
CREATE SCHEMA IF NOT EXISTS polaris_schema;
ALTER SCHEMA polaris_schema OWNER TO polaris_service;
DO \$\$
DECLARE item record;
BEGIN
  FOR item IN
    SELECT c.oid::regclass AS relation FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'polaris_schema' AND c.relkind IN ('r', 'p') AND c.relowner <> 'polaris_service'::regrole
  LOOP
    EXECUTE format('ALTER TABLE %s OWNER TO polaris_service', item.relation);
  END LOOP;
END \$\$;
COMMIT;" || stop "polaris_schema and its tables cannot be given to polaris_service"
  others=$(sql polaris "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'polaris_schema' AND c.relowner <> 'polaris_service'::regrole") || stop "the owners of polaris_schema cannot be read"
  if [ "$others" != 0 ]; then stop "$others object(s) of polaris_schema do not belong to polaris_service"; fi
  limited=$(sql postgres "SELECT NOT r.rolsuper AND NOT r.rolcreaterole AND NOT r.rolcreatedb AND NOT r.rolreplication AND NOT r.rolbypassrls AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE m.member = r.oid) AND NOT has_database_privilege(r.oid, 'postgres', 'CONNECT') FROM pg_roles r WHERE r.rolname = 'polaris_service'") || stop "the rights of polaris_service cannot be read"
  if [ "$limited" != t ]; then stop "polaris_service has more rights than its own schema"; fi
}

owe_recovery() {
  sql postgres "CREATE TABLE IF NOT EXISTS public.catalog_recovery_owed (only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row), id uuid NOT NULL)" || refuse "the owed catalog recovery cannot be recorded"
  former=$(sql postgres "SELECT id FROM public.catalog_recovery_owed") || refuse "the owed catalog recovery cannot be read"
  recorded=yes
  sql postgres "INSERT INTO public.catalog_recovery_owed (id) VALUES (gen_random_uuid()) ON CONFLICT (only_row) DO UPDATE SET id = excluded.id" || refuse "the owed catalog recovery cannot be recorded"
}

exists() {
  found=$(sql postgres "SELECT 1 FROM pg_database WHERE datname = '$1'") || refuse "database $1: the server cannot be read"
  [ "$found" = 1 ]
}

filled() {
  count=$(relations "$1") || refuse "database $1: its relations cannot be counted"
  [ "$count" -gt 0 ]
}

restore_into() {
  timeout "$limit" pg_restore --no-password --single-transaction --exit-on-error --dbname="$1" "$2" || refuse "database $3: pg_restore failed or passed its ${limit} second deadline"
}

# Polaris keeps its tables in polaris_schema, so only those count for it: a table of another schema cannot stand in for a missing one.
verify() {
  own=""
  where="n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'"
  if [ "$3" = polaris ]; then own=polaris_schema where="n.nspname = 'polaris_schema'"; fi
  expected=$(pg_restore --list "$2" | awk -v own="$own" '$4 == "TABLE" && $5 != "DATA" && (own == "" || $5 == own)' | wc -l | tr -d ' ')
  found=$(sql "$1" "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p') AND $where")
  if [ "$expected" -lt 1 ] || [ "$expected" != "$found" ]; then refuse "database $3: the restored database has $found tables, the dump lists $expected"; fi
}

# psql exits with 2 when it has no connection: the sign-in failed, the server did not answer or the session was cut. Its text above this line says which.
roles | guarded | psql -X || {
  status=$?
  if [ "$status" = 2 ]; then stop "the administrator session ended without a connection (psql exit 2). If the text above says password authentication failed, the parameter postgres_password does not hold the password of this data volume"; fi
  exit "$status"
}
close_postgres

if [ -n "$restore_dir" ]; then missing="no completed dump"; else missing="restore is off"; fi

has_dump() {
  [ -n "$restore_dir" ] && [ -s "$restore_dir/$1.dump" ]
}

for pair in $PG_DATABASES; do
  name=${pair%%:*}
  owner=${pair#*:}
  dump="$restore_dir/$name.dump"
  if exists "$name"; then
    if filled "$name"; then
      echo "postgres_databases: database $name has data, left as it is"
    elif has_dump "$name"; then
      inplace="$inplace $name"
    elif [ -n "$restore_dir" ]; then
      echo "postgres_databases: database $name is empty and has no completed dump"
    else
      echo "postgres_databases: database $name is empty, restore is off"
    fi
  elif has_dump "$name"; then
    staged="$staged $name"
    sql postgres "DROP DATABASE IF EXISTS \"${name}__restore\""
    sql postgres "CREATE DATABASE \"${name}__restore\" OWNER \"$owner\" ENCODING 'UTF8'"
    restore_into "${name}__restore" "$dump" "$name"
    verify "${name}__restore" "$dump" "$name"
  else
    sql postgres "CREATE DATABASE \"$name\" OWNER \"$owner\" ENCODING 'UTF8'"
    echo "postgres_databases: database $name created empty, $missing"
  fi
done

if [ -n "$inplace$staged" ]; then owe_recovery; fi

for name in $inplace; do
  for schema in ${RESET_SCHEMAS:-}; do sql "$name" "DROP SCHEMA IF EXISTS $schema" || refuse "database $name: the empty schema $schema cannot be reset"; done
  restore_into "$name" "$restore_dir/$name.dump" "$name"
  verify "$name" "$restore_dir/$name.dump" "$name"
  echo "postgres_databases: restored database $name in place"
done

for name in $staged; do
  sql postgres "ALTER DATABASE \"${name}__restore\" RENAME TO \"$name\"" || refuse "database $name: the restored database cannot be renamed"
  echo "postgres_databases: restored database $name"
done

own_polaris_schema
if [ -n "$restore_dir" ]; then rm -f "$restore_dir"/*.dump "$restore_dir/RUN"; fi
owed=""
table=$(sql postgres "SELECT to_regclass('public.catalog_recovery_owed')") || refuse "the owed catalog recovery cannot be read"
if [ -n "$table" ]; then owed=$(sql postgres "SELECT id FROM public.catalog_recovery_owed") || refuse "the owed catalog recovery cannot be read"; fi
echo "postgres_databases: setup complete, catalog recovery owed ${owed:-none}"
