#!/bin/sh
# Start of the postgres container (postgres image, `sh -ec`): the server asks for a password on every connection that does not use its own socket. The services of
# the host share one network, so a server that trusts loopback lets each of them sign in as any account, the administrator too.
# The script writes the rules below to PG_HBA_FILE, a path outside the data volume, on every start and names that file to the server (hba_file on the command line
# wins over postgresql.conf). The server reads no other rules file: pg_hba.conf of the data volume is never read, changed or checked, whatever it holds.
# A server that finds no rule in its file refuses its start, and it never falls back to the file of the data volume.
# The container runs as the user postgres of the image, so the entry point has no rights to drop. exec gives the entry point the process ID of this script, and
# the entry point gives it to the server: a stop signal of the container reaches the server.
: "${PG_HBA_FILE:?PG_HBA_FILE is not set}"
write_rules() {
  cat >"$PG_HBA_FILE" <<'RULES'
# Written on every start by pg_start.sh of the services stack. The server reads only this file. Change the rules in that script.
local all all trust
host all all 127.0.0.1/32 scram-sha-256
RULES
}

write_rules || {
  echo "pg_start: refused: the rules file $PG_HBA_FILE cannot be written" >&2
  exit 1
}
exec docker-entrypoint.sh "$@" -c "hba_file=$PG_HBA_FILE"
