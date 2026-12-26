#!/bin/sh
# Health check of polaris-db in docker-compose.yaml. It gives the Polaris service its limited account once per container, with the script that the AWS host
# runs (infra/services/scripts/pg_databases.sh, mounted beside this file). The container is healthy only after that script ended with exit code 0, so the
# bootstrap and Polaris never start before their account exists. A script that fails leaves no marker: the container stays unhealthy, the last line of the
# script is the output of the check, and the next check runs the script again.
# The check connects to 127.0.0.1: the image's server for its first setup listens only on the socket, so the check cannot pass during that setup.
export PGHOST=127.0.0.1 PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"
ready=${TMPDIR:-/tmp}/hai_account_ready
pg_isready -q -d "$POSTGRES_DB" || exit 1
if [ -e "$ready" ]; then exit 0; fi
sh -e "$(dirname "$0")/pg_databases.sh" && : > "$ready"
