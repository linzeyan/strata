#!/bin/sh
# Entrypoint of every Postgres node in docker-compose.yml. With STRATA_STANDBY_OF set and no data
# yet, the node starts as a streaming standby of that host (design.md D54): pg_basebackup copies
# the primary, and -R writes standby.signal and primary_conninfo. Otherwise the image's entrypoint
# initializes the node as a primary. A node rebuilt in place after a failover is the first kind.
set -eu
if [ -n "${STRATA_STANDBY_OF:-}" ] && [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA"
  chown postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
  until gosu postgres pg_basebackup -h "$STRATA_STANDBY_OF" -U postgres -D "$PGDATA" -R \
    -X stream -c fast; do
    rm -rf "${PGDATA:?}"/*
    sleep 1
  done
fi
exec docker-entrypoint.sh "$@" ${STRATA_TIMEZONE:+-c timezone=$STRATA_TIMEZONE}
