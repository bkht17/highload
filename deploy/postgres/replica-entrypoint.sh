#!/bin/sh
# Starts a hot-standby replica. On first start the data directory is empty, so it is cloned from
# the primary with pg_basebackup; -R writes primary_conninfo and standby.signal, which makes the
# server start as a read-only standby that keeps streaming WAL from the primary.
set -eu

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_isready --host "$PRIMARY_HOST" --username replicator --quiet; do
    sleep 1
  done
  PGPASSWORD="$REPLICATION_PASSWORD" pg_basebackup \
    --host "$PRIMARY_HOST" --username replicator \
    --pgdata "$PGDATA" --wal-method stream --write-recovery-conf
  chmod 0700 "$PGDATA"
fi

exec docker-entrypoint.sh "$@"
