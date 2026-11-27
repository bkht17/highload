#!/bin/sh
# Runs once, when the primary initialises an empty data directory (docker-entrypoint-initdb.d).
# Creates the role the replica streams WAL with and lets it connect for replication.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
