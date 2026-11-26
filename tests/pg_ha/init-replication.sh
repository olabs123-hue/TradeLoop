#!/bin/sh
set -eu
# Docker's initialization entrypoint executes this ONLY for a fresh empty volume.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE ROLE tradeloop_replica WITH LOGIN REPLICATION PASSWORD 'tradeloop-replica-test-only';
SQL
printf '%s\n' 'host replication tradeloop_replica 0.0.0.0/0 scram-sha-256' >> "$PGDATA/pg_hba.conf"
