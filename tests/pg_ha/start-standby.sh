#!/bin/sh
set -eu
# Run as the postgres OS user (configured in compose). Disposable volumes only.
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA"
  # No pre-existing database is ever overwritten.
  if [ -n "$(ls -A "$PGDATA")" ]; then
    echo 'Refusing to initialize nonempty standby directory' >&2
    exit 1
  fi
  until pg_isready -h pg-ha-primary -U tradeloop -d tradeloop >/dev/null 2>&1; do sleep 1; done
  # -R creates standby.signal and the upstream connection configuration.
  # CI-only credentials are deliberately not suitable for public infrastructure.
  pg_basebackup -h pg-ha-primary -U tradeloop_replica -D "$PGDATA" -Fp -Xs -P -R
  printf '%s\n' "primary_conninfo = 'host=pg-ha-primary port=5432 user=tradeloop_replica password=tradeloop-replica-test-only application_name=tradeloop_standby'" >> "$PGDATA/postgresql.auto.conf"
fi
exec docker-entrypoint.sh postgres -c hot_standby=on
