#!/bin/sh
set -e

if [ -z "$(ls -A "$PGDATA" 2>/dev/null)" ]; then
  echo "Waiting for primary ${PRIMARY_HOST}:5432..."
  until pg_isready -h "$PRIMARY_HOST" -p 5432 -U postgres; do
    sleep 1
  done

  echo "Running pg_basebackup from ${PRIMARY_HOST}..."
  PGPASSWORD="$POSTGRES_PASSWORD" pg_basebackup \
    -h "$PRIMARY_HOST" \
    -p 5432 \
    -U postgres \
    -D "$PGDATA" \
    -Fp -Xs -P -R

  chown -R postgres:postgres "$PGDATA"
  chmod 0700 "$PGDATA"
fi

exec docker-entrypoint.sh postgres -c hot_standby=on
