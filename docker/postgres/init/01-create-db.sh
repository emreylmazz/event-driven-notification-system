#!/bin/sh
set -e

DB="${APP_DB_NAME:-notify-docker}"

echo "Ensuring database exists: $DB"
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_database WHERE datname = '$DB') THEN
    CREATE DATABASE "$DB";
  END IF;
END
\$\$;
EOSQL
