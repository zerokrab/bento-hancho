#!/usr/bin/env bash
#
# Initializes postgres with a user/password and table `taskdb`.
#
# Usage: Called by run.sh on startup

set -eu

if [ ! -f /storage/vars/.db_initialized ]; then
    echo "Setting up postgres... (PGDATA=$PGDATA)"

    # Remove default cluster
    pg_lsclusters
    pg_dropcluster 16 main --stop

    # Create new data directory
    mkdir -p $PGDATA
    chown postgres:postgres $PGDATA

    # Initialize new cluster
    su postgres -c "/usr/lib/postgresql/16/bin/initdb -D $PGDATA"

    su postgres -c "/usr/lib/postgresql/16/bin/pg_ctl -D $PGDATA -l $PGDATA/logfile start"

    until su postgres -c "psql -c '\q'" 2>/dev/null; do
      sleep 1
    done

    su postgres -c "psql -c \"SHOW data_directory;\""

    # Determine DB password: use operator-supplied value or generate a random one.
    if [[ -n "${POSTGRES_PASSWORD:-}" ]]; then
      DB_PASSWORD="$POSTGRES_PASSWORD"
      echo "Using operator-supplied POSTGRES_PASSWORD."
    else
      DB_PASSWORD=$(od -An -tx1 -N16 /dev/urandom | tr -d ' ')
      echo "Generated random Postgres password."
    fi

    # Escape single quotes in password for safe SQL interpolation.
    DB_PASSWORD_SQL="${DB_PASSWORD//\'/\'\'}"
    su postgres -c "psql -c \"CREATE USER worker WITH PASSWORD '$DB_PASSWORD_SQL';\""
    su postgres -c "psql -c \"CREATE DATABASE taskdb OWNER worker;\""
    su postgres -c "psql -c \"GRANT pg_read_all_settings TO worker;\""
    su postgres -c "/usr/lib/postgresql/16/bin/pg_ctl -D $PGDATA stop -m fast"

    echo "host all all 0.0.0.0/0 trust" >> "$PGDATA/pg_hba.conf"

    # Persist the connection URL with restricted permissions.
    (umask 077 && echo "postgresql://worker:${DB_PASSWORD}@localhost:5432/taskdb" > /storage/vars/.db_url)

    touch /storage/vars/.db_initialized
fi
