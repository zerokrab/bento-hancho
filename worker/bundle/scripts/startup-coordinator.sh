#!/usr/bin/env bash
#
# Helps coordinate the startup of supervisor services.
#
# Some services (postgres, redis, tailscale, gost,...) will start
# automatically via `autostart=true`. This script ensures that services are ready when
# dependant services are started
#
# Usage: Autostarts as a supervisor service

set -eu

wait_for_tailscale() {
  echo "Waiting for tailscale..."

  while ! tailscale status; do
      sleep 1
  done

  echo "Tailscale is ready"
}

wait_for_postgres() {
  echo "Waiting for postgres..."

  while ! pg_isready -h localhost -p 5432 -U worker &>/dev/null; do
    sleep 1;
  done

  echo "Postgres is ready"
}

wait_for_rest_api() {
  echo "Waiting for rest API..."

  while [[ $(curl -s -o /dev/null -w "%{http_code}" http://localhost:8081/health) != "200" ]]; do
    sleep 1;
  done

  echo "Rest API is ready"
}

# Wait for autostart services
if [[ "${ENABLE_TAILSCALE:-false}" == "true" ]]; then
  wait_for_tailscale
fi
wait_for_postgres
# Start all remaining services
supervisorctl start all
wait_for_rest_api

# Ready for hancho registration
source /storage/scripts/hancho-register.sh

