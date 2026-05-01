#!/bin/bash
# Hancho Registration Script
#
# Connects to Hancho worker API and submits worker info.
# - id - Created on first run (/storage/vars/.worker_id)
# - api_url - Remote (tailscale) URL for Bento API service
# - taskdb_url - Complete Postgres connection string for remote (tailscale) connection
# - max_cycles - Estimated cycle capacity for this worker
#
# Usage: Runs as a supervisord service after all services have started

set -eu

# Estimated cycles per GPU
CYCLES_2080=225000
CYCLES_4090=900000
CYCLES_5090=1500000

# Use number of GPUs to estimate total cycle capacity
estimate_cycles() {
  GPU_NAME=$(nvidia-smi --query-gpu=name --format=csv,noheader 2>/dev/null | head -n1)
  GPU_COUNT=$(nvidia-smi --list-gpus | wc -l)

  if echo "$GPU_NAME" | grep -q "5090"; then
    echo $((CYCLES_5090 * GPU_COUNT))
  elif echo "$GPU_NAME" | grep -q "4090"; then
    echo $((CYCLES_4090 * GPU_COUNT))
  elif echo "$GPU_NAME" | grep -q "2080"; then
    echo $((CYCLES_2080 * GPU_COUNT))
  else
    echo "ERROR: Unknown GPU type" && exit 1;
  fi
}

WORKER_ID=$(cat /storage/vars/.worker_id)

# Extract the postgres password from DATABASE_URL (set by run.sh from .db_url)
# DATABASE_URL format: postgresql://worker:<password>@localhost:5432/taskdb
DB_PASSWORD=$(echo "$DATABASE_URL" | sed -n 's|.*://[^:]*:\([^@]*\)@.*|\1|p')

if [[ "${ENABLE_TAILSCALE:-false}" == "true" ]]; then
  TS_IP=$(tailscale ip --1)
  API_URL="http://$TS_IP:$REST_API_PORT"
  TASKDB_URL="postgresql://worker:${DB_PASSWORD}@${TS_IP}:15432/taskdb"
else
  API_URL="$EXTERNAL_API_URL"
  TASKDB_URL="$EXTERNAL_TASKDB_URL"
fi

MAX_CYCLES=$(estimate_cycles)

# Redact password from TASKDB_URL for logging
TASKDB_URL_REDACTED=$(echo "$TASKDB_URL" | sed 's/\(.*:\/\/[^:]*:\)[^@]*\(@.*\)/\1***\2/')

echo "Registering worker => id: $WORKER_ID, api_url: $API_URL, taskdb_url: $TASKDB_URL_REDACTED, max_cycles: $MAX_CYCLES"

curl -i --fail -X PUT "$MANAGER_LOCAL_URL/workers/$WORKER_ID" \
  -H "Content-Type: application/json" \
  -d '{"api_url": "'$API_URL'", "taskdb_url": "'$TASKDB_URL'", "max_cycles": '$MAX_CYCLES'}'
