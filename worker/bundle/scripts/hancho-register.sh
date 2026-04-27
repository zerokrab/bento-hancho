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

if [[ "${ENABLE_TAILSCALE:-false}" == "true" ]]; then
  TS_IP=$(tailscale ip --1)
  API_URL="http://$TS_IP:$REST_API_PORT"
  TASKDB_URL="postgresql://worker:password@$TS_IP:15432/taskdb"
else
  API_URL="$EXTERNAL_API_URL"
  TASKDB_URL="$EXTERNAL_TASKDB_URL"
fi

MAX_CYCLES=$(estimate_cycles)

echo "Registering worker => id: $WORKER_ID, api_url: $API_URL, taskdb_url: $TASKDB_URL, max_cycles: $MAX_CYCLES"

curl -i --fail -X PUT "$MANAGER_LOCAL_URL/workers/$WORKER_ID" \
  -H "Content-Type: application/json" \
  -d '{"api_url": "'$API_URL'", "taskdb_url": "'$TASKDB_URL'", "max_cycles": '$MAX_CYCLES'}'
