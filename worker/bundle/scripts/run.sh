#!/bin/bash
# Main Run Script
#
# Validates env vars, generates gost + supervisor configs, populates config
# files via envsubst, then hands off to supervisord.
#
# Usage: Executed by entrypoint script using `exec`

set -eu

# === Helpers ===

require_var() {
  local name="$1"
  if [[ -z "${!name:-}" ]]; then
    echo "ERROR: $name is required" >&2
    exit 1
  fi
}

# parse_url <url>
# Sets HOST, PORT, URL_PATH in caller scope. PORT is empty if absent;
# URL_PATH is empty if absent.
parse_url() {
  local url="$1"
  local rest="${url#*://}"
  # If no scheme was present, rest is the same as url
  if [[ "$rest" == */* ]]; then
    URL_PATH="/${rest#*/}"
    rest="${rest%%/*}"
  else
    URL_PATH=""
  fi
  if [[ "$rest" == *:* ]]; then
    HOST="${rest%%:*}"
    PORT="${rest##*:}"
  else
    HOST="$rest"
    PORT=""
  fi
}

# === Storage paths ===

export STORAGE_ROOT=/storage
export VARS_DIR=$STORAGE_ROOT/vars
export CONFIGS_DIR=$STORAGE_ROOT/configs
export PGDATA=$STORAGE_ROOT/postgres

# === Worker identity ===

WORKER_ID_PATH="$VARS_DIR/.worker_id"
if [[ ! -e "$WORKER_ID_PATH" ]]; then
  echo "worker-$(cat /proc/sys/kernel/random/uuid)" > "$WORKER_ID_PATH"
fi
export WORKER_ID=$(cat "$WORKER_ID_PATH")
export HOST_NAME=${HOST_NAME:-$WORKER_ID}

require_var HOST_ENV
require_var HOST_PLATFORM
require_var REWARD_ADDRESS

echo "Starting worker $WORKER_ID..."
echo "HOST_NAME=$HOST_NAME"
echo "HOST_ENV=$HOST_ENV"
echo "HOST_PLATFORM=$HOST_PLATFORM"

# === Mode flags ===

export ENABLE_TAILSCALE=${ENABLE_TAILSCALE:-false}
export ENABLE_METRICS=${ENABLE_METRICS:-false}

echo "ENABLE_TAILSCALE=$ENABLE_TAILSCALE"
echo "ENABLE_METRICS=$ENABLE_METRICS"

# === Networking ===

require_var MANAGER_URL
require_var S3_URL

if [[ "$ENABLE_TAILSCALE" == "true" ]]; then
  require_var TS_AUTH_KEY
  export TS_AUTH_KEY
else
  require_var EXTERNAL_API_URL
  require_var EXTERNAL_TASKDB_URL
  export EXTERNAL_API_URL EXTERNAL_TASKDB_URL
fi

# Parse user URLs into gost forward targets (host/port/path)
parse_url "$MANAGER_URL"
export MANAGER_HOST="$HOST"
export MANAGER_PORT="${PORT:-80}"
export MANAGER_PATH="$URL_PATH"

parse_url "$S3_URL"
export S3_HOST="$HOST"
export S3_PORT="${PORT:-80}"
export S3_PATH="$URL_PATH"

# Localhost-rewritten URLs that services use (gost handles real routing)
export MANAGER_LOCAL_URL="http://localhost:8082${MANAGER_PATH}"
export S3_LOCAL_URL="http://localhost:9000${S3_PATH}"

# === Observability ===

export PROMETHEUS_PORT=9090
export DCGM_PORT=9400

if [[ "$ENABLE_METRICS" == "true" ]]; then
  require_var PROMETHEUS_URL
  require_var PROMTAIL_URL

  parse_url "$PROMETHEUS_URL"
  export PROMETHEUS_REMOTE_HOST="$HOST"
  export PROMETHEUS_REMOTE_PORT="${PORT:-80}"
  export PROMETHEUS_REMOTE_PATH="$URL_PATH"

  parse_url "$PROMTAIL_URL"
  export PROMTAIL_REMOTE_HOST="$HOST"
  export PROMTAIL_REMOTE_PORT="${PORT:-80}"
  export PROMTAIL_REMOTE_PATH="$URL_PATH"
else
  # Placeholders so the gost templates still render valid YAML — the
  # forwarders exist but no service connects to them.
  export PROMETHEUS_REMOTE_HOST="127.0.0.1"
  export PROMETHEUS_REMOTE_PORT="1"
  export PROMETHEUS_REMOTE_PATH=""
  export PROMTAIL_REMOTE_HOST="127.0.0.1"
  export PROMTAIL_REMOTE_PORT="1"
  export PROMTAIL_REMOTE_PATH=""
fi

export PROMETHEUS_LOCAL_URL="http://localhost:7001${PROMETHEUS_REMOTE_PATH}"
export PROMTAIL_LOCAL_URL="http://localhost:7002${PROMTAIL_REMOTE_PATH}"

# === Worker service config ===

export REST_API_PORT=8081
# DATABASE_URL is set below, after setup-postgres.sh runs
export REDIS_PORT=6380
export REDIS_URL="redis://localhost:${REDIS_PORT}"
export S3_REGION="auto"
export S3_BUCKET=${S3_BUCKET:-"workflow"}
require_var S3_ACCESS_KEY
require_var S3_SECRET_KEY
export S3_ACCESS_KEY S3_SECRET_KEY
export RISC0_HOME="/storage/artifacts/groth_16"
export BLAKE3_GROTH16_SETUP_DIR="/storage/artifacts/blake3_groth16/"
export RUST_LOG=${RUST_LOG:-"info"}
export RUST_BACKTRACE=${RUST_BACKTRACE:-"0"}

# === GPU / agent configuration ===

if [ -z "${SEGMENT_SIZE:-}" ]; then
    GPU_NAME=$(nvidia-smi --query-gpu=name --format=csv,noheader 2>/dev/null | head -n1)
    if echo "$GPU_NAME" | grep -q "5090"; then
        export SEGMENT_SIZE=21
    elif echo "$GPU_NAME" | grep -q "4090"; then
        export SEGMENT_SIZE=19
    elif echo "$GPU_NAME" | grep -q "2080"; then # for testing
        export SEGMENT_SIZE=17
    else
        export SEGMENT_SIZE=21  # default fallback
    fi

    echo "Using auto-detected segment size: $SEGMENT_SIZE"
fi
export GPU_COUNT=$(nvidia-smi --list-gpus | wc -l)
export EXEC_AGENTS=${EXEC_AGENTS:-"$GPU_COUNT"}
export PROVE_AGENTS=${PROVE_AGENTS:-"$GPU_COUNT"}
export GPU_AUTOCONF=${GPU_AUTOCONF:-"1"}

# === Postgres: must run before supervisor conf generation so DATABASE_URL is set ===

source /storage/scripts/setup-postgres.sh

# Read DATABASE_URL written by setup-postgres.sh (first boot) or already present (restarts).
if [[ -f "$VARS_DIR/.db_url" ]]; then
  export DATABASE_URL="$(cat "$VARS_DIR/.db_url")"
else
  echo "ERROR: $VARS_DIR/.db_url not found. Postgres initialization may have failed." >&2
  exit 1
fi

# === Render configs ===

if [[ "$ENABLE_TAILSCALE" == "true" ]]; then
  GOST_TEMPLATE="$CONFIGS_DIR/gost.tailscale.template.yml"
else
  GOST_TEMPLATE="$CONFIGS_DIR/gost.direct.template.yml"
fi
envsubst < "$GOST_TEMPLATE" > "$CONFIGS_DIR/gost.yml"

source /storage/scripts/create-supervisor-conf.sh
envsubst < $CONFIGS_DIR/prometheus.template.yml > $CONFIGS_DIR/prometheus.yml
envsubst < $CONFIGS_DIR/promtail.template.yml > $CONFIGS_DIR/promtail.yml
envsubst < $CONFIGS_DIR/redis.template.conf > $CONFIGS_DIR/redis.conf

# === Run ===

cleanup() {
  echo "Shutting down..."
  source /storage/scripts/hancho-deregister.sh || true
  kill -SIGTERM "$SUPERVISORD_PID" 2>/dev/null || true
  wait "$SUPERVISORD_PID" 2>/dev/null || true
}

/usr/bin/supervisord -c /storage/supervisor/supervisord.conf &
SUPERVISORD_PID=$!
trap cleanup SIGTERM SIGINT

wait "$SUPERVISORD_PID"
