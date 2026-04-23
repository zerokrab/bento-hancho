#!/bin/bash
# Main Run Script
#
# This script sets all env vars, populates config files with the variables,
# and then hands off to supervisord.
#
# Usage: Executed by entrypoint script using `exec`

set -eu

export STORAGE_ROOT=/storage
export VARS_DIR=$STORAGE_ROOT/vars
export CONFIGS_DIR=$STORAGE_ROOT/configs
export PGDATA=/storage/postgres

# Ensure ID exists
WORKER_ID_PATH="$VARS_DIR/.worker_id"
if [[ ! -e "$WORKER_ID_PATH" ]]; then
  echo "worker-$RANDOM" > $WORKER_ID_PATH
fi

echo "Starting worker $(cat $WORKER_ID_PATH)..."

# Instance config
export WORKER_ID=$(cat $VARS_DIR/.worker_id)

export HOST_NAME=${HOST_NAME:-$WORKER_ID}
echo "HOST_NAME=$HOST_NAME"

export HOST_ENV=${HOST_ENV}
echo "HOST_ENV=$HOST_ENV"

export HOST_PLATFORM=${HOST_PLATFORM}
echo "HOST_PLATFORM=$HOST_PLATFORM"

export MANAGER_TS_IP=${MANAGER_TS_IP}
echo "MANAGER_TS_IP=$MANAGER_TS_IP"

export MANAGER_HANCHO_PORT=8082
export TS_AUTH_KEY=${TS_AUTH_KEY}

# Agent defaults
export REST_API_PORT=8081
export DATABASE_URL="postgresql://worker:password@localhost:5432/taskdb"
export REDIS_PORT=6380
export REDIS_URL="redis://localhost:${REDIS_PORT}"
export S3_URL="http://localhost:9000"
export S3_REGION="auto"
export S3_BUCKET="workflow"
export S3_ACCESS_KEY="admin"
export S3_SECRET_KEY="admin12345"
export RISC0_HOME="/storage/artifacts/groth_16"
export BLAKE3_GROTH16_SETUP_DIR="/storage/artifacts/blake3_groth16/"
export RUST_LOG=${RUST_LOG:-"info"}
export RUST_BACKTRACE=${RUST_BACKTRACE:-"1"}
export REWARD_ADDRESS=${REWARD_ADDRESS:-"0x1C3694233B0eC746f3883a521cb608a6e6b1acfD"}

# Observability
export MONITORING_TS_IP=${MONITORING_TS_IP}
echo "MONITORING_TS_IP=$MONITORING_TS_IP"

export PROM_REMOTE_URL="http://localhost:7001/api/v1/write"
export PROMTAIL_REMOTE_URL="http://localhost:7002/loki/api/v1/push"
export PROMETHEUS_PORT=9090
export PROMTAIL_PORT=9080
export DCGM_PORT=9400

# GPU/Agent configuration values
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

# Create configs
source /storage/scripts/create-supervisor-conf.sh
envsubst < $CONFIGS_DIR/prometheus.template.yml > $CONFIGS_DIR/prometheus.yml
envsubst < $CONFIGS_DIR/promtail.template.yml > $CONFIGS_DIR/promtail.yml
envsubst < $CONFIGS_DIR/redis.template.conf > $CONFIGS_DIR/redis.conf
envsubst < $CONFIGS_DIR/gost.template.yml > $CONFIGS_DIR/gost.yml

source /storage/scripts/setup-postgres.sh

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

