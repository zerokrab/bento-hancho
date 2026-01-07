#!/usr/bin/env bash

docker network create hancho-test-net

set -e

echo "Starting manager services..."

docker compose \
  --file testing/manager-compose.yml \
  --project-name hancho-test-manager \
  up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --build \
  --force-recreate


echo "Starting worker 1..."

WORKER_NAME=worker1 \
POSTGRES_PORT=5401 \
REST_API_PORT=8081 \
VALKEY_PORT=6371 \
GPU_ID=0 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker1 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --force-recreate

echo "Starting worker 2..."

WORKER_NAME=worker2 \
POSTGRES_PORT=5402 \
REST_API_PORT=8082 \
VALKEY_PORT=6372 \
GPU_ID=1 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker2 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --force-recreate

echo "Starting worker 3..."

WORKER_NAME=worker3 \
POSTGRES_PORT=5403 \
REST_API_PORT=8083 \
VALKEY_PORT=6373 \
GPU_ID=2 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker3 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --force-recreate