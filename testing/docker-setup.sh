#!/usr/bin/env bash
set -e

echo "Starting worker 1..."

VALKEY_HOST=worker1-valkey \
POSTGRES_HOST=worker1-postgres \
POSTGRES_PORT=5401 \
REST_API_HOST=worker1-rest-api \
REST_API_PORT=8081 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker1 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait

echo "Starting worker 2..."

VALKEY_HOST=worker2-valkey \
POSTGRES_HOST=worker2-postgres \
POSTGRES_PORT=5402 \
REST_API_HOST=worker2-rest-api \
REST_API_PORT=8082 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker2 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait

echo "Starting worker 3..."

VALKEY_HOST=worker3-valkey \
POSTGRES_HOST=worker3-postgres \
POSTGRES_PORT=5403 \
REST_API_HOST=worker3-rest-api \
REST_API_PORT=8083 \
docker compose \
  --file testing/worker-compose.yml \
  --project-name hancho-test-worker3 \
  up \
  --detach \
  --renew-anon-volumes \
  --wait

echo "Starting manager services..."

docker compose \
  --file testing/manager-compose.yml \
  --project-name hancho-test-manager \
  up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --build
