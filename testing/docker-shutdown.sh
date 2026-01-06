#!/usr/bin/env bash

set -e

docker compose --file testing/worker-compose.yml --project-name hancho-test-worker1 down

docker compose --file testing/worker-compose.yml --project-name hancho-test-worker2 down

docker compose --file testing/worker-compose.yml --project-name hancho-test-worker3 down

docker compose --file testing/manager-compose.yml --project-name hancho-test-manager down