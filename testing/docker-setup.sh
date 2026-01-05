VALKEY_HOST="cluster1-valkey"
POSTGRES_PORT
REST_API_PORT

echo "Starting worker 1..."

VALKEY_HOST=worker1-valkey \
POSTGRES_HOST=worker1-postgres \
REST_API_HOST=worker1-rest-api \
REST_API_PORT=8081 \
docker compose up \
    --detach \
    --renew-anon-volumes \
    --wait \
    --file worker-compose.yml \
    --project-name hancho-test-worker1

docker compose up \
  --detach \
  --renew-anon-volumes \
  --wait \
  --file manager-compose.yml \
  --project-name hancho-manager