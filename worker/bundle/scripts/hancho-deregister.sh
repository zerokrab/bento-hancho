#!/bin/bash
# Hancho De-Registration Script
#
# Connects to Hancho worker API and removes worker registration.
#
# Usage: Called on shutdown by run.sh

WORKER_ID=$(cat /storage/vars/.worker_id)

echo "De-registering worker => id: $WORKER_ID"

curl -i --fail -X DELETE "http://localhost:$MANAGER_HANCHO_PORT/workers/$WORKER_ID"
