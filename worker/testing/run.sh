#!/usr/bin/env bash
#
# Builds a bundle and starts the worker container.
# - Gost binary is downloaded for image build
# - Goth16 & Blake3 artifacts are downloaded and cached, to be served by the local fileserver.
# NOTE: Blake3 artifacts are persisted in a docker volume to avoid repeating decompression.
#       Alternatively, set SKIP_R0_INIT=true to skip fetching all risc0 components.
#
# Usage:
#   TS_AUTH_KEY=*** ./testing/run.sh           # Run with Tailscale enabled (default)
#   ENABLE_TAILSCALE=false ./testing/run.sh    # Run without Tailscale (for local testing)
#   ENABLE_TAILSCALE=false SKIP_R0_INIT=true ./testing/run.sh  # Fast local run
#
# NOTE: Run this script from the worker/ directory.

FS_PATH=testing/fileserver

docker compose -f ./testing/docker-compose.yml down

set -eux

mkdir -p $FS_PATH

# Fetch gost binary for image build
if [[ ! -e ./gost ]]; then
  curl -L -o ./gost https://hancho-worker.cloudflare-y513l.workers.dev/artifacts/gost_3.2.6_linux_amd64v3
fi

# Cache downloaded artifacts locally to be served by fileserver
if [[ ! -e $FS_PATH/groth16_artifacts.tar.zst ]]; then
  curl -L -o $FS_PATH/groth16_artifacts.tar.zst https://hancho-worker.cloudflare-y513l.workers.dev/artifacts/groth16_artifacts.tar.zst
fi

if [[ ! -e $FS_PATH/blake3_groth16_artifacts.tar.xz ]]; then
  curl -L -o $FS_PATH/blake3_groth16_artifacts.tar.xz https://staging-signal-artifacts.beboundless.xyz/v3/proving/blake3_groth16_artifacts.tar.xz
fi

# Remove old bundle, create new
if [[ -e $FS_PATH/latest ]]; then
  OLD_VERSION=$(cat $FS_PATH/latest)
  rm -rf "$FS_PATH/$OLD_VERSION.tar.zst"
fi

LATEST_VERSION=$(date +%s)
tar -caf $FS_PATH/$LATEST_VERSION.tar.zst -C bundle .
echo "$LATEST_VERSION" > $FS_PATH/latest

# Purge storage if requested.
# Note: configs/, scripts/, supervisor/ will be cleared in the bundle setup
if [[ "$1" == "clean" ]]; then
  sudo rm -rf \
  testing/worker-storage/logs \
  testing/worker-storage/postgres \
  testing/worker-storage/redis \
  testing/worker-storage/vars/.db_initialized
fi

docker compose -f ./testing/docker-compose.yml up -d --build
docker compose -f ./testing/docker-compose.yml logs -f hancho-worker
