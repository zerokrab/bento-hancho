#!/usr/bin/env bash
# Risc0 Dependency Script
#
# This script fetches and installs risc0 components if the latest version is,
# not already present.
#
# Usage: Called by setup script.

set -eu

STORAGE_PATH=/storage

BENTO_BINARY_URL=${BENTO_BINARY_URL:-https://github.com/boundless-xyz/boundless/releases/download/bento-v1.2.0/bento-bundle-linux-amd64.tar.gz}
GROTH16_ARTIFACTS_URL=${GROTH16_ARTIFACTS_URL:-https://hancho-worker.cloudflare-y513l.workers.dev/artifacts/groth16_artifacts.tar.zst}
BLAKE3_ARTIFACTS_URL=${BLAKE3_ARTIFACTS_URL:-https://staging-signal-artifacts.beboundless.xyz/v3/proving/blake3_groth16_artifacts.tar.xz}

fetch_bento_binary() {
  echo "Checking bento agent binary..."

  local DEST_DIR=$STORAGE_PATH/bin
  local LAST_URL_PATH=$STORAGE_PATH/vars/.bento_url

  if [[ -z "$BENTO_BINARY_URL" ]]; then
    echo "ERROR: BENTO_BINARY_URL is required" && return 1;
  fi

  if [[ "$(cat $LAST_URL_PATH)" == "$BENTO_BINARY_URL" && -e "$DEST_DIR/bento-agent" ]]; then
    echo "Already have the latest binary, skipping fetch." && return 0;
  fi

  mkdir -p $DEST_DIR

  echo "Fetching bento agent bundle from $BENTO_BINARY_URL"
  curl -L -o /tmp/bento-bundle.tar.gz "$BENTO_BINARY_URL"
  tar -xzf /tmp/bento-bundle.tar.gz -C /tmp
  mv /tmp/bento-bundle/bento-agent "$DEST_DIR"
  mv /tmp/bento-bundle/bento-rest-api "$DEST_DIR"
  mv /tmp/bento-bundle/bento-cli "$DEST_DIR"
  chmod +x "$DEST_DIR/bento-agent" "$DEST_DIR/bento-rest-api" "$DEST_DIR/bento-cli"
  rm -rf /tmp/*

  echo "$BENTO_BINARY_URL" > "$LAST_URL_PATH"
}

fetch_groth16_artifacts() {
  echo "Checking groth16 artifacts..."

  local DEST_DIR="$STORAGE_PATH/artifacts"
  local LAST_URL_PATH="$STORAGE_PATH/vars/.groth16_url"

  if [[ -z "$GROTH16_ARTIFACTS_URL" ]]; then
    echo "ERROR: GROTH16_ARTIFACTS_URL is required" && return 1;
  fi

  if [[ "$(cat $LAST_URL_PATH)" == "$GROTH16_ARTIFACTS_URL" && -e "$DEST_DIR" ]]; then
    echo "Already have the latest groth16 artifacts, skipping fetch." && return 0;
  fi

  mkdir -p "$DEST_DIR" && rm -rf "$DEST_DIR/groth_16"

  echo "Fetching groth16 artifacts from $GROTH16_ARTIFACTS_URL"
  curl -L -o /tmp/groth16_artifacts.tar.zst "$GROTH16_ARTIFACTS_URL"
  tar --zstd -xf /tmp/groth16_artifacts.tar.zst -C /tmp
  mv /tmp/risc0 $DEST_DIR/groth_16
  rm -rf /tmp/groth16_artifacts.tar.zst

  echo $GROTH16_ARTIFACTS_URL > $LAST_URL_PATH
}

fetch_blake3_artifacts() {
  echo "Checking blake3 artifacts..."

  local DEST_DIR=$STORAGE_PATH/artifacts
  local LAST_URL_PATH="$STORAGE_PATH/vars/.blake3_url"

  if [[ -z "$BLAKE3_ARTIFACTS_URL" ]]; then
    echo "ERROR: BLAKE3_ARTIFACTS_URL not specified." && return 1;
  fi

  if [[ "$(cat $LAST_URL_PATH)" == "$BLAKE3_ARTIFACTS_URL" && -e "$DEST_DIR/blake3_groth16" ]]; then
    echo "Blake3 artifacts already present, skipping." && return 0
  fi

  echo "Fetching blake3_groth16 artifacts from $BLAKE3_ARTIFACTS_URL"
  mkdir -p "$DEST_DIR" && rm -rf "$DEST_DIR/blake3_groth16"
  curl -L -o /tmp/blake3_groth16_artifacts.tar.xz "$BLAKE3_ARTIFACTS_URL"
  tar -xvf /tmp/blake3_groth16_artifacts.tar.xz -C /tmp
  mv /tmp/blake3_groth16_artifacts "$DEST_DIR/blake3_groth16"
  rm -rf /tmp/blake3_groth16_artifacts.tar.xz

  echo $BLAKE3_ARTIFACTS_URL > $LAST_URL_PATH
}

echo "Setting up risc0 components..."

fetch_bento_binary
fetch_groth16_artifacts
fetch_blake3_artifacts



