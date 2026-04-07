#!/bin/bash
# Worker Container Entrypoint Script
#
# This script
#  - Creates a worker ID if one does not exist.
#  - Checks if a newer version of the bundle is available
#  - Hands off to start.sh
#
# Usage: Executed as docker entrypoint

set -eu

echo "Checking bundles at $BUNDLES_URL..."

BUNDLE_PATH=/bundle
LATEST_VERSION_FILE=/storage/vars/.latest-bundle-version
REMOTE_VERSION=$(curl -s "$BUNDLES_URL/latest")

# Try to get latest version
if [[ -e "$LATEST_VERSION_FILE" ]]; then
  LATEST_VERSION=$(cat "$LATEST_VERSION_FILE")
else
  LATEST_VERSION=""
fi

# Fetch newer version and setup, if available
if [[ "$LATEST_VERSION" != "$REMOTE_VERSION" ]]; then
  echo "Bundle version $REMOTE_VERSION available, fetching..."

  BUNDLE_TAR="$BUNDLE_PATH/$REMOTE_VERSION.tar.zst"

  curl -o "$BUNDLE_TAR" "$BUNDLES_URL/$REMOTE_VERSION.tar.zst"
  tar -xf "$BUNDLE_TAR" -C "$BUNDLE_PATH"
  rm -rf "$BUNDLE_TAR"
  chmod +x "$BUNDLE_PATH/setup.sh"

  source "$BUNDLE_PATH/setup.sh"

  echo $REMOTE_VERSION > $LATEST_VERSION_FILE
else
  echo "Already running latest bundle: $REMOTE_VERSION"
fi


exec /storage/scripts/run.sh
