#!/usr/bin/env bash
# Setup Script
#
# Installs the bundle contents into the containers filesystem and runs the
# risc0 initialization script.
#
# Usage: Called by the entrypoint script when bundle is downloaded

set -eu

STORAGE_ROOT=/storage
SCRIPTS_DIR=$STORAGE_ROOT/scripts

echo "Running bundle setup script..."

# Purge old bundle
rm -rf $STORAGE_ROOT/configs \
  $STORAGE_ROOT/scripts \
  $STORAGE_ROOT/supervisor \

mkdir -p $STORAGE_ROOT/artifacts \
  $STORAGE_ROOT/configs \
  $STORAGE_ROOT/logs \
  $STORAGE_ROOT/postgres \
  $STORAGE_ROOT/redis \
  $STORAGE_ROOT/scripts \
  $STORAGE_ROOT/supervisor \
  $STORAGE_ROOT/vars

# Move supervisor configs
rm -rf /storage/supervisor/templates
mv -f /bundle/supervisor/templates /storage/supervisor/
mv -f /bundle/supervisor/supervisord.conf /storage/supervisor/

# Move application configs
rm -rf /storage/configs
mv -f /bundle/configs /storage

# Move scripts, make executable
mv -f /bundle/scripts/*.sh $STORAGE_ROOT/scripts
chmod +x "$SCRIPTS_DIR"/*

# risc0 initialization
if [[ "$SKIP_R0_INIT" != "true" ]]; then
  source "$SCRIPTS_DIR/init-r0.sh"
fi

echo "Bundle configuration completed"
