#!/usr/bin/env sh
# Cache warmer: downloads and extracts r0 artifact tarballs.
# /extracted is mounted at /storage/artifacts in the worker.
# /extracted-bin is mounted at /storage/bin in the worker.
# SKIP_R0_INIT=true in the worker bypasses init-r0.sh entirely.
# URL-keyed sentinels mean subsequent runs skip all work instantly.

set -eu

CACHE=/cache
ARTIFACTS=/extracted
BIN=/extracted-bin

GROTH16_URL="${GROTH16_ARTIFACTS_URL}"
BLAKE3_URL="${BLAKE3_ARTIFACTS_URL}"
BENTO_URL="${BENTO_BINARY_URL}"

fetch_if_needed() {
  local url="$1"
  local dest="$2"
  local sentinel="${dest}.url"

  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$url" ] && [ -f "$dest" ]; then
    echo "Cache hit (tarball): $(basename $dest)"
    return 0
  fi

  echo "Downloading $(basename $dest)..."
  mkdir -p "$(dirname "$dest")"
  wget -q -O "${dest}.tmp" "$url"
  mv "${dest}.tmp" "$dest"
  printf '%s' "$url" > "$sentinel"
  echo "Downloaded: $(basename $dest)"
}

extract_groth16() {
  local sentinel="$ARTIFACTS/.groth16_url"
  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$GROTH16_URL" ]; then
    echo "Cache hit (extracted): groth_16"
    return 0
  fi
  echo "Extracting groth16 artifacts..."
  rm -rf "$ARTIFACTS/groth_16" /tmp/risc0
  mkdir -p "$ARTIFACTS"
  tar --zstd -xf "$CACHE/groth16_artifacts.tar.zst" -C /tmp
  mv /tmp/risc0 "$ARTIFACTS/groth_16"
  printf '%s' "$GROTH16_URL" > "$sentinel"
  echo "Extracted: groth_16"
}

extract_blake3() {
  local sentinel="$ARTIFACTS/.blake3_url"
  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$BLAKE3_URL" ]; then
    echo "Cache hit (extracted): blake3_groth16"
    return 0
  fi
  echo "Extracting blake3 artifacts..."
  rm -rf "$ARTIFACTS/blake3_groth16" /tmp/blake3_groth16_artifacts
  mkdir -p "$ARTIFACTS"
  tar -xf "$CACHE/blake3_groth16_artifacts.tar.xz" -C /tmp
  mv /tmp/blake3_groth16_artifacts "$ARTIFACTS/blake3_groth16"
  printf '%s' "$BLAKE3_URL" > "$sentinel"
  echo "Extracted: blake3_groth16"
}

extract_bento() {
  local sentinel="$BIN/.bento_url"
  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$BENTO_URL" ]; then
    echo "Cache hit (extracted): bento binaries"
    return 0
  fi
  echo "Extracting bento binaries..."
  rm -rf /tmp/bento-bundle
  mkdir -p "$BIN"
  tar -xzf "$CACHE/bento-bundle-linux-amd64.tar.gz" -C /tmp
  mv /tmp/bento-bundle/bento-agent    "$BIN/bento-agent"
  mv /tmp/bento-bundle/bento-rest-api "$BIN/bento-rest-api"
  mv /tmp/bento-bundle/bento-cli      "$BIN/bento-cli"
  chmod +x "$BIN/bento-agent" "$BIN/bento-rest-api" "$BIN/bento-cli"
  printf '%s' "$BENTO_URL" > "$sentinel"
  echo "Extracted: bento binaries"
}

# Fetch tarballs (cached, skipped if URL unchanged)
fetch_if_needed "$GROTH16_URL" "$CACHE/groth16_artifacts.tar.zst"
fetch_if_needed "$BLAKE3_URL"  "$CACHE/blake3_groth16_artifacts.tar.xz"
fetch_if_needed "$BENTO_URL"   "$CACHE/bento-bundle-linux-amd64.tar.gz"

# Extract (skipped if URL sentinel matches)
extract_groth16
extract_blake3
extract_bento

echo "All artifacts ready."
