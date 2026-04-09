#!/usr/bin/env sh
# Fetches and extracts r0 artifacts into persistent volumes.
# Sentinels are stored alongside the artifacts in /extracted so they
# can be copied into /storage/vars/ by the init-storage service.

set -eu

CACHE=/cache
EXTRACTED=/extracted

GROTH16_URL="${GROTH16_ARTIFACTS_URL}"
BLAKE3_URL="${BLAKE3_ARTIFACTS_URL}"

fetch_if_needed() {
  local url="$1"
  local dest="$2"
  if [ -f "${dest}.url" ] && [ "$(cat "${dest}.url")" = "$url" ] && [ -f "$dest" ]; then
    echo "Cache hit (tarball): $(basename $dest)"
    return 0
  fi
  echo "Downloading $(basename $dest)..."
  mkdir -p "$(dirname "$dest")"
  wget -q -O "${dest}.tmp" "$url"
  mv "${dest}.tmp" "$dest"
  printf '%s' "$url" > "${dest}.url"
}

extract_groth16() {
  local sentinel="$EXTRACTED/.groth16_url"
  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$GROTH16_URL" ]; then
    echo "Cache hit (extracted): groth_16"
    return 0
  fi
  echo "Extracting groth16 artifacts (this takes a few minutes on first run)..."
  rm -rf "$EXTRACTED/groth_16" /tmp/risc0
  tar --zstd -xf "$CACHE/groth16_artifacts.tar.zst" -C /tmp
  mv /tmp/risc0 "$EXTRACTED/groth_16"
  printf '%s' "$GROTH16_URL" > "$sentinel"
  echo "Extracted: groth_16"
}

extract_blake3() {
  local sentinel="$EXTRACTED/.blake3_url"
  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$BLAKE3_URL" ]; then
    echo "Cache hit (extracted): blake3_groth16"
    return 0
  fi
  echo "Extracting blake3 artifacts (this takes a few minutes on first run)..."
  rm -rf "$EXTRACTED/blake3_groth16" /tmp/blake3_groth16_artifacts
  tar -xf "$CACHE/blake3_groth16_artifacts.tar.xz" -C /tmp
  mv /tmp/blake3_groth16_artifacts "$EXTRACTED/blake3_groth16"
  printf '%s' "$BLAKE3_URL" > "$sentinel"
  echo "Extracted: blake3_groth16"
}

fetch_if_needed "$GROTH16_URL" "$CACHE/groth16_artifacts.tar.zst"
fetch_if_needed "$BLAKE3_URL"  "$CACHE/blake3_groth16_artifacts.tar.xz"
extract_groth16
extract_blake3

echo "All r0 artifacts ready."
