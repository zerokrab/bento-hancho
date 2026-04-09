#!/usr/bin/env sh
# Cache warmer: downloads artifact tarballs into /cache if not already present.
# Uses URL-keyed sentinel files so subsequent runs are instant.
# Runs as a one-shot container; exits 0 when all artifacts are present.

set -eu

CACHE=/cache

GROTH16_URL="${GROTH16_ARTIFACTS_URL}"
BLAKE3_URL="${BLAKE3_ARTIFACTS_URL}"
BENTO_URL="${BENTO_BINARY_URL}"

fetch_if_needed() {
  local url="$1"
  local dest="$2"
  local sentinel="${dest}.url"

  if [ -f "$sentinel" ] && [ "$(cat "$sentinel")" = "$url" ] && [ -f "$dest" ]; then
    echo "Cache hit: $dest"
    return 0
  fi

  echo "Downloading $url -> $dest"
  mkdir -p "$(dirname "$dest")"
  wget -q -O "$dest.tmp" "$url"
  mv "$dest.tmp" "$dest"
  echo "$url" > "$sentinel"
  echo "Cached: $dest"
}

fetch_if_needed "$GROTH16_URL" "$CACHE/groth16_artifacts.tar.zst"
fetch_if_needed "$BLAKE3_URL"  "$CACHE/blake3_groth16_artifacts.tar.xz"
fetch_if_needed "$BENTO_URL"   "$CACHE/bento-bundle-linux-amd64.tar.gz"

echo "All artifacts cached."
