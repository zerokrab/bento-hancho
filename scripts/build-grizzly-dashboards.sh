#!/usr/bin/env bash
set -euo pipefail

# Build Grizzly Dashboard resources from Grafana JSON dashboards.
# Usage: build-grizzly-dashboards.sh [output_dir]

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUTPUT_DIR="${1:-"$ROOT_DIR/tmp/grizzly-dash"}"

mkdir -p "$OUTPUT_DIR"

cd "$ROOT_DIR"

shopt -s nullglob
for f in dashboards/*.json; do
  echo "Wrapping dashboard JSON: $f"
  name="$(basename "$f" .json)"
  uid="$(jq -r '.uid // empty' "$f")"

  # Prefer the Grafana UID if present; fall back to filename.
  resource_name="${uid:-$name}"

  jq -n \
    --argfile dash "$f" \
    --arg name "$resource_name" \
    --arg folder "Hancho" \
    '{
      apiVersion: "grizzly.grafana.com/v1alpha1",
      kind: "Dashboard",
      metadata: { name: $name, folder: $folder },
      spec: $dash
    }' > "$OUTPUT_DIR/${resource_name}.grr.json"
done

echo "Generated Grizzly resources in $OUTPUT_DIR:"
ls -1 "$OUTPUT_DIR" || true

