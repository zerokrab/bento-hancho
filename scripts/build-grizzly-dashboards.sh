#!/usr/bin/env bash
set -euo pipefail

# Build Grizzly Dashboard resources from Grafana JSON dashboards.
# Set ENVIRONMENT=staging to append "-staging" to the dashboard uids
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
  # When ENVIRONMENT=staging, append "-staging" so resource_name matches spec.uid.
  base_name="${uid:-$name}"
  if [ "${ENVIRONMENT:-}" = "staging" ] && [ -n "$base_name" ]; then
    resource_name="${base_name}-staging"
  else
    resource_name="$base_name"
  fi

  jq \
    --arg name "$resource_name" \
    --arg folder "$GRAFANA_FOLDER" \
    --arg env "${ENVIRONMENT:-}" \
    '{
      apiVersion: "grizzly.grafana.com/v1alpha1",
      kind: "Dashboard",
      metadata: { name: $name, folder: $folder },
      spec: .
    }
    | if $env == "staging" and .spec.uid then .spec.uid = .spec.uid + "-staging" else . end' "$f" > "$OUTPUT_DIR/${resource_name}.grr.json"
done

echo "Generated Grizzly resources in $OUTPUT_DIR:"
ls -1 "$OUTPUT_DIR" || true

