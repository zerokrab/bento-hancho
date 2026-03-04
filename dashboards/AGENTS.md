### Grafana dashboards

- **`dashboards/workers.json`** — Prebuilt dashboard for worker metrics. Import in Grafana (Dashboards → Import → upload or paste JSON). Uses a Prometheus datasource that scrapes Hancho's `/metrics`.
- **Variables:** `environment` (optional; include All), `worker_id` (per-worker panels), and `datasource` (Prometheus).
- **Panels:** Workers online/offline (gauges), expected vs actual cycles/sec (selected worker), job counts by state (running/completed/failed), external request count and duration by `request_type`.
- **Label assumption:** All panel queries filter by `environment=~"$environment"`. If your metrics do not yet have an `environment` label, the Environment dropdown will be empty; add the label (e.g. via Prometheus `relabel_configs` or in-app) for the filter to apply. Use "All" when a single environment is scraped.

### Dashboard storage and deployment

- **Source of truth:** Raw Grafana dashboard JSON only, in `dashboards/*.json` (the same format Grafana imports/exports). Do not commit Grizzly wrapper YAML/JSON.
- **Build script:** `scripts/build-grizzly-dashboards.sh` wraps each `dashboards/*.json` into a Grizzly `Dashboard` resource (apiVersion/kind/metadata/spec) and writes `*.grr.json` files. Default output directory is `tmp/grizzly-dash`; override with the first argument.
- **Required env:** `GRAFANA_FOLDER` — used for `metadata.folder` (e.g. `hancho` or `hancho-staging`).
- **Staging vs production:** Set `ENVIRONMENT=staging` to append `-staging` to dashboard UIDs and to the Grizzly resource name (and thus the output filename). This lets the same dashboard exist in both staging and production with different UIDs (e.g. `workers` vs `workers-staging`). Omit or set to anything else to keep original UIDs.
- **CI:** The deploy workflow runs the build script with `GRAFANA_FOLDER` and `ENVIRONMENT` set (staging on PRs, production on main), then runs `grr diff` and `grr apply` on the generated `*.grr.json` files.
- **Adding a dashboard:** Add a new JSON file under `dashboards/` (e.g. export from Grafana). The script picks up all `dashboards/*.json`; ensure the JSON has a top-level `uid` so the resource name is stable (otherwise the filename stem is used).
