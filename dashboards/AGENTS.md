### Grafana dashboards

- **`dashboards/workers.json`** — Prebuilt dashboard for worker metrics. Import in Grafana (Dashboards → Import → upload or paste JSON). Uses a Prometheus datasource that scrapes Hancho's `/metrics`.
- **Variables:** `environment` (optional; include All), `worker_id` (per-worker panels), and `datasource` (Prometheus).
- **Panels:** Workers online/offline (gauges), expected vs actual cycles/sec (selected worker), job counts by state (running/completed/failed), external request count and duration by `request_type`.
- **Label assumption:** All panel queries filter by `environment=~"$environment"`. If your metrics do not yet have an `environment` label, the Environment dropdown will be empty; add the label (e.g. via Prometheus `relabel_configs` or in-app) for the filter to apply. Use "All" when a single environment is scraped.
