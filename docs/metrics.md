# Metrics

Hancho exposes Prometheus-compatible metrics at `GET /metrics`. A health check is also available at `GET /health` (returns `200 OK` when the process is running).

## Available Metrics

### Workers

| Metric                                     | Type      | Description                                                                                                                                               |
|--------------------------------------------|-----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `worker_online_count`                      | Gauge     | Number of workers currently marked Online                                                                                                                 |
| `worker_offline_count`                     | Gauge     | Number of workers currently marked Offline                                                                                                                |
| `worker_running_jobs_count`                | Gauge     | Number of jobs in `running` state in each worker's TaskDB. Labels: `worker_id`                                                                            |
| `worker_completed_jobs_count`              | Gauge     | Number of jobs in `completed` state in each worker's TaskDB. Labels: `worker_id`                                                                          |
| `worker_failed_jobs_count`                 | Gauge     | Number of jobs in `failed` state in each worker's TaskDB. Labels: `worker_id`                                                                             |
| `worker_expected_cycles_per_second`        | Gauge     | Configured capacity (max_cycles) per worker. Labels: `worker_id`                                                                                          |
| `worker_actual_cycles_per_second`          | Gauge     | Observed cycle throughput per worker. Labels: `worker_id`                                                                                                 |
| `worker_external_request_duration_seconds` | Histogram | Request latency in seconds to each worker's TaskDB and Bento API. Labels: `worker_id`, `api_type` (`taskdb` \| `bento_api`), `request_type`               |
| `worker_external_request_total`            | Counter   | Total external requests by worker, API type, request type, and status. Labels: `worker_id`, `api_type`, `request_type`, `status` (`success` \| `failure`) |

### Hancho API

| Metric                  | Type      | Description                                                             |
|-------------------------|-----------|-------------------------------------------------------------------------|
| `http_requests_total`   | Counter   | HTTP request volume to Hancho's API. Labels: `method`, `path`, `status` |
| `http_request_duration` | Histogram | Request latency in seconds for Hancho's API                             |

### Requests

| Metric                | Type  | Description                                                                           |
|-----------------------|-------|---------------------------------------------------------------------------------------|
| `request_state_count` | Gauge | Number of proof requests by state. Labels: `state` (`RUNNING`, `SUCCEEDED`, `FAILED`) |

## Dashboards

Grafana dashboards are provided for visualizing these metrics.

| Dashboard | File | Description |
|-----------|------|-------------|
| **Workers** | [`dashboards/workers.json`](../dashboards/workers.json) | Worker online/offline counts, expected vs actual cycles/sec (per worker), job counts by state (running/completed/failed), and external request count and duration by `request_type`. Uses variables: `environment`, `worker_id`, `datasource` (Prometheus). |
