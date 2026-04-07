# Metrics Reference

Bento Hancho exposes Prometheus metrics at `/metrics` on the Manager's bind address.

## Available Metrics

### Request Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hancho_requests_total` | Counter | Total proof requests received, labelled by `status` (queued, succeeded, failed) |
| `hancho_request_duration_seconds` | Histogram | End-to-end request duration from submission to completion |
| `hancho_requests_in_flight` | Gauge | Number of requests currently being processed |

### Worker Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hancho_workers_registered` | Gauge | Number of currently registered workers |
| `hancho_workers_online` | Gauge | Number of workers currently considered online |
| `hancho_worker_jobs_active` | Gauge | Active jobs per worker, labelled by `worker_id` |

### Retry Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hancho_retries_total` | Counter | Total job retries, labelled by `reason` (failure, timeout, worker_offline) |

### Job Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hancho_jobs_total` | Counter | Total Bento jobs created, labelled by `type` (stark, snark, bitvm2) and `status` |
| `hancho_job_duration_seconds` | Histogram | Duration of individual Bento jobs, labelled by `type` |

## Scrape Configuration

Add the following to your Prometheus configuration:

```yaml
scrape_configs:
  - job_name: bento-hancho
    static_configs:
      - targets: ['<manager-host>:8081']
```

## Grafana Dashboards

Grafana dashboard JSON files are available in the `dashboards/` directory of the repository.

> **Note:** Dashboard documentation is pending finalisation of the dashboard designs.
