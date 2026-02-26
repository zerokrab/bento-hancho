# bento-hancho

> A *hancho* is the technical manager or team leader (Japanese: chô) in one part of the process or a small group (Japanese: han).

bento-hancho is a middleware for Bento clusters to improve scalability, performance, and reliability.

## Deployment

>*bento-hancho requires a shared MinIO/S3 instance accessible by all workers.*

### Docker

```sh
docker run -d \
  -p 8080:8080 \
  -v /data/hancho:/data \
  ghcr.io/zerokrab/bento-hancho \
  --db /data/hancho.db
```

### Build from source

```sh
cargo build --release -p hancho
./target/release/hancho --db hancho.db
```

## Configuration

All configuration is via CLI flags. All flags are optional with sensible defaults.

| Flag                   | Default        | Description                                                                                   |
|------------------------|----------------|-----------------------------------------------------------------------------------------------|
| `--listen`             | `0.0.0.0:8080` | Listen address and port                                                                       |
| `--db`                 | `hancho.db`    | Path to SQLite database file                                                                  |
| `--max-retries`        | `2`            | Max retry attempts per request (3 total attempts)                                             |
| `--poll-interval`      | `10s`          | How often to poll workers for job status                                                      |
| `--timeout-multiplier` | `2.0`          | Multiplier applied to estimated job duration to set the timeout threshold                     |
| `--s3-external-url`    | *(none)*       | If set, rewrites S3 URLs in responses to use this base URL instead of the internal S3 address |

The following S3 settings are configured via environment variables:

| Variable        | Default      | Description                                           |
|-----------------|--------------|-------------------------------------------------------|
| `S3_URL`        | *(required)* | S3 / MinIO endpoint URL                               |
| `S3_BUCKET`     | *(required)* | S3 / MinIO bucket name                                |
| `S3_ACCESS_KEY` | *(required)* | S3 / MinIO access key                                 |
| `S3_SECRET_KEY` | *(required)* | S3 / MinIO secret key                                 |
| `S3_REGION`     | `us-west-2`  | S3 region (can be any value when using MinIO)         |

## Worker Registration

Workers are registered dynamically via the Worker API. Registered workers persist across
Hancho restarts.

### Register a worker

```sh
curl -X PUT http://localhost:8080/workers/<worker-name> \
  -H "Content-Type: application/json" \
  -d '{
    "bento_api_url": "http://worker1:8081",
    "taskdb_url": "postgres://user:pass@worker1:5432/taskdb",
    "capacity": 1000000
  }'
```
| Field | Description |
|-------|-------------|
| `bento_api_url` | Base URL of the worker's Bento REST API |
| `taskdb_url` | Connection string for the worker's TaskDB (Postgres) |
| `capacity` | Expected proving capacity in cycles/sec |

### Other worker management endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/workers` | List all workers and their status |
| `GET` | `/workers/:id` | Get details for a specific worker |
| `DELETE` | `/workers/:id` | Deregister a worker |

## Observability

| Endpoint | Description |
|----------|-------------|
| `GET /health` | Returns `200 OK` when Hancho is running |
| `GET /metrics` | Prometheus-compatible metrics |

Available metrics:

| Metric                        | Description                                |
|-------------------------------|--------------------------------------------|
| `worker_online_count`         | Workers currently online                   |
| `worker_offline_count`        | Workers currently offline                  |
| `running_jobs_count`          | Jobs in running state, per worker          |
| `completed_jobs_count`        | Jobs in succeeded state, per worker        |
| `failed_jobs_count`           | Jobs in failed state, per worker           |
| `expected_cycles_per_sec`     | Configured capacity per worker             |
| `actual_cycles_per_sec`       | Observed cycle capacity per worker         |
| `taskdb_request_duration`     | Query latency to each worker's TaskDB      |
| `taskdb_request_count`        | Query volume to each worker's TaskDB       |
| `bentoapi_request_duration`   | Request latency to each worker's Bento API |
| `bentoapi_request_count`      | Request volume to each worker's Bento API  |
| `hancho_api_request_duration` | Request latency to Hancho's API            |
| `hancho_api_request_count`    | Request volume to Hancho's API             |

## Known Limitations

- **S3 can be a single point of failure** — If MinIO is unavailable, all jobs fail. HA deployment is recommended.
- **Hancho is a single point of failure** — If the Manager goes down, no new jobs can be submitted. In-flight jobs on workers continue running and are reconciled on recovery.
- **No Worker API authentication** — Workers and the Manager are assumed to communicate over a trusted network (e.g., VPN).

## Further Reading

- [Design document](docs/design.md) — Architecture planning document for Hancho
- [Bento API reference](docs/bento-api.md) — Reference for the Bento REST API