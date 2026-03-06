# bento-hancho

> A *hancho* is the technical manager or team leader (Japanese: chô) in one part of the process or a small group (Japanese: han).

bento-hancho is a middleware for Bento clusters to improve scalability, performance, and reliability.

For more information refer to the [design document](docs/design.md).

## Deployment

### Docker

```sh
docker run -d \
  -p 8081:8081 \
  -v ./hancho:/data \
  -e S3_URL=<s3-endpoint> \
  -e S3_BUCKET=<bucket-name> \
  -e S3_ACCESS_KEY=<access-key> \
  -e S3_SECRET_KEY=<secret-key> \
  ghcr.io/zerokrab/bento-hancho \
  --db /data/hancho.db --bind-addr 0.0.0.0:8081
```

### Build from source

Set the required S3 environment variables, then run:

```sh
cargo build --release -p hancho

S3_URL=<your-s3-or-minio-endpoint> \
S3_BUCKET=<bucket-name> \
S3_ACCESS_KEY=<access-key> \
S3_SECRET_KEY=<secret-key> \
./target/release/hancho --db hancho.db
```

## Configuration

### CLI Flags

| Flag                   | Default        | Description                                                 |
|------------------------|----------------|-------------------------------------------------------------|
| `--bind-addr`          | `0.0.0.0:8081` | Bind address and port for the REST API                      |
| `--db`                 | `hancho.db`    | Path to SQLite database file                                |
| `--poll-interval`      | 10             | Poll interval in seconds for worker job status              |
| `--timeout-multiplier` | `2.0`          | Multiplier applied to estimated job duration to set timeout |
| `--max-retries`        | 3              | Maximum number of attempts per request (including first run)|
| `--json`               | `false`        | Emit logs in JSON format                                    |

### Environment Variables

| Variable        | Default      | Description                               |
|-----------------|--------------|-------------------------------------------|
| `S3_URL`        | *(required)* | S3 / MinIO endpoint URL                   |
| `S3_BUCKET`     | *(required)* | S3 / MinIO bucket name                    |
| `S3_ACCESS_KEY` | *(required)* | S3 / MinIO access key                     |
| `S3_SECRET_KEY` | *(required)* | S3 / MinIO secret key                     |
| `S3_REGION`     | `us-west-2`  | S3 region (any value when using MinIO)    |



See [Metrics and dashboards](docs/metrics.md) for the full list of metrics and available Grafana dashboards.

## Further Reading

- [Design document](docs/design.md) — Architecture planning document for Hancho
- [Bento API reference](docs/bento-api.md) — Reference for the Bento REST API
- [Worker API](docs/worker-api.md) — Worker registration and management endpoints
- [Metrics and dashboards](docs/metrics.md) — Prometheus metrics and Grafana dashboards