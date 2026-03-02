# AGENTS.md

This file provides guidance to agents when working with code in this repository.

## Project Overview

**bento-hancho** is a Rust middleware (proxy/coordinator) that enables horizontal scaling of zero-knowledge proof infrastructure. It sits between clients and multiple Bento (RISC Zero) proving instances, implementing load balancing, retry logic, and centralized job lifecycle management.

## Commands

```bash
# Build
cargo build
cargo build --release

# Run all tests
cargo test

# Run a specific integration test file
cargo test --test test_create_job
cargo test --test test_retry_failed_jobs

# Run a single test with output
cargo test --test test_create_job test_create_stark_job -- --nocapture

# Run with logging
RUST_LOG=debug cargo test --test test_create_job -- --nocapture

# Run the server
cargo run --bin hancho -- --db-path ./hancho.db --poll-interval 10 --bind-addr 0.0.0.0:8081 \
  --s3-bucket <bucket> --s3-access-key <key> --s3-secret-key <secret> --s3-url <url>
  
# Format code
cargo fmt
```

The workspace root is at the repo root; the sole crate is `crates/hancho`.

## Architecture

### Concurrency Model

The system runs as independent Tokio tasks communicating via `mpsc` channels:

```
HTTP Request → Axum API Task
                     ↓ (mpsc)
                 JobQueue Task
                     ↓ (mpsc)
              WorkerRegistry Task
                     ↓
         Per-Worker Tasks (one per Bento instance)
                     ↓
         Bento REST API + TaskDB polling
```

### Core Modules (`crates/hancho/src/`)

- **`api/rest_api.rs`** — Bento-compatible REST API surface (image upload/download, input management, STARK/SNARK/BITVM2 job creation and status polling)
- **`api/worker_api.rs`** — Worker registration and management endpoints
- **`job_queue/`** — Manages inbound request lifecycle: `queued → running → succeeded/failed`. Implements retry logic (default: 3 total attempts). Receives worker status updates and dispatches to WorkerRegistry.
- **`worker_registry/`** — Tracks all worker instances, allocates jobs to the least-busy worker (load balancing), handles worker online/offline state.
- **`worker/`** — Represents one Bento instance. Polls Bento via REST and TaskDB for job status changes, reports changes back to JobQueue via mpsc.
- **`db/`** — SQLite via sqlx with WAL mode. Auto-migrates on startup from `migrations/1_hanchodb.sql`.
- **`metrics/`** — Prometheus metrics (exposed at `/metrics`). See `crates/hancho/src/metrics/AGENTS.md` for more information.

### Key Concepts

- **Request vs Job**: A *Request* is Hancho's UUID given to clients. A *Job* is Bento's UUID used internally. The DB maps between them via `worker_jobs.request_id`.
- **Preflight caching**: Execute-only requests are cached by `(image_id, input_id)` in `exec_stats` for timeout estimation (`timeout = cycle_count / worker_capacity * timeout_multiplier`).
- **Passive health detection**: Workers are not actively health-checked; health is inferred from job polling responses.
- **Error format**: API errors follow Bento's format `{"type": "ErrorType", "msg": "..."}` for client compatibility.

### Testing Infrastructure

- Integration tests live in `crates/hancho/tests/`
- Tests use in-memory SQLite (`sqlite::memory:`) for isolation
- `MockBentoClient` in `src/test_helpers.rs` implements the `BentoAPI` trait, allowing tests to control job outcomes
- `common/mod.rs` provides `setup_test()` which initializes the full stack (DB, JobQueue, WorkerRegistry) with mock workers
- Tests are async (`#[tokio::test(flavor = "multi_thread")]`)

### Database Schema

Four tables defined in `migrations/1_hanchodb.sql`:
- `workers` — registered Bento instances (api_url, taskdb_url, max_cycles)
- `requests` — inbound proof requests with Hancho UUIDs, state, retry count, params JSON
- `worker_jobs` — Bento job UUIDs linked to requests, with timeout deadlines
- `exec_stats` — preflight cache keyed by `(image_id, input_id)`

### Key Dependencies

- **axum 0.7** — HTTP server
- **sqlx 0.8 + SQLite** — database with compile-time query checking
- **tokio 1.48** — async runtime
- **bonsai-sdk / risc0-zkvm 3.0.4** — ZKP integration
- **prometheus-client** — metrics
- **clap 4** — CLI with env var support (`S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_URL`, `S3_REGION`)

## Docs

- `docs/design.md` — comprehensive architecture reference with state machines, message flows, configuration parameters, and known limitations
- `docs/bento-api.md` — full Bento REST API reference (the upstream API this project mirrors)
