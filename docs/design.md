# bento-hancho Design

## Overview

Hancho is a proxy layer that enables horizontal scaling of Bento proving infrastructure by coordinating multiple independent Bento instances. This design addresses the fundamental constraint that Bento must run on a single host, or networked with extremely low latency, to achieve optimal GPU utilization.

**Primary Objective:** Enable a single Broker to orchestrate multiple Bento instances, improving scalability, resiliency, and overall proving capacity. With multiple distinct Bento instances available, context-aware retry logic can be implemented to increase prover reliability.

Additional objectives that *may* be explored in future include:
- Reduce operator complexity by automating housekeeping tasks (e.g., busy work, POVW tasks, benchmarking)
- Provide better observability for operators through built-in metrics and comprehensive system monitoring

**Design Constraints:**
- **No Bento modifications** — ensures adoption is simple and minimizes maintenance costs
- **Separation of concerns** — isolate from on-chain/market activities to avoid feature bloat
- **General utility** — avoid highly-specialized features; remain broadly useful for most provers

## Terminology

- **Worker** - a specific instance of Bento with an external S3 dependency
- **Manager** - a host that coordinates a group of workers and provides S3 service; runs bento-hancho
- **Prover** - the collective system of workers and managers
- **Request** - an inbound proof request; an abstraction over the Bento job(s) required to create the requested proof
- **Job** - the actual proof job initiated on a Bento instance

## Architecture

### System Overview

![system-overview](system.png)

> **Note:** The S3/MinIO service is shared between all Workers. All other Bento components are isolated to individual Workers.

The Manager coordinates Workers through Hancho's components: JobQueue, WorkerRegistry, and APIs. Requests are distributed to Workers based on availability, and job status is monitored for completion or failure.

### High-Level Flow

1. Client submits proof request to Hancho REST API
2. JobQueue assigns UUID and queues the request
3. WorkerRegistry allocates job to least-busy Worker
4. Worker submits job to its Bento instance and monitors status
5. Worker reports status changes to JobQueue
6. JobQueue handles completion, failure, or retry as needed

### Job ID Mapping

Hancho presents its own UUIDs (the Request ID) to clients and translates to/from Bento UUIDs internally. Each job in the database is keyed by its Bento UUID (`jobs.id`) and linked back to the Hancho request (`jobs.request_id`).

1. **Job creation** (`/sessions/create`, `/snark/create`, `/shrink_bitvm2/create`):
   - Hancho creates a Request with a Hancho UUID, returns it to the client
   - Forwards the request to a worker's Bento, which returns a Bento UUID
   - Stores the Bento UUID as the Job ID, linked to the Request

2. **Status queries** (`/sessions/status/:id`, `/snark/status/:id`, `/shrink_bitvm2/status/:id`):
   - Served from Hancho's database (last known status from background polling)
   - **Not** proxied to workers — avoids unnecessary load
   - Receipt URLs in the response point directly to S3 (using the Bento job UUID)
   - If `--s3-external-url` is configured, S3 URLs are rewritten to use the external host

3. **SNARK/compression jobs** (`/snark/create`, `/shrink_bitvm2/create`):
   - Client passes Hancho UUID as `session_id`
   - Hancho translates to the Bento UUID before forwarding to a worker
   - Since S3 is shared, any worker can access the STARK receipt

4. **Asset uploads/downloads** (`/images/*`, `/inputs/*`, `/receipts/*`):
   - Upload URL requests are forwarded to any available worker
   - Receipt download URLs point directly to S3
   - Images and inputs are stored in shared S3, accessible from all workers

## Components

### JobQueue

Manages all inbound proof requests and their associated jobs running on Workers. Handles job lifecycle, retries, and coordination.

#### Request Lifecycle

1. Client submits a proof request to the REST API (identical interface to Bento)
2. Request is assigned a UUID and added to the JobQueue
3. JobQueue requests worker allocation from WorkerRegistry
4. JobQueue monitors job status via Worker updates:
   - **Success** → cache status object for future queries (e.g., `/sessions/status/:job_id`)
   - **Failure** → initiate retry if attempts remain, otherwise mark request as failed
   - **Timeout** → estimated duration exceeded (see [Job Timeout Estimation](#job-timeout-estimation)); treat as failure and retry if possible
   - **Worker offline** → reallocate all running jobs to available workers

Request states: `queued` → `running` → `succeeded` / `failed`

#### Status Messages

Workers communicate job state changes to JobQueue via a shared channel:

```rust
pub enum JobQueueMsg {
    /// Job completed successfully, request fulfilled
    JobSucceeded(JobRequestId, JobStatus),
    /// Job failed, may be retried. Includes status if available
    JobFailed(JobRequestId, Option<JobStatus>),
    /// Job exceeded expected duration
    JobTimeout(JobRequestId),
    /// Worker unreachable, retry all running jobs
    WorkerOffline(WorkerId),
}
```

### WorkerRegistry

Tracks all Workers and provides an aggregated interface for job allocation and worker management. Handles worker registration, deregistration, and load balancing.

#### Responsibilities

- Register and deregister Workers as they come online or go offline
- Distribute job requests to the least-busy Workers
- Provide introspection into Worker state and capacity
- Maintain worker health status

#### Control Messages

The WorkerRegistry receives requests from JobQueue via a shared channel:

```rust
pub enum WorkerRegistryMsg {
    /// Allocate job to an available worker
    RunJob(JobRequestId),
    /// Mark worker as offline, prevent future allocations
    DeregisterWorker(WorkerId),
}
```

### Worker

Monitors job state on an associated Bento instance and provides an interface for interacting with the Worker's REST API and TaskDB.

#### Worker Lifecycle

1. Worker registers with WorkerRegistry via Worker API
2. WorkerRegistry queries running job count and allocates new jobs to least-busy worker
3. Worker submits job to its Bento REST API
4. Worker polls REST API/TaskDB to monitor job state
5. Worker sends status updates to JobQueue and updates database on state changes

Each Worker maintains:
- Connection to its Bento REST API
- Connection to its TaskDB for direct status queries
- Registration state (online/offline)
- Current job load

Job states: `running` → `succeeded` / `failed`

#### Health Detection

Worker health is detected passively through existing interactions:
- **Active jobs:** Job status polling (at `--poll-interval`) doubles as a health check. If a poll fails, the worker is considered unreachable.
- **Job submission:** If submitting a new job to a worker's Bento API fails, the worker is marked offline immediately.
- **Idle workers:** Workers with no running jobs are not actively monitored. An idle worker going offline has no immediate impact — it will be detected when the next job allocation is attempted.

### Hancho API

The API consists of two components:

**REST API** - Identical interface to Bento's REST API, ensuring complete compatibility with existing client applications (e.g., Broker). All Bento endpoints are supported and behave identically from the client's perspective.

**Worker API** - Endpoints for worker management and system introspection. Allows operators to register workers and query worker state.

> **Critical:** The REST API must maintain complete compatibility with Bento's interface to ensure seamless integration with the Broker and other clients.

## Job Scheduling & Execution

### Worker Allocation

Jobs are allocated to the least-busy available worker. The WorkerRegistry tracks each worker's current job load and online status. When the JobQueue needs to run a job, it sends a `RunJob` message to the WorkerRegistry, which selects the worker with the fewest running jobs.

If no workers are online, the request remains queued until a worker becomes available or the request is failed by an operator.

Since clients (eg. Broker) may expect a fixed proof cycle capacity, it is assumed and exepected that all workers have the same capacity. Future work may be done to handle this more optimally.

### Preflight Caching

Clients typically perform a preflight (execute-only) request before submitting a real proof job. Hancho intercepts these requests and caches the results:

1. Client sends a proof request with `execute_only: true`
2. Hancho checks the cache for a matching `(image_id, input_id)` pair
3. **Cache hit:** Return the cached result immediately without forwarding to a worker
4. **Cache miss:** Forward to a worker, cache the result (including cycle count) on completion

Since cycle counts are deterministic for a given (image_id, input_id) pair, cached results never expire.

This provides two benefits:
- Eliminates redundant preflight executions across workers
- Gives Hancho the actual cycle count needed for job timeout estimation

### Job Timeout Estimation

Hancho estimates the expected duration of each job to detect stuck jobs. The timeout is computed as:

```
timeout = (cycle_count / worker_capacity_cycles_per_sec) * timeout_multiplier
```

The cycle count is resolved using the following priority:
1. **Cached preflight result** — actual cycle count from a prior execute-only run for the same (image_id, input_id)
2. **`exec_cycle_limit`** — the upper bound from the proof request (conservative estimate)
3. **No timeout** — if neither is available, the job runs without a timeout deadline

### Retry Policy

When a job fails or times out, the JobQueue may retry the request on a different worker:

- Each request tracks its attempt count against the configured `--max-retries` (default: 2, meaning 3 total attempts)
- Retries are allocated through the WorkerRegistry like any new job
- The failed worker is not excluded from retry allocation (it may have recovered), but the WorkerRegistry's least-busy selection naturally favors other workers
- If all retries are exhausted, the request is marked as `failed`

## Database

SQLite database for storing and persisting shared state across all components.

SQLite provides:
- Lightweight embedded database with no external dependencies
- Sufficient performance for Hancho's coordination workload
- Simple backup and recovery
- ACID guarantees for state consistency

### Schema

#### requests

| Column | Type | Description |
|--------|------|-------------|
| `id` | TEXT PK | Hancho-assigned UUID |
| `proof_type` | TEXT NOT NULL | `Stark` or `Snark` (CHECK constraint) |
| `status` | TEXT NOT NULL | `queued`, `running`, `succeeded`, `failed` |
| `params` | TEXT NOT NULL | JSON-encoded, proof-type-specific request parameters |
| `attempts` | INTEGER | Number of job attempts made |
| `max_retries` | INTEGER | Max retries allowed (from config at time of request) |
| `created_at` | TIMESTAMP | When the request was received |
| `updated_at` | TIMESTAMP | Last status change |

Params JSON varies by proof type:
- **Stark:** `{ "img": "...", "input": "...", "assumptions": [...], "execute_only": bool, "exec_cycle_limit": int }`
- **Snark:** `{ "session_id": "...", "compression_type": "groth16" | "blake3_groth16" }`

The `compression_type` field determines which Bento endpoint is called (`/snark/create` or `/shrink_bitvm2/create`).

#### jobs

| Column | Type | Description |
|--------|------|-------------|
| `id` | TEXT PK | Bento job UUID (returned by the Worker's Bento instance) |
| `request_id` | TEXT FK | References `requests.id` |
| `worker_id` | TEXT FK | References `workers.id` |
| `status` | TEXT NOT NULL | `running`, `succeeded`, `failed` |
| `status_body` | TEXT | JSON-encoded, proof-type-specific status from Bento (cached on each poll) |
| `estimated_duration` | INTEGER | Estimated duration in seconds (cycle_count / worker capacity) |
| `created_at` | TIMESTAMP | When the job was submitted to Bento |
| `updated_at` | TIMESTAMP | Last status change |

#### workers

| Column | Type | Description |
|--------|------|-------------|
| `id` | TEXT PK | Worker name/identifier |
| `bento_api_url` | TEXT | Base URL of the worker's Bento REST API |
| `taskdb_url` | TEXT | Connection string for the worker's TaskDB |
| `capacity` | REAL | Expected proving capacity in cycles/sec |
| `is_online` | BOOLEAN | Whether the worker is currently reachable |
| `registered_at` | TIMESTAMP | When the worker first registered |
| `updated_at` | TIMESTAMP | Last state change |

#### preflights

| Column | Type | Description |
|--------|------|-------------|
| `image_id` | TEXT | Image identifier (composite PK with input_id) |
| `input_id` | TEXT | Input identifier (composite PK with image_id) |
| `cycle_count` | INTEGER | Actual cycle count from execution |
| `result_body` | TEXT | Full Bento response (JSON), returned on cache hits |
| `created_at` | TIMESTAMP | When the preflight result was cached |

## API Reference

### REST API

The REST API provides an identical interface to Bento's REST API, ensuring complete compatibility with existing client applications. All Bento endpoints are supported and behave identically from the client's perspective.

**Reference:** See [bento-api.md](bento-api.md) for the complete Bento REST API reference.

#### Bento Compatibility

See [Job ID Mapping](#job-id-mapping) for how Hancho translates between its own UUIDs and Bento's UUIDs across all endpoint types.

#### Error Handling

Errors follow the same format as Bento (`{"type": "ErrorType", "msg": "..."}`) to maintain client compatibility. Hancho adds its own error types for coordination-specific failures:

| Type | HTTP Code | Description |
|------|-----------|-------------|
| `NoWorkersAvailable` | 503 | No online workers to handle the request |
| `AllRetriesExhausted` | 500 | All retry attempts failed |
| `RequestNotFound` | 404 | Unknown Hancho request/job UUID |

Errors originating from Bento (e.g., `ImageInvalid`, `DbError`) are passed through unchanged.

### Worker API

#### Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/workers/:id` | PUT | Register or update a worker |
| `/workers` | GET | List all workers with status |
| `/workers/:id` | GET | Get worker details |
| `/workers/:id` | DELETE | Deregister a worker |
| `/metrics` | GET | System-wide metrics |
| `/health` | GET | Hancho service health |

#### Worker Registration

Workers are managed dynamically — they register themselves via the Worker API when they come online. Hancho persists worker registration state in the database so that worker records survive restarts.

A worker registration includes:
- **Worker name** — unique identifier for the worker
- **Bento API URL** — base URL of the worker's Bento REST API
- **TaskDB URL** — connection string for the worker's TaskDB
- **Capacity** — expected proving capacity in cycles/sec

## Implementation

### Technology Stack

Hancho aligns with Bento's technology choices where possible to simplify API compatibility:

- **Async runtime:** Tokio
- **HTTP framework:** Axum (same as Bento)
- **Database:** SQLite via sqlx 
- **Worker clients:** reqwest (for calling Worker Bento APIs), sqlx (for querying Postgres/TaskDb)
- **Error handling:** anyhow / thiserror
- **Logging:** tracing
- **CLI parsing:** clap

### Concurrency Model

Each major component runs as an independent Tokio task, communicating via `tokio::sync::mpsc` channels:

```
                  ┌─────────────┐
  HTTP Request ──►│  Axum API   │
                  └──────┬──────┘
                         │ mpsc
                  ┌──────▼──────┐
                  │  JobQueue   │
                  └──────┬──────┘
                         │ mpsc
                  ┌──────▼──────┐
                  │WorkerRegistry│
                  └──────┬──────┘
                    ┌────┼────┐
                    ▼    ▼    ▼
                  Worker tasks
                  (one per worker)
```

- **Axum API task** — handles inbound HTTP requests, sends messages to JobQueue
- **JobQueue task** — receives requests, manages lifecycle, sends allocation requests to WorkerRegistry
- **WorkerRegistry task** — manages worker pool, allocates jobs to workers, spawns per-worker tasks
- **Worker tasks** — one per registered worker; submits jobs to Bento API, polls for status, reports back to JobQueue

Workers report status changes back to the JobQueue via a shared `mpsc` sender (the `JobQueueMsg` enum). The WorkerRegistry receives commands via its own channel (the `WorkerRegistryMsg` enum).

### Configuration

Hancho is configured entirely via CLI arguments. All parameters have sensible defaults.

| Argument | Required | Default | Description                                                                                                                                         |
|----------|----------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------|
| `--db` | No | `hancho.db` | Path to SQLite database file                                                                                                                        |
| `--json` | No | `false` | Output logs in json format                                                                                                                       |
| `--listen` | No | `0.0.0.0:8080` | API listen address and port                                                                                                                         |
| `--max-retries` | No | `2` | Max retry attempts per request (3 total attempts)                                                                                                   |
| `--poll-interval` | No | `10s` | Interval for polling Worker Bento instances for job status                                                                                          |
| `--s3-external-url` | No | *(none)* | Base URL to use when returning S3 URIs to clients. If set, Hancho rewrites S3 URLs in responses to use this host instead of the internal S3 address. |
| `--timeout-multiplier` | No | `2.0` | Multiplier applied to estimated job duration to determine timeout threshold                                                                         |

## Operational Considerations

### Failure Modes & Recovery

#### Worker Failure

- JobQueue detects offline workers via timeout or explicit signal
- Running jobs are reallocated to healthy workers
- Failed worker is marked offline and excluded from future allocation

#### Manager Failure

Since all jobs are started via Hancho, jobs cannot be started during an outage. On recovery:
1. Manager restarts, loads persisted state (JobQueue, WorkerRegistry from SQLite)
2. Reconnects to all registered Workers
3. For each in-flight job (Running state), queries the Worker's TaskDB for status
4. Reconciles: updates JobQueue with actual job state (completed/failed/still-running)
5. Resumes normal operation

#### S3 Failure

MinIO is deployed alongside Hancho on a single machine. If MinIO is unavailable, all jobs fail. This is a known limitation with no HA support at this time.

### Metrics & Observability

Hancho provides centralized metrics collection across all Workers, enabling comprehensive system monitoring.

- `worker_online_count` - number of workers currently marked `Online` in the database
- `worker_offline_count` - number of workers currently marked `Offline` in the database
- `worker_running_jobs_count{worker_id}` - total jobs in `Running` state per worker
- `worker_completed_jobs_count{worker_id}` - total jobs in `Succeeded` state per worker
- `worker_failed_jobs_count{worker_id}` - total jobs in `Failed` state per worker
- `worker_expected_cycles_per_second{worker_id}` - configured proving capacity per worker
- `worker_actual_cycles_per_second{worker_id}` - observed proving capacity per worker
- `worker_external_request_total{worker_id,api_type,request_type,status}` - total number of external requests (TaskDB + Bento API) per worker, labeled by API type, logical request type, and status (`success` / `failure`). Each low-level attempt (including retries) increments this counter once.
- `worker_external_request_duration_seconds{worker_id,api_type,request_type}` - histogram of external request latency in seconds for both TaskDB and Bento API calls, labeled by worker, API type, and logical request type.
- `request_state_count{state}` - total proof requests by request state (`RUNNING`, `SUCCEEDED`, `FAILED`)
- `http_requests_total{method,path,status}` - Hancho HTTP request volume by method, route, and status code
- `http_request_duration` - Hancho HTTP request latency histogram

**Derived Metrics:**
- Aggregate proving capacity across all workers
- Job success/failure rates per worker
- Worker utilization percentages
- Average job completion time

## Known Limitations

- **S3 is single point of failure**: MinIO is deployed to a single machine alongside Hancho. If MinIO is unavailable, all jobs fail.
- **Hancho is single point of failure**: A single Manager runs Hancho. If the Manager is unavailable, no new jobs can be submitted. In-flight jobs on workers continue running and are reconciled on recovery.
- **Network trust model**: Workers and Managers are assumed to communicate over a trusted network (e.g., VPN). The Worker API does not implement authentication.

## Future Improvements

Potential improvements beyond the initial implementation:

**Intelligent Scheduling:**
- Job-aware allocation (match job requirements to worker capabilities)
- Workload prediction and proactive scaling
- Priority-based queue management

**Advanced Retry Logic:**
- Exponential backoff strategies
- Worker affinity for retry attempts
- Failure pattern analysis

**Enhanced Observability:**
- Distributed tracing across Workers
- Real-time alerting on anomalies
- Historical performance analytics

**Automation:**
- Automated worker registration/deregistration
- Self-healing capabilities
- Automated benchmarking and capacity planning
