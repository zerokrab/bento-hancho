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
    /// Register a new worker
    RegisterWorker(WorkerInfo, oneshot::Sender<WorkerId>),
    /// Deregister an existing worker
    DeregisterWorker(WorkerId),
    /// Allocate a job to a worker
    AllocateJob(JobRequest, oneshot::Sender<Option<WorkerId>>),
    /// Get current worker states
    GetWorkers(oneshot::Sender<Vec<WorkerState>>),
}
```

### Worker

Represents a single Bento instance. Manages the lifecycle of jobs on that instance, polls for status updates, and reports back to the JobQueue.

#### Responsibilities

- Submit jobs to Bento via REST API
- Poll Bento job status (REST + TaskDB)
- Translate Bento UUIDs to Hancho Request IDs
- Report status changes to JobQueue
- Detect and report when the Bento instance becomes unreachable

## REST API

Hancho exposes a Bento-compatible REST API. See [bento-api.md](bento-api.md) for the full reference.

### Worker API

See [worker-api.md](worker-api.md) for the worker registration and management endpoints.

## Database Schema

Four tables defined in `migrations/1_hanchodb.sql`:

- `workers` — registered Bento instances (api_url, taskdb_url, max_cycles)
- `requests` — inbound proof requests with Hancho UUIDs, state, retry count, params JSON
- `worker_jobs` — Bento job UUIDs linked to requests, with timeout deadlines
- `exec_stats` — preflight cache keyed by `(image_id, input_id)`

## Configuration

### CLI Flags

| Flag                   | Default        | Description |
|------------------------|----------------|-------------|
| `--bind-addr`          | `0.0.0.0:8081` | Bind address and port for the REST API |
| `--db`                 | `hancho.db`    | Path to SQLite database file |
| `--poll-interval`      | 10             | Poll interval in seconds for worker job status |
| `--timeout-multiplier` | `2.0`          | Multiplier applied to estimated job duration to set timeout |
| `--max-retries`        | 3              | Maximum number of attempts per request (including first run) |
| `--s3-external-url`    | *(none)*       | Rewrite S3 URLs in responses to use this base URL |
| `--json`               | `false`        | Emit logs in JSON format |

### Environment Variables

| Variable           | Default      | Description |
|--------------------|--------------|-------------|
| `S3_URL`           | *(required)* | S3 / MinIO endpoint URL |
| `S3_BUCKET`        | *(required)* | S3 / MinIO bucket name |
| `S3_ACCESS_KEY`    | *(required)* | S3 / MinIO access key |
| `S3_SECRET_KEY`    | *(required)* | S3 / MinIO secret key |
| `S3_REGION`        | `us-west-2`  | S3 region (any value when using MinIO) |
| `S3_EXTERNAL_URL`  | *(none)*     | Equivalent to `--s3-external-url` |

## Job Timeout Estimation

Hancho estimates job duration using cached execution statistics (`exec_stats`). For execute-only requests, the estimated duration is:

```
timeout = (cycle_count / worker_capacity) * timeout_multiplier
```

If no cached stats exist, a default timeout is applied.

## Known Limitations

- Worker health is detected passively (via job poll failures) rather than active health checks
- The Manager is a single point of coordination; in-flight jobs survive a Manager restart via DB recovery, but the queue is not replicated
- No built-in rate limiting on inbound requests
