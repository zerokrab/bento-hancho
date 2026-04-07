# Worker API Reference

This document describes the Worker registration and management API exposed by the Bento Hancho Manager.

Workers call these endpoints to register themselves, report their capacity, and receive job assignments.

## Base URL

All endpoints are relative to the Manager's bind address (default: `http://<manager-host>:8081`).

## Endpoints

### POST /workers/register

Register a new worker with the Manager.

**Request body:**
```json
{
  "api_url": "http://<worker-host>:8080",
  "taskdb_url": "http://<worker-host>:8081",
  "max_cycles": 2147483648
}
```

| Field | Type | Description |
|-------|------|-------------|
| `api_url` | string | Base URL of the worker's Bento REST API |
| `taskdb_url` | string | Base URL of the worker's TaskDB endpoint |
| `max_cycles` | integer | Maximum cycle count this worker can handle per job |

**Response:**
```json
{
  "worker_id": "<uuid>"
}
```

### DELETE /workers/:worker_id

Deregister a worker from the Manager. The worker will no longer receive new job assignments.

In-progress jobs on the deregistered worker are re-queued and assigned to available workers.

**Response:** `204 No Content`

### GET /workers

List all registered workers and their current state.

**Response:**
```json
[
  {
    "id": "<uuid>",
    "api_url": "http://<worker-host>:8080",
    "taskdb_url": "http://<worker-host>:8081",
    "max_cycles": 2147483648,
    "active_jobs": 1,
    "status": "online"
  }
]
```

## Notes

- Workers must register before they will receive jobs. The Manager does not discover workers automatically.
- `max_cycles` is used for job allocation decisions — the Manager will not assign a job whose estimated cycle count exceeds a worker's `max_cycles`.
- Workers are considered offline if job polling consistently fails. Offline workers are removed from the allocation pool; their in-flight jobs are retried.
