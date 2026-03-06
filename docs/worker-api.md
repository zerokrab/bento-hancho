# Worker API Documentation

## Overview

The Worker API provides a RESTful interface for registering Bento workers (proving instances) with Hancho, listing their status, and deregistering them. Registered workers persist across Hancho restarts.

**Base URL:** `http://localhost:8081` (default)

Workers are identified by a unique `worker-id` (string) which they specify during registration.

## Error Responses

All errors follow the same format as the Bento API:

```json
{
  "type": "ErrorType",
  "msg": "Human-readable error message"
}
```

### HTTP Status Codes

| Code | Description |
|------|-------------|
| 200 | Success |
| 404 | Not Found — Worker does not exist |
| 500 | Internal Server Error — Registration or server error |
| 503 | Service Unavailable — No workers online (e.g. when allocating jobs) |

### Error Types (Worker API)

| Type | Description |
|------|-------------|
| `RegistrationErr` | Worker registration or lifecycle error (e.g. already registered, initialization failed, database error) |
| `NoWorkersOnline` | No workers are currently online (returned in contexts that require at least one worker) |

---

## Endpoints

### Worker Management

#### PUT /workers/:id

Register a new worker or update an existing worker's configuration.

**Path Parameters:**
- `id` (string) — Unique worker identifier. Use a stable id (e.g. hostname or logical name) so the same worker is updated on re-registration.

**Request Body:** `WorkerConfig`

```json
{
  "api_url": "http://worker1:8081",
  "taskdb_url": "postgres://user:pass@worker1:5432/taskdb",
  "max_cycles": 1000000
}
```

| Field         | Type   | Required | Description                                            |
|---------------|--------|----------|--------------------------------------------------------|
| `api_url`     | string | Yes      | Base URL of the worker's Bento REST API                |
| `taskdb_url`  | string | Yes      | Connection string for the worker's TaskDB (Postgres)   |
| `max_cycles`  | number | Yes      | Expected proving capacity in cycles per second         |

**Response:** `200 OK` (empty body) on success.

**Example:**

```bash
curl -X PUT http://localhost:8081/workers/worker1 \
  -H "Content-Type: application/json" \
  -d '{
    "api_url": "http://worker1:8081",
    "taskdb_url": "postgres://user:pass@worker1:5432/taskdb",
    "max_cycles": 1000000
  }'
```

---

#### GET /workers

List all registered workers and their current status.

**Response:** Array of `WorkerInfo`

```json
[
  {
    "id": "worker1",
    "config": {
      "api_url": "http://worker1:8081",
      "taskdb_url": "postgres://user:pass@worker1:5432/taskdb",
      "max_cycles": 1000000
    },
    "is_online": true,
    "running_jobs": ["req-uuid-1", "req-uuid-2"]
  }
]
```

| Field              | Type    | Description                                      |
|--------------------|---------|--------------------------------------------------|
| `id`               | string  | Worker identifier                                |
| `config`           | object  | Worker configuration (`WorkerConfig`)            |
| `is_online`        | boolean | Whether the worker is currently considered online |
| `running_jobs`     | array   | List of request IDs for jobs currently on this worker |

**Example:**

```bash
curl http://localhost:8081/workers
```

---

#### GET /workers/:id

Get details for a specific worker.

**Path Parameters:**
- `id` (string) — Worker identifier

**Response:** `WorkerInfo`

```json
{
  "id": "worker1",
  "config": {
    "api_url": "http://worker1:8081",
    "taskdb_url": "postgres://user:pass@worker1:5432/taskdb",
    "max_cycles": 1000000
  },
  "is_online": true,
  "running_jobs": ["req-uuid-1"]
}
```

**Response (error):** `404 Not Found` if the worker does not exist (error type: `RegistrationErr`).

**Example:**

```bash
curl http://localhost:8081/workers/worker1
```

---

#### DELETE /workers/:id

Deregister a worker. The worker is removed from Hancho and will no longer receive new jobs. Existing jobs on that worker continue to be polled until they complete or timeout.

**Path Parameters:**
- `id` (string) — Worker identifier

**Response:** `200 OK` (empty body) on success.

**Response (error):** `404 Not Found` if the worker does not exist (error type: `RegistrationErr`).

**Example:**

```bash
curl -X DELETE http://localhost:8081/workers/worker1
```
