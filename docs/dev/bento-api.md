# Bento REST API Reference

This document describes the Bento REST API endpoints that Bento Hancho proxies and exposes to clients.

Hancho presents a Bento-compatible API surface — clients interact with Hancho exactly as they would with a direct Bento instance.

## Base URL

All endpoints are relative to the Manager's bind address (default: `http://<manager-host>:8081`).

## Endpoints

### Session (STARK) Jobs

#### POST /sessions/create

Create a new STARK proving session.

**Request body:**
```json
{
  "img": "<image-id>",
  "input": "<input-id>",
  "assumptions": []
}
```

**Response:**
```json
{
  "uuid": "<hancho-request-uuid>"
}
```

#### GET /sessions/status/:uuid

Get the status of a STARK session.

**Response:**
```json
{
  "status": "RUNNING" | "SUCCEEDED" | "FAILED",
  "error_msg": null,
  "stats": {
    "segments": 1,
    "total_cycles": 1048576,
    "user_cycles": 800000
  },
  "receipt_url": "http://<s3-host>/<bucket>/receipts/<bento-uuid>.zkp"
}
```

### SNARK Jobs

#### POST /snark/create

Create a SNARK compression job from a completed STARK session.

**Request body:**
```json
{
  "session_id": "<hancho-stark-uuid>"
}
```

**Response:**
```json
{
  "uuid": "<hancho-snark-uuid>"
}
```

#### GET /snark/status/:uuid

Get the status of a SNARK job.

**Response:**
```json
{
  "status": "RUNNING" | "SUCCEEDED" | "FAILED",
  "output": {
    "snark": { ... }
  },
  "error_msg": null
}
```

### BitVM2 Shrink Jobs

#### POST /shrink_bitvm2/create

Create a BitVM2 shrink job.

**Request body:**
```json
{
  "session_id": "<hancho-stark-uuid>"
}
```

**Response:**
```json
{
  "uuid": "<hancho-shrink-uuid>"
}
```

#### GET /shrink_bitvm2/status/:uuid

Get the status of a BitVM2 shrink job.

**Response:**
```json
{
  "status": "RUNNING" | "SUCCEEDED" | "FAILED",
  "output": { ... },
  "error_msg": null
}
```

### Image Management

#### POST /images/upload

Request a presigned upload URL for a program image.

**Response:**
```json
{
  "url": "http://<s3-host>/<bucket>/images/<image-id>",
  "uuid": "<image-id>"
}
```

#### GET /images/:uuid/download

Get a presigned download URL for a program image.

**Response:**
```json
{
  "url": "http://<s3-host>/<bucket>/images/<image-id>"
}
```

### Input Management

#### POST /inputs/upload

Request a presigned upload URL for job inputs.

**Response:**
```json
{
  "url": "http://<s3-host>/<bucket>/inputs/<input-id>",
  "uuid": "<input-id>"
}
```

## Error Format

All errors follow the Bento error format for client compatibility:

```json
{
  "type": "ErrorType",
  "msg": "Human-readable error message"
}
```

Common error types:
- `NotFound` — requested resource does not exist
- `InvalidRequest` — malformed or missing required fields
- `InternalError` — unexpected server-side failure

## Notes

- All UUIDs returned by Hancho are Hancho-generated. Bento's internal UUIDs are never exposed to clients.
- Receipt URLs use the Bento UUID internally (stored in S3 under the Bento job key) but are rewritten using `--s3-external-url` if configured.
- Status endpoints are served from Hancho's local database — they do not proxy to workers on each call.
