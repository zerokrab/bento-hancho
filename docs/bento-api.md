# Bento API Documentation

> **Note:** This document aims to define the Bento API for reference, based on the implementation. It is not an official specification.
>
> Derived from: https://github.com/boundless-xyz/boundless/tree/70f1ef273eb44919b8d9be737a059baf3882100f/bento

## Overview

The Bento API provides a RESTful interface for submitting zero-knowledge proof jobs, managing images and inputs, and retrieving receipts. Bento is a distributed ZKP computation platform built on RISC Zero's zkVM technology.

**Base URL:** `http://localhost:8081` (default)

A client for the Bento API (aka. bonsai-sdk) is available here: https://github.com/risc0/risc0/tree/main/bonsai/sdk.

## Authentication

The API uses an optional API key passed via the `x-api-key` header:

```bash
curl -H "x-api-key: your-api-key" http://localhost:8081/health
```

If no API key is provided, a default user ID is used.

> Note: The API key should not be considered sufficiently secure authentication. The same user ID must be specified when creating and querying a job.

## Error Responses

All errors follow a consistent format:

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
| 400 | Bad Request - Invalid parameters |
| 404 | Not Found - Resource missing |
| 500 | Internal Server Error |

### Error Types

| Type | Description |
|------|-------------|
| `ImageInvalid` | The image name is invalid |
| `ImgAlreadyExists` | The provided image_id already exists |
| `ImageIdMismatch` | The image id does not match the computed id |
| `InputAlreadyExists` | The provided input_id already exists |
| `ReceiptAlreadyExists` | The provided receipt_id already exists |
| `ReceiptMissing` | Receipt does not exist |
| `JournalMissing` | Preflight journal does not exist |
| `DbError` | Database error |
| `InternalErr` | Internal error |

---

## Endpoints

### Health Check

#### GET /health

Check if the API service is running.

**Response:** `200 OK` (empty body)

```bash
curl http://localhost:8081/health
```

---

### Image Management

#### GET /images/upload/:image_id

Request a URL for uploading a RISC Zero ELF image.

**Path Parameters:**
- `image_id` (string) - The desired image identifier (must match the computed image ID)

**Response:** `ImgUploadRes`

```json
{
  "url": "http://host/images/upload/{image_id}"
}
```

```bash
curl "http://localhost:8081/images/upload/abc123"
```

#### PUT /images/upload/:image_id

Upload a RISC Zero ELF image. The image ID is validated against the computed image ID.

**Path Parameters:**
- `image_id` (string) - The image identifier

**Request Body:** Raw binary ELF file

**Response:** `200 OK` on success

```bash
curl -X PUT "http://localhost:8081/images/upload/abc123" \
  --data-binary @image.elf
```

---

### Input Management

#### GET /inputs/upload

Request a URL for uploading input data.

**Response:** `UploadRes`

```json
{
  "url": "http://host/inputs/upload/{input_id}",
  "uuid": "generated-uuid"
}
```

```bash
curl http://localhost:8081/inputs/upload
```

#### PUT /inputs/upload/:input_id

Upload input data for a ZKP job.

**Path Parameters:**
- `input_id` (string) - The input identifier

**Request Body:** Raw binary input data

**Response:** `200 OK` on success

```bash
curl -X PUT "http://localhost:8081/inputs/upload/abc123" \
  --data-binary @input.bin
```

---

### Receipt Management

#### GET /receipts/upload

Request a URL for uploading a receipt.

**Response:** `UploadRes`

```json
{
  "url": "http://host/receipts/upload/{receipt_id}",
  "uuid": "generated-uuid"
}
```

```bash
curl http://localhost:8081/receipts/upload
```

#### PUT /receipts/upload/:receipt_id

Upload a receipt.

**Path Parameters:**
- `receipt_id` (string) - The receipt identifier

**Request Body:** Raw binary receipt data

**Response:** `200 OK` on success

#### GET /receipts/:job_id

Get a URL for downloading a receipt.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Response:** `ReceiptDownload`

```json
{
  "url": "http://host/receipts/stark/receipt/{job_id}"
}
```

```bash
curl "http://localhost:8081/receipts/550e8400-e29b-41d4-a716-446655440000"
```

---

### STARK Proving

#### POST /sessions/create

Submit a new STARK proof job.

**Request Body:** `ProofReq`

```json
{
  "img": "image-uuid",
  "input": "input-uuid",
  "assumptions": ["receipt-url-1", "receipt-url-2"],
  "execute_only": false,
  "exec_cycle_limit": 100000000
}
```

| Field | Type | Description |
|-------|------|-------------|
| `img` | string | RISC Zero ELF image UUID |
| `input` | string | Input data UUID |
| `assumptions` | array | Array of receipt URLs to include as assumptions |
| `execute_only` | boolean | If true, only execute without generating proof |
| `exec_cycle_limit` | integer | Execution cycle limit in millions (default: 100M) |

**Response:** `CreateSessRes`

```json
{
  "uuid": "job-uuid"
}
```

```bash
curl -X POST http://localhost:8081/sessions/create \
  -H "Content-Type: application/json" \
  -d '{
    "img": "abc123",
    "input": "def456",
    "assumptions": [],
    "execute_only": false,
    "exec_cycle_limit": 100000000
  }'
```

#### GET /sessions/status/:job_id

Get the status of a STARK proof job.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Query Parameters:**
- (none)

**Response:** `SessionStatusRes`

```json
{
  "state": "",
  "receipt_url": "http://host/receipts/stark/receipt/{job_id}",
  "error_msg": null,
  "status": "Done|Running|Failed",
  "elapsed_time": null,
  "stats": {
    "cycles": 1000000,
    "segments": 10,
    "total_cycles": 2000000
  }
}
```

| Field | Type | Description |
|-------|------|-------------|
| `status` | string | Job state: "Pending", "Running", "Done", "Failed" |
| `receipt_url` | string? | URL to download receipt if completed |
| `error_msg` | string? | Error message if failed |
| `stats.cycles` | integer? | User cycles consumed |
| `stats.segments` | integer? | Number of segments generated |
| `stats.total_cycles` | integer? | Total cycles including system overhead |

```bash
curl "http://localhost:8081/sessions/status/550e8400-e29b-41d4-a716-446655440000"
```

#### GET /receipts/stark/receipt/:job_id

Download a completed STARK receipt.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Response:** Binary receipt data (raw bytes)

```bash
curl "http://localhost:8081/receipts/stark/receipt/550e8400-e29b-41d4-a716-446655440000" \
  -o receipt.bin
```

#### GET /sessions/exec_only_journal/:job_id

Download the execution journal from an exec-only job.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Response:** Binary journal data (raw bytes)

```bash
curl "http://localhost:8081/sessions/exec_only_journal/550e8400-e29b-41d4-a716-446655440000" \
  -o journal.bin
```

---

### SNARK Proving (Groth16)

#### POST /snark/create

Submit a Groth16 SNARK compression job.

**Request Body:** `SnarkReq`

```json
{
  "session_id": "stark-receipt-uuid"
}
```

| Field | Type | Description |
|-------|------|-------------|
| `session_id` | string | UUID of the STARK receipt to compress |

**Response:** `CreateSessRes`

```json
{
  "uuid": "snark-job-uuid"
}
```

```bash
curl -X POST http://localhost:8081/snark/create \
  -H "Content-Type: application/json" \
  -d '{"session_id": "550e8400-e29b-41d4-a716-446655440000"}'
```

#### GET /snark/status/:job_id

Get the status of a Groth16 SNARK job.

**Path Parameters:**
- `job_id` (UUID) - The SNARK job identifier

**Response:** `SnarkStatusRes`

```json
{
  "status": "Done|Running|Failed",
  "error_msg": null,
  "output": "http://host/receipts/groth16/receipt/{job_id}"
}
```

```bash
curl "http://localhost:8081/snark/status/550e8400-e29b-41d4-a716-446655440000"
```

#### GET /receipts/groth16/receipt/:job_id

Download a Groth16 SNARK receipt.

**Path Parameters:**
- `job_id` (UUID) - The SNARK job identifier

**Response:** Binary receipt data (raw bytes)

```bash
curl "http://localhost:8081/receipts/groth16/receipt/550e8400-e29b-41d4-a716-446655440000" \
  -o groth16_receipt.bin
```

---

### Blake3 Groth16 Compression

#### POST /shrink_bitvm2/create

Submit a Blake3 Groth16 compression job (for BITVM2 shrinkage).

**Request Body:** `SnarkReq`

```json
{
  "session_id": "stark-receipt-uuid"
}
```

**Response:** `CreateSessRes`

```json
{
  "uuid": "job-uuid"
}
```

```bash
curl -X POST http://localhost:8081/shrink_bitvm2/create \
  -H "Content-Type: application/json" \
  -d '{"session_id": "550e8400-e29b-41d4-a716-446655440000"}'
```

#### GET /shrink_bitvm2/status/:job_id

Get the status of a Blake3 Groth16 compression job.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Response:** `SnarkStatusRes`

```json
{
  "status": "Done|Running|Failed",
  "error_msg": null,
  "output": "http://host/receipts/shrink_bitvm2/receipt/{job_id}"
}
```

```bash
curl "http://localhost:8081/shrink_bitvm2/status/550e8400-e29b-41d4-a716-446655440000"
```

#### GET /receipts/shrink_bitvm2/receipt/:job_id

Download a Blake3 Groth16 compressed receipt.

**Path Parameters:**
- `job_id` (UUID) - The job identifier

**Response:** Binary receipt data (raw bytes)

```bash
curl "http://localhost:8081/receipts/shrink_bitvm2/receipt/550e8400-e29b-41d4-a716-446655440000" \
  -o blake3_groth16_receipt.bin
```

---

### Work Receipts

#### GET /work-receipts

List all work receipts with POVW metadata.

**Response:** `WorkReceiptList`

```json
{
  "receipts": [
    {
      "key": "receipt-id",
      "povw_log_id": "0x...",
      "povw_job_number": "123"
    }
  ]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `receipts[].key` | string | Receipt identifier |
| `receipts[].povw_log_id` | string? | POVW log ID if PoVW enabled |
| `receipts[].povw_job_number` | string? | POVW job number if PoVW enabled |

```bash
curl http://localhost:8081/work-receipts
```

#### GET /work-receipts/:receipt_id

Download a specific work receipt.

**Path Parameters:**
- `receipt_id` (string) - The receipt identifier

**Response:** Binary receipt data (raw bytes)

```bash
curl "http://localhost:8081/work-receipts/abc123" \
  -o work_receipt.bin
```

---

## Data Types

### ProofReq

Request to start a STARK proof session.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `img` | string | Yes | RISC Zero ELF image UUID |
| `input` | string | Yes | Input data UUID |
| `assumptions` | array | No | Array of receipt URLs to include as assumptions |
| `execute_only` | boolean | No | If true, only execute without proof (default: false) |
| `exec_cycle_limit` | integer | No | Execution cycle limit in millions |

### SnarkReq

Request to start a SNARK compression job.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `session_id` | string | Yes | UUID of the STARK receipt to compress |

### CreateSessRes

Response from creating a new session/job.

| Field | Type | Description |
|-------|------|-------------|
| `uuid` | string | The created job UUID |

### SessionStatusRes

Response containing STARK job status.

| Field | Type | Description |
|-------|------|-------------|
| `state` | string | (deprecated) |
| `receipt_url` | string? | URL to download receipt |
| `error_msg` | string? | Error message if failed |
| `status` | string | Job state: "Pending", "Running", "Done", "Failed" |
| `elapsed_time` | integer? | Elapsed time (ms) |
| `stats` | object? | Execution statistics |
| `stats.cycles` | integer? | User cycles |
| `stats.segments` | integer? | Number of segments |
| `stats.total_cycles` | integer? | Total cycles |

### SnarkStatusRes

Response containing SNARK job status.

| Field | Type | Description |
|-------|------|-------------|
| `status` | string | Job state: "Pending", "Running", "Done", "Failed" |
| `error_msg` | string? | Error message if failed |
| `output` | string? | URL to download output receipt |

### ImgUploadRes

Response for image upload URL request.

| Field | Type | Description |
|-------|------|-------------|
| `url` | string | Pre-signed URL for uploading |

### UploadRes

Response for generic upload URL request.

| Field | Type | Description |
|-------|------|-------------|
| `url` | string | Pre-signed URL for uploading |
| `uuid` | string | Generated UUID for the resource |

### ReceiptDownload

Response for receipt download URL request.

| Field | Type | Description |
|-------|------|-------------|
| `url` | string | URL to download the receipt |

### WorkReceiptInfo

Work receipt information with POVW metadata.

| Field | Type | Description |
|-------|------|-------------|
| `key` | string | Receipt identifier |
| `povw_log_id` | string? | POVW log ID |
| `povw_job_number` | string? | POVW job number |

### WorkReceiptList

List of work receipts.

| Field | Type | Description |
|-------|------|-------------|
| `receipts` | array | Array of WorkReceiptInfo |

### ErrMsg

Error response format.

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Error type |
| `msg` | string | Error message |

---

## Workflow Example

### Full ZKP Job Flow

1. **Upload an image:**
```bash
IMAGE_ID="abc123"
curl "http://localhost:8081/images/upload/${IMAGE_ID}"
curl -X PUT "http://localhost:8081/images/upload/${IMAGE_ID}" \
  --data-binary @guest.elf
```

2. **Upload input data:**
```bash
curl http://localhost:8081/inputs/upload
# Returns: {"url": "...", "uuid": "def456"}

INPUT_ID="def456"
curl -X PUT "http://localhost:8081/inputs/upload/${INPUT_ID}" \
  --data-binary @input.bin
```

3. **Submit a proof job:**
```bash
curl -X POST http://localhost:8081/sessions/create \
  -H "Content-Type: application/json" \
  -d "{\"img\": \"${IMAGE_ID}\", \"input\": \"${INPUT_ID}\"}"
# Returns: {"uuid": "job-123"}
```

4. **Poll for completion:**
```bash
curl "http://localhost:8081/sessions/status/job-123"
# Returns: {"status": "Done", "receipt_url": "..."}
```

5. **Download receipt:**
```bash
curl "http://localhost:8081/receipts/stark/receipt/job-123" -o receipt.bin
```

### Execute-Only Flow

For jobs that only need execution without proof generation:

```bash
curl -X POST http://localhost:8081/sessions/create \
  -H "Content-Type: application/json" \
  -d '{
    "img": "abc123",
    "input": "def456",
    "execute_only": true
  }'

# Download execution journal
curl "http://localhost:8081/sessions/exec_only_journal/job-123" -o journal.bin
```

---

## Compression Types

Bento supports different proof compression types:

| Type | Description |
|------|-------------|
| `None` | No compression (default STARK) |
| `Groth16` | Groth16 SNARK compression |
| `Blake3Groth16` | Blake3-optimized Groth16 compression (BITVM2) |

---

## Notes

- All upload endpoints use a two-phase approach: first GET the URL, then PUT the actual data
- Receipts are automatically cleaned up from the database after completion but remain in object storage
- The API supports optional POVW (Proof of Verifiable Work) for enhanced security
- Execution cycle limits default to 100 million (100M) cycles
