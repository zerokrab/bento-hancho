     1|---
     2|title: Introduction
     3|description: What Bento Hancho is, where it fits in the Boundless stack, and how it works.
     4|draft: false
     5|---
     6|
     7|import { Card } from '@astrojs/starlight/components';
     8|
     9|## What is Bento Hancho?
    10|
    11|Bento Hancho is a middleware layer that enables **horizontal scaling of Bento proving infrastructure**.
    12|A single Bento instance is constrained to one host (or a very low-latency network). Hancho removes that
    13|ceiling — it sits between your Broker and multiple independent Bento instances, coordinating proof
    14|requests across all of them.
    15|
    16|:::note
    17|The name comes from Japanese: a *hancho* (班長) is the technical lead of a small group or workstation.
    18|Hancho leads the Bento workers so your Broker doesn't have to.
    19|:::
    20|
    21|## Where it fits
    22|
    23|```
    24|Broker
    25|  └── Bento Hancho (Manager)
    26|        ├── Worker A  →  Bento + GPU + MinIO
    27|        ├── Worker B  →  Bento + GPU + MinIO
    28|        └── Worker C  →  Bento + GPU + MinIO
    29|                              ↑
    30|                         Shared MinIO (S3)
    31|```
    32|
    33|The **Manager** runs `bento-hancho` and exposes a Bento-compatible REST API to your Broker.
    34|Each **Worker** runs a standard Bento instance and registers itself with the Manager.
    35|A shared **MinIO (S3)** instance is accessible by all workers, so receipts and assets are
    36|available regardless of which worker handled a job.
    37|
    38|Your Broker sees a single Bento endpoint. Hancho handles the rest.
    39|
    40|## Key concepts
    41|
    42|| Term | Meaning |
    43||------|---------|
    44|| **Manager** | The host running `bento-hancho`. Receives requests from the Broker, coordinates workers. |
    45|| **Worker** | A registered Bento instance. Executes proof jobs and reports results back to the Manager. |
    46|| **Request** | A proof request from the Broker. Assigned a Hancho UUID; tracked end-to-end. |
    47|| **Job** | The actual Bento job created on a Worker. Bento's UUID is used internally. |
    48|
    49|## What it gives you
    50|
    51|- **Scale out** — add workers to increase throughput. The Broker sends one request; Hancho decides which worker runs it.
    52|- **Reliability** — failed jobs are retried on a different worker automatically (default: 3 attempts).
    53|- **Drop-in compatibility** — Hancho's API is a superset of the Bento REST API. No Broker changes required.
    54|- **Observability** — Prometheus metrics exposed at `/metrics` on the Manager.
    55|
    56|## How a request flows
    57|
    58|1. Broker submits a proof request to the Hancho REST API
    59|2. Hancho assigns a UUID and queues the request
    60|3. The least-busy Worker is selected and the job is forwarded to its Bento instance
    61|4. The Worker polls Bento for status changes and reports back to Hancho
    62|5. On success, Hancho caches the result and returns it to the Broker
    63|6. On failure, Hancho retries on another Worker (if attempts remain)
    64|