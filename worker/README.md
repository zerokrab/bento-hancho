# hancho-worker

# Usage

Docker image (private) is available at `ghcr.io/mintybasil/hancho-worker`.

## Env Vars

| Variable                | Required                | Description                                   |
|-------------------------|:------------------------|-----------------------------------------------|
| `HOST_ENV`              | Yes                     | eg. `production` or `staging`                     |
| `HOST_PLATFORM`         | Yes                     | eg. `novita`, `vast`, `self-hosted`         |
| `HOST_NAME`             | No                      | Tailscale hostname (default: worker id)       |
| `REWARD_ADDRESS`        | Yes                     | POVW rewards address                          |
| `BUNDLES_URL`           | No                     | URL to fetch worker bundle                    |
| `MANAGER_URL`           | Yes                     | URL for the hancho API               |
| `S3_URL`                | Yes                     | URL to S3/minio                               |
| `S3_BUCKET`             | No (default `workflow`) | S3 bucket name                                |
| `S3_ACCESS_KEY`         | No (default `admin`)    | S3 access key                                 |
| `S3_SECRET_KEY`         | No (default `password`) | S3 secret key                                 |
| `ENABLE_TAILSCALE`      | No (default `false`)    | Run tailscaled + route outbound via TS SOCKS5 |
| `TS_AUTH_KEY`           | When TS enabled              | Tailscale authentication key                  |
| `EXTERNAL_API_URL`      | When TS disabled         | Worker's reachable REST API URL (for manager) |
| `EXTERNAL_TASKDB_URL`   | When TS disabled         | Worker's reachable taskdb URL (for manager)   |
| `ENABLE_METRICS`        | No (default `false`)    | Start prometheus, dcgm-exporter, and promtail |
| `PROMETHEUS_URL`        | When metrics enabled         | Prometheus remote-write URL                   |
| `PROMTAIL_URL`          | When metrics enabled        | Promtail/Loki push URL                        |
| `BENTO_BINARY_URL`      | No                      | URL to fetch agent/rest-api/cli binaries      |
| `GROTH16_ARTIFACTS_URL` | No                      | URL to fetch groth16 artifacts                |
| `BLAKE3_ARTIFACTS_URL`  | No                      | URL to fetch blake3 groth16 artifacts         |
| `SEGMENT_SIZE`          | No                      | Bento segment size (default: auto-detect by GPU) |

### Networking modes

#### With Tailscale (`ENABLE_TAILSCALE=true`)

The worker joins your tailnet and uses tailnet addresses for traffic in both
directions.

- Set `TS_AUTH_KEY` to a Tailscale auth key.
- Set `MANAGER_URL` and `S3_URL` to tailnet hostnames or IPs
  (e.g. `http://manager.tailnet:8082`).
- `EXTERNAL_API_URL` / `EXTERNAL_TASKDB_URL` are not needed — the worker
  derives its tailnet IP at startup and registers itself with the manager.

#### Without Tailscale (`ENABLE_TAILSCALE=false`, default)

You provide direct URLs and are responsible for routing between the worker
and manager.

- Set `MANAGER_URL` and `S3_URL` to URLs the worker can reach (public, VPC,
  etc.).
- Set `EXTERNAL_API_URL` to the URL where the manager can reach this
  worker's REST API (e.g. `http://10.0.1.5:8081`). The REST API
  listens on port `8081`.
- Set `EXTERNAL_TASKDB_URL` to a postgres connection string the manager can
  use (e.g. `postgresql://worker:password@10.0.1.5:5432/taskdb`). Postgres
  listens on port `5432`.

## Storage

For persistence, mount a local directory or volume under `/storage` in the container. 

## Prove Agent Configuration
A worker can run different prove/join agent configurations depending on the GPUs available.

> Note: Segment size will be automatically detected, unless SEGMENT_SIZE is set.

### Option 1: Prove Agent Only
Specify `GPU_AUTOCONF=1`. Runs 1 prove agent per GPU, no join agents.

### Option 2: Manual Config
Specify `GPU_AUTOCONF=0` and these additional parameters to manually configure agents.

- `PROVE_AGENT_GPU_MAP` - allocate prove agents to specific GPUs (see below)
- `JOIN_AGENT_GPU_MAP` - allocate join agents to specific GPUs (see below)
- `PROVE_CUDA_MEM_LIMIT` - maximum VRAM prove agents can consume
- `JOIN_CUDA_MEM_LIMIT` - maximum VRAM join agents can consume
- `PROVE_CUDA_THREAD_PERCENTAGE` - % of bandwidth prove agents can utilize
- `JOIN_CUDA_THREAD_PERCENTAGE` - % of bandwidth join agents can utilize

For `PROVE_AGENT_GPU_MAP` and `JOIN_AGENT_GPU_MAP` - eg. `JOIN_AGENT_GPU_MAP=0,0,1` means two join agent on GPU0, one on GPU1, and none on any other GPUs.

### Recommended Configurations
 
For 8 x 4090s:
```
PROVE_AGENT_GPU_MAP="1,1,2,2,3,3,4,4,5,5,6,6,7,7"
JOIN_AGENT_GPU_MAP="0,0,0,0,0,0"
PROVE_CUDA_MEM_LIMIT="12G"
PROVE_CUDA_THREAD_PERCENTAGE=65
JOIN_CUDA_MEM_LIMIT="4G"
JOIN_CUDA_THREAD_PERCENTAGE=25
```
For 8 x 5090s:
```
PROVE_AGENT_GPU_MAP="0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7"
JOIN_AGENT_GPU_MAP="0,1,2,3,4,5,6,7"
PROVE_CUDA_MEM_LIMIT="14G"
PROVE_CUDA_THREAD_PERCENTAGE=50
JOIN_CUDA_MEM_LIMIT="3G"
JOIN_CUDA_THREAD_PERCENTAGE=50
```

# Architecture

## Docker Image
The hancho-worker image is a minimal shell for a worker instance. To allow for remote updating, and to reduce image size, many dependencies are loaded at runtime rather than being baked into the image. This includes the scripts and configuration files for every services.

The image (`worker.dockerfile`) amends the Nvidia Runtime image with several critical dependencies (eg. gost, prometheus, supervisord). It also includes the `entrypoint.sh` script which is responsible for the initial startup of the container.

### Startup/Init Process

1. Container invokes `entrypoint.sh`
   1. Fetches and initializes latest bundle from R2, if available ([setup.sh](/bundle/setup.sh))
      1. Checks for risc0 dependencies, fetches/updates them as necessary
   2. Creates worker ID, if not already set
2. Ensure all config files have been created and populated with env vars ([run.sh](/bundle/scripts/run.sh))
3. Start supervisord

## Networking/VPN

The worker uses [`gost`](https://gost.run/en/concepts/proxy/) as a lightweight
TCP proxy that sits between in-container services and their remote targets
(manager, S3, monitoring). Gost always runs; one of two templates
([`gost.tailscale.template.yml`](/bundle/configs/gost.tailscale.template.yml) or
[`gost.direct.template.yml`](/bundle/configs/gost.direct.template.yml)) is
selected at boot based on `ENABLE_TAILSCALE` and rendered with the
user-supplied URLs.

When `ENABLE_TAILSCALE=true`, `tailscaled` runs in userspace networking mode
and exposes a SOCKS5 server on `localhost:1055`. Gost's forwarders chain
through that SOCKS5 server so traffic exits via the tailnet. When Tailscale is
off, gost forwards TCP directly.

Services always talk to gost's fixed localhost ports (`:8082`, `:9000`,
`:7001`, `:7002`), regardless of mode.

## Storage

The `/storage` path is used for all data the needs to be persisted.
- `/storage/vars` - Variables persisted from scripts
- `/storage/bin` - Downloaded binaries
- `/storage/configs` - Config files
- `/storage/logs` - All supervisord service stdout/stderr logs
- `/storage/supervisor` - Supervisor config files
