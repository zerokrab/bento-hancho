# hancho-worker

# Usage

Docker image (private) is available at `ghcr.io/mintybasil/hancho-worker`.

## Env Vars

| Variable                | Required | Description                                   |
|-------------------------|:---------|-----------------------------------------------|
| `BUNDLES_URL`           | Yes      | URL to fetch worker bundle                    |
| `TS_AUTH_KEY`           | Yes      | Tailscale authentication key                  |
| `HOST_ENV`              | Yes      | `production` or `staging`                     |
| `HOST_PLATFORM`         | Yes      | Cloud provider (eg. `novita`, `vast`)         |
| `MANAGER_TS_IP`         | Yes      | Tailscale IP for the manager                  | 
| `MONITORING_TS_IP`      | Yes      | Tailscale IP for observability services       |
| `REWARD_ADDRESS`        | Yes      | POVW rewards address                          |
| `PROM_REMOTE_URL`       | No       | URL to push metrics                           |
| `PROMTAIL_REMOTE_URL`   | No       | URL to push logs                              |
| `HOST_NAME`             | No       | Tailscale hostname (default: worker id)       |
| `SEGMENT_SIZE`          | No       | Bento segment size (default: auto-detect GPU) |
| `BENTO_BINARY_URL`      | No       | URL to fetch agent/rest-api/cli binaries      |
| `GROTH16_ARTIFACTS_URL` | No       | URL to fetch groth16 artifacts                |
| `BLAKE3_ARTIFACTS_URL`  | No       | URL to fetch blake3 groth16 artifacts         |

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

Several services depend on remote connections to other services. For security and ease-of-use Tailscale is used to manage the VPN between workers and their dependencies.

Due to limitations of running Tailscale inside a non-privileged Docker container, we use [`gost`](https://gost.run/en/concepts/proxy/) as a lightweight SOCKS5 proxy to route all container traffic through Tailscale (see [gost.template.yml](/bundle/configs/gost.template.yml)).  

## Storage

The `/storage` path is used for all data the needs to be persisted.
- `/storage/vars` - Variables persisted from scripts
- `/storage/bin` - Downloaded binaries
- `/storage/configs` - Config files
- `/storage/logs` - All supervisord service stdout/stderr logs
- `/storage/supervisor` - Supervisor config files
