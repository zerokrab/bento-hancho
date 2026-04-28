# AGENTS.md

This file provides guidance to agents when working with code in this repository.

## Development & Testing

The primary workflow for testing changes is `testing/run.sh`, which builds a bundle from `bundle/`, packages it as a tarball served by a local nginx fileserver, builds the Docker image, and starts the worker container.

```bash
# Run from the worker/ directory
cd worker

# Run the worker (requires a Tailscale auth key)
TS_AUTH_KEY=*** ./testing/run.sh

# Run with a clean slate (wipes postgres, redis, logs, and vars)
TS_AUTH_KEY=*** ./testing/run.sh clean
```

Set `SKIP_R0_INIT=true` as a container env var to skip fetching risc0 artifacts (groth16, blake3, bento binaries) during development.

`gost` is compiled from source inside the Docker build (multi-stage, `gost-builder` stage).
No pre-downloaded binary is required. See `worker/docker/worker.dockerfile`.

Everything in `worker/testing/worker-storage` is generated from tests and should not be directly modified.

## Architecture

### Bundle System

The worker image is intentionally minimal. Almost all logic lives in the **bundle** (`bundle/`), which is a tarball fetched at container startup from a remote URL (`BUNDLES_URL`). This enables remote updates without rebuilding the image.

**Bundle contents:**
- `bundle/scripts/` — Shell scripts copied to `/storage/scripts/`
- `bundle/configs/` — `*.template.*` config files copied to `/storage/configs/`
- `bundle/supervisor/` — Supervisord config and service templates

### Startup Sequence

1. `docker/entrypoint.sh` — Fetches the latest bundle from R2 if the cached version differs, then runs `bundle/setup.sh` to install it into `/storage/`, then execs `/storage/scripts/run.sh`
2. `bundle/scripts/run.sh` — Sets all env vars, generates supervisor config files from templates using `envsubst`, initializes postgres (first run only via `setup-postgres.sh`), then execs `supervisord`
3. `supervisord` — Manages all services; loads configs from `/storage/supervisor/conf.d/`
4. `startup-coordinator.sh` — Runs as a supervisord service; waits for tailscale and postgres, then starts remaining services (`supervisorctl start all`), waits for the REST API, then registers with the manager via `hancho-register.sh`

### Supervisor Services

Services are defined in `bundle/supervisor/templates/` as `*.template.conf` files. `create-supervisor-conf.sh` processes them with `envsubst` into `/storage/supervisor/conf.d/`, skipping templates whose mode flags are off.

Key services and their startup priority:
- `tailscaled` (priority 1), `tailscale-up` (2) — autostart, included only when `ENABLE_TAILSCALE=true`
- `gost` (priority 3) — always autostarts
- `postgres`, `redis` — autostart
- `startup-coordinator` — autostart, coordinates delayed start of other services
- `prove-agents`, `join-agents`, `exec-agent`, `aux-agent`, `rest-api` — started by coordinator
- `metrics` (prometheus + dcgm-exporter), `promtail` — included only when `ENABLE_METRICS=true`

### Networking

`gost` always runs and proxies outbound traffic. Services inside the container always use fixed localhost ports (`:8082`, `:9000`, `:7001`, `:7002`) — only gost's forwarder targets change between modes.

- `ENABLE_TAILSCALE=true`: `tailscaled` runs with `--tun=userspace-networking` and exposes SOCKS5 on `localhost:1055`. Gost forwarders route through that chain, so `MANAGER_URL`/`S3_URL`/etc. can point at tailnet addresses.
- `ENABLE_TAILSCALE=false`: Gost forwards TCP directly to the supplied URLs.

The gost config comes from one of two templates picked at boot based on `ENABLE_TAILSCALE`: `gost.tailscale.template.yml` (with SOCKS5 chain) or `gost.direct.template.yml` (no chain). Both templates always include all five forwarders (manager, s3, prometheus, promtail, postgres-proxy); when `ENABLE_METRICS=false` the prometheus/promtail forwarders are still defined but point at placeholder addresses since no service uses them.

`run.sh` parses host/port/path out of each user URL to populate gost's forward targets, then exports localhost-rewritten URL counterparts (`MANAGER_LOCAL_URL`, `S3_LOCAL_URL`, `PROMETHEUS_LOCAL_URL`, `PROMTAIL_LOCAL_URL`) for services to consume — the originals (`MANAGER_URL`, `S3_URL`, `PROMETHEUS_URL`, `PROMTAIL_URL`) are preserved.

**Gost** additionally exposes an inbound TCP proxy on `0.0.0.0:15432` that forwards to the local postgres at `127.0.0.1:5432`, allowing the manager to connect to the worker's taskdb.

### Storage Layout

All persisted data lives under `/storage` (mounted volume):
- `/storage/scripts/` — Installed bundle scripts
- `/storage/configs/` — Generated (envsubst'd) config files
- `/storage/supervisor/` — Supervisord configs (`conf.d/`) and templates
- `/storage/bin/` — Downloaded bento binaries (`bento-agent`, `bento-rest-api`, `bento-cli`)
- `/storage/artifacts/` — Risc0 proving artifacts (`groth_16/`, `blake3_groth16/`)
- `/storage/vars/` — Persisted state flags (`.worker_id`, `.db_initialized`, `.bento_url`, etc.)
- `/storage/logs/` — All supervisord service logs
- `/storage/postgres/` — Postgres data directory (`$PGDATA`)

### Config Template Pattern

All configs are stored as `*.template.*` files with `${VAR}` placeholders. `run.sh` exports all required env vars, then `envsubst` substitutes them to produce the final config. Supervisor configs use `%(ENV_VAR)s` syntax instead (native supervisord feature).

### Agent Configuration

Two modes controlled by `GPU_AUTOCONF`:
- `GPU_AUTOCONF=1` (default): 1 prove-agent per GPU, no join agents, no MPS
- `GPU_AUTOCONF=0`: Manual mode using `PROVE_AGENT_GPU_MAP` and `JOIN_AGENT_GPU_MAP` (comma-separated GPU IDs), enables NVIDIA MPS for GPU sharing between agents

Segment size auto-detected from GPU model (4090→19, 5090→21, 2080→17) unless `SEGMENT_SIZE` is set.

### Registration

After all services start, `hancho-register.sh` registers the worker with the manager at `$MANAGER_LOCAL_URL/workers/<id>` (`http://localhost:8082/...`, forwarded via gost to the user-provided `$MANAGER_URL`).

With `ENABLE_TAILSCALE=true`, the worker reports its tailnet IP as the reachable REST/taskdb address; port 15432 (gost inbound proxy) fronts postgres for the manager. With Tailscale off, `EXTERNAL_API_URL` and `EXTERNAL_TASKDB_URL` are reported instead — the operator is responsible for ensuring those are routable from the manager.
