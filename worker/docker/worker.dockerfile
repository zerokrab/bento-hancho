ARG CUDA_RUNTIME_IMG=nvidia/cuda:12.9.1-runtime-ubuntu24.04

# Add application images so we can later extract binaries
FROM nvcr.io/nvidia/k8s/dcgm-exporter:3.3.9-3.6.1-ubuntu22.04 AS dcgm-source

FROM grafana/promtail:3.5 AS promtail-source

FROM tailscale/tailscale:v1.90.8 AS tailscale-source

# Build gost from source — eliminates trust in external CDN binary (see issue #136)
ARG GOST_VERSION=3.2.6
FROM golang:1.24-bookworm AS gost-builder
ARG GOST_VERSION
RUN git clone --depth 1 --branch v${GOST_VERSION} https://github.com/go-gost/gost /tmp/gost && \
    cd /tmp/gost && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /usr/local/bin/gost ./cmd/gost/ && \
    rm -rf /tmp/gost

FROM ${CUDA_RUNTIME_IMG} AS builder

RUN apt-get update && apt-get install -y \
    # System \
    python3 \
    supervisor \
    ca-certificates \
    libssl3 \
    # Services \
    redis \
    postgresql \
    prometheus \
    prometheus-node-exporter \
    # Utils \
    curl \
    vim \
    tar \
    zstd \
    xz-utils \
    net-tools \
    htop \
    nvtop \
    datacenter-gpu-manager \
    gettext-base && \
    rm -rf /var/lib/apt/lists/*

COPY --from=dcgm-source /usr/bin/dcgm-exporter /usr/local/bin/dcgm-exporter
COPY --from=dcgm-source /etc/dcgm-exporter /etc/dcgm-exporter
RUN chmod +x /usr/local/bin/dcgm-exporter

COPY --from=promtail-source /usr/bin/promtail /usr/local/bin/promtail
RUN chmod +x /usr/local/bin/promtail

COPY --from=tailscale-source /usr/local/bin/tailscaled /usr/local/bin/tailscaled
COPY --from=tailscale-source /usr/local/bin/tailscale /usr/local/bin/tailscale
RUN mkdir -p /var/run/tailscale /var/cache/tailscale /var/lib/tailscale

COPY --from=gost-builder /usr/local/bin/gost /usr/bin/gost

RUN mkdir -p /bundle

COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
