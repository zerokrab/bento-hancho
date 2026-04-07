ARG CUDA_RUNTIME_IMG=nvidia/cuda:12.9.1-runtime-ubuntu24.04

# Add application images so we can later extract binaries
FROM nvcr.io/nvidia/k8s/dcgm-exporter:3.3.9-3.6.1-ubuntu22.04 AS dcgm-source

FROM grafana/promtail:3.5 AS promtail-source

FROM tailscale/tailscale:v1.90.8 AS tailscale-source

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

COPY ../gost /usr/bin/gost
RUN chmod +x /usr/bin/gost

RUN mkdir -p /bundle

COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
