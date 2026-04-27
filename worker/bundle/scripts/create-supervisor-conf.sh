#! /bin/bash
# Supervisor Config Generator
#
# Utilizes env vars to generate a config file for supervisord. See README for more details.
#
# Also substitutes env vars in all service config templates (/storage/supervisor/templates).
#
# Usage: Invoked via `source` by run script, to inherit all env vars.

set -eu

PROVE_CUDA_MPS_PINNED_DEVICE_MEM_LIMIT=${PROVE_CUDA_MEM_LIMIT:-"12G"}
PROVE_CUDA_MPS_ACTIVE_THREAD_PERCENTAGE=${PROVE_CUDA_THREAD_PERCENTAGE:-50}

JOIN_CUDA_MPS_PINNED_DEVICE_MEM_LIMIT=${JOIN_CUDA_MEM_LIMIT:-"12G"}
JOIN_CUDA_MPS_ACTIVE_THREAD_PERCENTAGE=${JOIN_CUDA_THREAD_PERCENTAGE:-50}

# Generate agent configurations based on GPU_AUTOCONF
if [ "$GPU_AUTOCONF" = "1" ]; then
    echo "Using default configuration: 1 prove-agent per GPU, no join agents"
    export MPS_COUNT=0
else
    echo "Using custom GPU configuration. Join enabled."
    echo "PROVE_AGENT_GPU_MAP: ${PROVE_AGENT_GPU_MAP:-not set}"
    echo "JOIN_AGENT_GPU_MAP: ${JOIN_AGENT_GPU_MAP:-not set}"

    # Required to enable joins in bento
    export JOIN_STREAM="1"
    export UNION_STREAM="1"
    # Run MPS for each GPU
    export MPS_COUNT="$GPU_COUNT"

    # Generate prove-agent configurations based on GPU mapping
    # PROVE_AGENT_GPU_MAP format: "0,0,1" means 2 agents on GPU 0, 1 agent on GPU 1
    if [ -n "${PROVE_AGENT_GPU_MAP:-}" ]; then
        IFS=',' read -ra GPU_ASSIGNMENTS <<< "$PROVE_AGENT_GPU_MAP"
        PROVE_AGENTS=${#GPU_ASSIGNMENTS[@]}

        PROVE_AGENT_CONFIGS=""
        for i in "${!GPU_ASSIGNMENTS[@]}"; do
            GPU_ID="${GPU_ASSIGNMENTS[$i]}"
            PROVE_AGENT_CONFIGS+="
[program:prove-agent-$GPU_ID-$i]
priority=1000
command=/usr/bin/bento-agent -t prove --redis-ttl 57600
autostart=true
autorestart=true
startsecs=10
stderr_logfile=/logs/prove-agent-$GPU_ID-$i.err.log
stderr_logfile_maxbytes=10MB
stderr_logfile_backups=3
stdout_logfile=/logs/prove-agent-$GPU_ID-$i.out.log
stdout_logfile_maxbytes=10MB
stdout_logfile_backups=3
environment=
    CUDA_MPS_PIPE_DIRECTORY=\"/tmp/nvidia-mps-$GPU_ID\",
    CUDA_MPS_LOG_DIRECTORY=\"/tmp/nvidia-log-$GPU_ID\",
    CUDA_MPS_PINNED_DEVICE_MEM_LIMIT=\"$GPU_ID=$PROVE_CUDA_MPS_PINNED_DEVICE_MEM_LIMIT\",
    CUDA_MPS_ACTIVE_THREAD_PERCENTAGE=\"$PROVE_CUDA_MPS_ACTIVE_THREAD_PERCENTAGE\",
    DATABASE_URL=\"$DATABASE_URL\",
    REDIS_URL=\"$REDIS_URL\",
    S3_URL=\"$S3_LOCAL_URL\",
    S3_REGION=\"$S3_REGION\",
    S3_BUCKET=\"$S3_BUCKET\",
    S3_ACCESS_KEY=\"$S3_ACCESS_KEY\",
    S3_SECRET_KEY=\"$S3_SECRET_KEY\",
    RUST_LOG=\"$RUST_LOG\",
    RUST_BACKTRACE=\"$RUST_BACKTRACE\",
    REWARD_ADDRESS=\"$REWARD_ADDRESS\"
"
        done
        echo "$PROVE_AGENT_CONFIGS" > /storage/supervisor/templates/prove-agents.template.conf
    else
        echo "Warning: GPU_AUTOCONF is not 1 but PROVE_AGENT_GPU_MAP is not set"
        echo "" > /storage/supervisor/templates/prove-agents.template.conf
    fi

    # Generate join-agent configurations based on GPU mapping
    # JOIN_AGENT_GPU_MAP format: "0,1" means 1 join agent on GPU 0, 1 on GPU 1
    if [ -n "${JOIN_AGENT_GPU_MAP:-}" ]; then
        IFS=',' read -ra JOIN_GPU_ASSIGNMENTS <<< "$JOIN_AGENT_GPU_MAP"

        JOIN_AGENT_CONFIGS=""
        for i in "${!JOIN_GPU_ASSIGNMENTS[@]}"; do
            GPU_ID="${JOIN_GPU_ASSIGNMENTS[$i]}"
            JOIN_AGENT_CONFIGS+="
[program:join-agent-$GPU_ID-$i]
priority=1000
command=/usr/bin/bento-agent -t join --redis-ttl 57600
autostart=true
autorestart=true
startsecs=10
stderr_logfile=/logs/join-agent-$GPU_ID-$i.err.log
stderr_logfile_maxbytes=10MB
stderr_logfile_backups=3
stdout_logfile=/logs/join-agent-$GPU_ID-$i.out.log
stdout_logfile_maxbytes=10MB
stdout_logfile_backups=3
environment=
    CUDA_MPS_PIPE_DIRECTORY=\"/tmp/nvidia-mps-$GPU_ID\",
    CUDA_MPS_LOG_DIRECTORY=\"/tmp/nvidia-log-$GPU_ID\",
    CUDA_MPS_PINNED_DEVICE_MEM_LIMIT=\"$GPU_ID=$JOIN_CUDA_MPS_PINNED_DEVICE_MEM_LIMIT\",
    CUDA_MPS_ACTIVE_THREAD_PERCENTAGE=\"$JOIN_CUDA_MPS_ACTIVE_THREAD_PERCENTAGE\",
    DATABASE_URL=\"$DATABASE_URL\",
    REDIS_URL=\"$REDIS_URL\",
    S3_URL=\"$S3_LOCAL_URL\",
    S3_REGION=\"$S3_REGION\",
    S3_BUCKET=\"$S3_BUCKET\",
    S3_ACCESS_KEY=\"$S3_ACCESS_KEY\",
    S3_SECRET_KEY=\"$S3_SECRET_KEY\",
    RUST_LOG=\"$RUST_LOG\",
    RUST_BACKTRACE=\"$RUST_BACKTRACE\",
    REWARD_ADDRESS=\"$REWARD_ADDRESS\"
"
        done
        echo "$JOIN_AGENT_CONFIGS" > /storage/supervisor/templates/join-agents.template.conf
    else
        echo "" > /storage/supervisor/templates/join-agents.template.conf
    fi
fi

mkdir -p /storage/supervisor/conf.d

for template in /storage/supervisor/templates/*.conf; do
    filename=$(basename "$template")
    template_name="${filename%.template.conf}"

    case "$template_name" in
        tailscale)
            [[ "${ENABLE_TAILSCALE:-false}" == "true" ]] || continue
            ;;
        metrics|promtail)
            [[ "${ENABLE_METRICS:-false}" == "true" ]] || continue
            ;;
    esac

    output_filename="${filename/.template/}"
    envsubst < "$template" > "/storage/supervisor/conf.d/$output_filename"
done
