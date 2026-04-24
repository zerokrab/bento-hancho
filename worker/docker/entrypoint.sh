#!/bin/bash
set -e

echo "Starting worker entrypoint..."

# Handle TAILLSCALE_AUTH_KEY (deprecated, use ENABLE_TAILSCALE instead)
if [ -n "$TAILSCALE_AUTH_KEY" ]; then
    echo "WARNING: TAILSCALE_AUTH_KEY is deprecated, use ENABLE_TAILSCALE instead"
fi

# Default ENABLE_TAILSCALE to "true" if not set (opt-out behavior)
if [ -z "${ENABLE_TAILSCALE}" ]; then
    ENABLE_TAILSCALE="true"
fi

echo "ENABLE_TAILSCALE=$ENABLE_TAILSCALE"

if [ "$ENABLE_TAILSCALE" = "true" ]; then
    echo "Starting Tailscale..."

    # Authenticate using the auth key
    tailscale up --authkey "$TAILSCALE_AUTH_KEY" --accept-routes --accept-dns &
    TS_PID=$!

    echo "Tailscale started with PID $TS_PID"

    # Wait a bit for Tailscale to connect
    sleep 5

    echo "Starting gost tunnel..."

    # Run gost as a TCP tunnel using the Tailscale IP
    gost -L tcp://:443 -L tcp://:8081 -F socks5://127.0.0.1:1080 &
    GOST_PID=$!

    echo "gost started with PID $GOST_PID"

    # Handle cleanup for tailscale and gost
    trap "echo 'Stopping gost and tailscale...'; kill $GOST_PID 2>/dev/null; kill $TS_PID 2>/dev/null; tailscale down 2>/dev/null; exit 0" SIGTERM SIGINT

    # Wait for gost to exit (it should run in foreground)
    wait $GOST_PID
else
    echo "Tailscale disabled via ENABLE_TAILSCALE=false"

    # Still run gost in forwarding mode for local networking
    # This allows the worker to serve requests without Tailscale
    echo "Starting gost in local mode..."
    gost -L tcp://:443 -L tcp://:8081 &
    GOST_PID=$!

    echo "gost started with PID $GOST_PID"

    # Handle cleanup for gost only
    trap "echo 'Stopping gost...'; kill $GOST_PID 2>/dev/null; exit 0" SIGTERM SIGINT

    # Wait for gost to exit
    wait $GOST_PID
fi