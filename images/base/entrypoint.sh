#!/usr/bin/env bash
# Wakanda sandbox entrypoint
#
# Keeps the container alive and ready for command execution via docker exec.
# Sources any environment variables injected via /etc/profile.d/ scripts
# (used when a pool container is upgraded to a sandbox).
#
# Runs under tini (PID 1) which handles SIGTERM forwarding and zombie reaping.

set -e

# Source profile scripts (env vars injected during pool upgrade)
for f in /etc/profile.d/*.sh; do
    [ -r "$f" ] && . "$f"
done

# Signal readiness
echo "wakanda-sandbox: ready"

# Keep container alive — tini forwards SIGTERM to this process for graceful shutdown.
exec sleep infinity
