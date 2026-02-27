#!/bin/sh
# Firecracker VM init script — replaces the Docker entrypoint.
#
# This runs as PID 1 inside the Firecracker microVM.
# Sequence:
#   1. Mount essential virtual filesystems (proc, sys, dev, devpts, tmp, run)
#   2. Configure networking (eth0 via kernel boot args, DHCP, or static default)
#   3. Source /etc/profile.d/*.sh for environment setup
#   4. Start wakanda-agent in foreground on vsock port 1024
#
# The agent communicates with the host over virtio-vsock and logs to
# the serial console (stdout/stderr), which Firecracker captures.
#
# Kernel boot args affecting this script:
#   ip=<addr>::<gateway>:<mask>::eth0:off   — static IP config
#   wakanda.net=dhcp                        — use DHCP instead of static default
#   wakanda.vsock_port=<port>               — override vsock port (default: 1024)

set -e

VSOCK_PORT=1024

# --- Virtual Filesystems ---
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
mkdir -p /dev/pts /dev/shm
mount -t devpts devpts /dev/pts
mount -t tmpfs tmpfs /dev/shm
mount -t tmpfs tmpfs /tmp
mount -t tmpfs tmpfs /run

# --- Parse kernel command line ---
# Extract wakanda-specific boot parameters from /proc/cmdline
CMDLINE="$(cat /proc/cmdline)"

# Check for vsock port override: wakanda.vsock_port=<port>
case "$CMDLINE" in
    *wakanda.vsock_port=*)
        VSOCK_PORT="$(echo "$CMDLINE" | sed 's/.*wakanda.vsock_port=\([0-9]*\).*/\1/')"
        ;;
esac

# Check for DHCP mode: wakanda.net=dhcp
USE_DHCP=false
case "$CMDLINE" in
    *wakanda.net=dhcp*) USE_DHCP=true ;;
esac

# Set hostname
hostname wakanda-sandbox

# --- Networking ---
# Bring up loopback
ip link set lo up

# Bring up eth0 — Firecracker attaches a TAP device as eth0.
# Priority:
#   1. Kernel ip= boot arg (already applied by kernel before init runs)
#   2. DHCP if wakanda.net=dhcp is set
#   3. Static default: 10.0.0.2/24 with gateway 10.0.0.1 (host bridge)
if ip link show eth0 >/dev/null 2>&1; then
    ip link set eth0 up

    # Check if the kernel already configured eth0 via ip= boot arg
    if ip addr show eth0 | grep -q "inet "; then
        echo "wakanda-vm: eth0 configured via kernel boot args"
    elif "$USE_DHCP"; then
        echo "wakanda-vm: configuring eth0 via DHCP"
        if command -v udhcpc >/dev/null 2>&1; then
            udhcpc -i eth0 -s /usr/share/udhcpc/default.script -q -n -t 5
        else
            echo "wakanda-vm: WARNING: DHCP requested but udhcpc not found, falling back to static"
            ip addr add 10.0.0.2/24 dev eth0
            ip route add default via 10.0.0.1
        fi
    else
        # Static default for the Wakanda bridge subnet
        echo "wakanda-vm: configuring eth0 with static defaults (10.0.0.2/24)"
        ip addr add 10.0.0.2/24 dev eth0
        ip route add default via 10.0.0.1
    fi

    # DNS — use host bridge as resolver by default
    if [ ! -f /etc/resolv.conf ] || [ ! -s /etc/resolv.conf ]; then
        echo "nameserver 10.0.0.1" > /etc/resolv.conf
    fi
else
    echo "wakanda-vm: WARNING: eth0 not found, running without network"
fi

# --- Environment ---
# Source profile scripts (same mechanism as the Docker entrypoint)
for f in /etc/profile.d/*.sh; do
    [ -r "$f" ] && . "$f"
done

# --- Signal handling ---
# As PID 1 we must handle signals for graceful shutdown.
# Forward SIGTERM to the agent process.
cleanup() {
    echo "wakanda-vm: received shutdown signal"
    if [ -n "$AGENT_PID" ]; then
        kill -TERM "$AGENT_PID" 2>/dev/null
        wait "$AGENT_PID" 2>/dev/null
    fi
    echo "wakanda-vm: shutdown complete"
    exit 0
}
trap cleanup TERM INT

# --- Agent ---
echo "wakanda-vm: starting agent on vsock port $VSOCK_PORT"

# Start wakanda-agent in the foreground.
# It listens on the specified vsock port for JSON-RPC commands from the host.
# Logs go to stderr → Firecracker serial console.
/usr/local/bin/wakanda-agent --vsock-port "$VSOCK_PORT" &
AGENT_PID=$!

# Wait for the agent process. If it exits unexpectedly, we exit too
# so Firecracker sees a non-zero exit and can report the failure.
wait "$AGENT_PID"
EXIT_CODE=$?

if [ "$EXIT_CODE" -ne 0 ]; then
    echo "wakanda-vm: agent exited with code $EXIT_CODE"
fi

exit "$EXIT_CODE"
