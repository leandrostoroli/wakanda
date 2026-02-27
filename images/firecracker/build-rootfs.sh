#!/usr/bin/env bash
# Build a Firecracker-compatible ext4 rootfs from the existing wakanda-base Dockerfile.
#
# Steps:
#   1. Build the wakanda-base Docker image
#   2. Create a sparse ext4 filesystem image
#   3. Export the Docker image filesystem into the ext4 image
#   4. Copy the cross-compiled wakanda-agent binary into /usr/local/bin/
#   5. Install the VM init script that starts wakanda-agent on boot
#
# Usage:
#   ./build-rootfs.sh [--agent <path-to-wakanda-agent-binary>] [--size <rootfs-size>]
#
# Requirements:
#   - Docker
#   - Linux (ext4 + losetup + mount)
#   - Root or sudo privileges (for mount/losetup)
#   - Cross-compiled wakanda-agent binary (x86_64-unknown-linux-musl)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BASE_IMAGE_DIR="$PROJECT_ROOT/images/base"
OUTPUT="$SCRIPT_DIR/rootfs.ext4"
ROOTFS_SIZE="1G"
AGENT_BINARY=""
DOCKER_IMAGE_NAME="wakanda-base:latest"
MOUNT_DIR=""
LOOP_DEV=""
CONTAINER_ID=""

usage() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Options:"
    echo "  --agent PATH    Path to cross-compiled wakanda-agent binary"
    echo "                  (default: target/x86_64-unknown-linux-musl/release/wakanda-agent)"
    echo "  --size SIZE     Rootfs image size (default: 1G)"
    echo "  --output PATH   Output path (default: images/firecracker/rootfs.ext4)"
    echo "  -h, --help      Show this help"
    exit 0
}

# Parse arguments
while [[ $# -gt 0 ]]; do
    case "$1" in
        --agent)  AGENT_BINARY="$2"; shift 2 ;;
        --size)   ROOTFS_SIZE="$2"; shift 2 ;;
        --output) OUTPUT="$2"; shift 2 ;;
        -h|--help) usage ;;
        *) echo "Unknown option: $1"; usage ;;
    esac
done

# Default agent binary path
if [[ -z "$AGENT_BINARY" ]]; then
    AGENT_BINARY="$PROJECT_ROOT/target/x86_64-unknown-linux-musl/release/wakanda-agent"
fi

# Validate agent binary exists
if [[ ! -f "$AGENT_BINARY" ]]; then
    echo "ERROR: wakanda-agent binary not found at: $AGENT_BINARY"
    echo ""
    echo "Build it with:"
    echo "  cargo build --release --target x86_64-unknown-linux-musl -p wakanda-agent"
    exit 1
fi

# Ensure running as root (required for mount/losetup)
if [[ $EUID -ne 0 ]]; then
    echo "ERROR: This script must be run as root (needed for mount/losetup)."
    echo "  sudo $0 $*"
    exit 1
fi

cleanup() {
    echo ">>> Cleaning up..."
    if [[ -n "$MOUNT_DIR" ]] && mountpoint -q "$MOUNT_DIR" 2>/dev/null; then
        umount "$MOUNT_DIR"
    fi
    if [[ -n "$LOOP_DEV" ]]; then
        losetup -d "$LOOP_DEV" 2>/dev/null || true
    fi
    if [[ -n "$MOUNT_DIR" ]]; then
        rm -rf "$MOUNT_DIR"
    fi
    if [[ -n "$CONTAINER_ID" ]]; then
        docker rm -f "$CONTAINER_ID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

# --- Step 1: Build the Docker image ---
echo ">>> Step 1: Building wakanda-base Docker image..."
docker build -t "$DOCKER_IMAGE_NAME" "$BASE_IMAGE_DIR"

# --- Step 2: Create sparse ext4 filesystem image ---
echo ">>> Step 2: Creating ${ROOTFS_SIZE} sparse ext4 image at ${OUTPUT}..."
rm -f "$OUTPUT"
truncate -s "$ROOTFS_SIZE" "$OUTPUT"
mkfs.ext4 -F -q "$OUTPUT"

# --- Step 3: Mount and export Docker filesystem into ext4 image ---
echo ">>> Step 3: Exporting Docker image filesystem into ext4 rootfs..."
MOUNT_DIR="$(mktemp -d)"
LOOP_DEV="$(losetup --find --show "$OUTPUT")"
mount "$LOOP_DEV" "$MOUNT_DIR"

# Create a temporary container from the image and export its filesystem
CONTAINER_ID="$(docker create "$DOCKER_IMAGE_NAME")"
docker export "$CONTAINER_ID" | tar -xf - -C "$MOUNT_DIR"
docker rm -f "$CONTAINER_ID" >/dev/null
CONTAINER_ID=""

# --- Step 4: Copy wakanda-agent binary into rootfs ---
echo ">>> Step 4: Installing wakanda-agent into rootfs..."
cp "$AGENT_BINARY" "$MOUNT_DIR/usr/local/bin/wakanda-agent"
chmod 755 "$MOUNT_DIR/usr/local/bin/wakanda-agent"

# --- Step 5: Install VM init script ---
echo ">>> Step 5: Installing VM init script..."
cp "$SCRIPT_DIR/vm-init.sh" "$MOUNT_DIR/init"
chmod 755 "$MOUNT_DIR/init"

# Remove the Docker entrypoint (not used in VM context)
rm -f "$MOUNT_DIR/usr/local/bin/entrypoint.sh"

# Ensure required mount points exist
mkdir -p "$MOUNT_DIR/proc" "$MOUNT_DIR/sys" "$MOUNT_DIR/dev" "$MOUNT_DIR/dev/pts" "$MOUNT_DIR/run" "$MOUNT_DIR/tmp"

# --- Done ---
umount "$MOUNT_DIR"
losetup -d "$LOOP_DEV"
LOOP_DEV=""
MOUNT_DIR=""

IMAGE_SIZE="$(du -h "$OUTPUT" | cut -f1)"
echo ""
echo ">>> rootfs.ext4 built successfully!"
echo "    Path: $OUTPUT"
echo "    Size: $IMAGE_SIZE (sparse: $ROOTFS_SIZE)"
echo ""
echo "    Contents:"
echo "      - Alpine 3.21 base (Python3, Node.js 20, bash, git, curl, jq)"
echo "      - wakanda-agent at /usr/local/bin/wakanda-agent"
echo "      - VM init at /init (boots agent on vsock port 1024)"
