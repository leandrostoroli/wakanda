#!/usr/bin/env bash
# Download Firecracker binary and a compatible Linux kernel for local development.
#
# Downloads are placed in images/firecracker/bin/ and are gitignored.
#
# Usage:
#   ./download-deps.sh [--arch <aarch64|x86_64>] [--fc-version <version>]
#
# Requirements:
#   - curl
#   - tar (for release archive extraction)
#   - sha256sum or shasum (for checksum verification)
#
# Versions:
#   Firecracker: v1.14.0  (https://github.com/firecracker-microvm/firecracker/releases/tag/v1.14.0)
#   Kernel:      vmlinux-5.10 from Firecracker CI artifacts

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_DIR="$SCRIPT_DIR/bin"

# --- Versions ---
FC_VERSION="v1.14.0"

# SHA256 checksums for the Firecracker release tarballs (from official .sha256.txt assets).
FC_SHA256_x86_64="b0c60364661f396b92e350cb9d03e2e0c2140c4c24b1e48830eb7f79eb73e153"
FC_SHA256_aarch64="aa942421588108dced1de57639c4f6ddd063c3063c2f0bba9cd01be1ca8ba3bf"

# Kernel version hosted in Firecracker CI S3 bucket.
KERNEL_VERSION="5.10"

# --- Architecture detection ---
ARCH="$(uname -m)"
case "$ARCH" in
    x86_64|amd64) ARCH="x86_64" ;;
    aarch64|arm64) ARCH="aarch64" ;;
    *) echo "ERROR: Unsupported architecture: $ARCH"; exit 1 ;;
esac

usage() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Downloads Firecracker binary and a compatible Linux kernel."
    echo "Files are placed in images/firecracker/bin/"
    echo ""
    echo "Options:"
    echo "  --arch VERSION      Target architecture (x86_64 or aarch64, default: auto-detect)"
    echo "  --fc-version VER    Firecracker version (default: $FC_VERSION)"
    echo "  -h, --help          Show this help"
    exit 0
}

# Parse arguments
while [[ $# -gt 0 ]]; do
    case "$1" in
        --arch)       ARCH="$2"; shift 2 ;;
        --fc-version) FC_VERSION="$2"; shift 2 ;;
        -h|--help)    usage ;;
        *)            echo "Unknown option: $1"; usage ;;
    esac
done

# Strip leading 'v' for URL construction where needed
FC_VERSION_NUM="${FC_VERSION#v}"

mkdir -p "$BIN_DIR"

# --- Checksum utility ---
# Detect available SHA256 tool (Linux: sha256sum, macOS: shasum -a 256)
if command -v sha256sum &>/dev/null; then
    sha256_cmd() { sha256sum "$1" | awk '{print $1}'; }
elif command -v shasum &>/dev/null; then
    sha256_cmd() { shasum -a 256 "$1" | awk '{print $1}'; }
else
    echo "ERROR: Neither sha256sum nor shasum found. Cannot verify checksums."
    exit 1
fi

verify_checksum() {
    local file="$1"
    local expected="$2"
    local actual
    actual="$(sha256_cmd "$file")"
    if [[ "$actual" != "$expected" ]]; then
        echo "ERROR: Checksum mismatch for $(basename "$file")"
        echo "  Expected: $expected"
        echo "  Got:      $actual"
        rm -f "$file"
        exit 1
    fi
    echo "    Checksum OK: $actual"
}

# --- Look up expected tarball checksum ---
checksum_var="FC_SHA256_${ARCH}"
EXPECTED_FC_SHA256="${!checksum_var:-}"
if [[ -z "$EXPECTED_FC_SHA256" ]]; then
    echo "WARNING: No pinned SHA256 checksum for architecture $ARCH."
    echo "         Downloading the official .sha256.txt from the release instead."
fi

# --- Download Firecracker binary ---
FC_BIN="$BIN_DIR/firecracker"
FC_URL="https://github.com/firecracker-microvm/firecracker/releases/download/${FC_VERSION}/firecracker-${FC_VERSION}-${ARCH}.tgz"

if [[ -f "$FC_BIN" ]]; then
    echo ">>> Firecracker binary already exists at $FC_BIN (skipping)"
    echo "    Delete it to re-download."
else
    echo ">>> Downloading Firecracker ${FC_VERSION} for ${ARCH}..."
    TMPFILE="$(mktemp)"
    curl -fSL "$FC_URL" -o "$TMPFILE"

    # Verify tarball checksum
    if [[ -n "$EXPECTED_FC_SHA256" ]]; then
        echo ">>> Verifying Firecracker tarball checksum..."
        verify_checksum "$TMPFILE" "$EXPECTED_FC_SHA256"
    else
        # Fetch the official checksum file from GitHub release
        echo ">>> Fetching official checksum from release..."
        SHA_URL="${FC_URL}.sha256.txt"
        EXPECTED_FC_SHA256="$(curl -fsSL "$SHA_URL" | awk '{print $1}')"
        verify_checksum "$TMPFILE" "$EXPECTED_FC_SHA256"
    fi

    echo ">>> Extracting firecracker binary..."
    tar -xzf "$TMPFILE" -C "$BIN_DIR" --strip-components=1 \
        "release-${FC_VERSION}-${ARCH}/firecracker-${FC_VERSION}-${ARCH}"
    mv "$BIN_DIR/firecracker-${FC_VERSION}-${ARCH}" "$FC_BIN"
    chmod +x "$FC_BIN"
    rm -f "$TMPFILE"

    echo "    Installed: $FC_BIN"
fi

# --- Download jailer (optional but useful for production) ---
JAILER_BIN="$BIN_DIR/jailer"

if [[ -f "$JAILER_BIN" ]]; then
    echo ">>> Jailer binary already exists at $JAILER_BIN (skipping)"
else
    echo ">>> Extracting jailer binary from same release..."
    TMPFILE="$(mktemp)"
    curl -fSL "$FC_URL" -o "$TMPFILE"

    # Verify tarball checksum (same archive)
    if [[ -n "$EXPECTED_FC_SHA256" ]]; then
        echo ">>> Verifying Firecracker tarball checksum..."
        verify_checksum "$TMPFILE" "$EXPECTED_FC_SHA256"
    fi

    tar -xzf "$TMPFILE" -C "$BIN_DIR" --strip-components=1 \
        "release-${FC_VERSION}-${ARCH}/jailer-${FC_VERSION}-${ARCH}"
    mv "$BIN_DIR/jailer-${FC_VERSION}-${ARCH}" "$JAILER_BIN"
    chmod +x "$JAILER_BIN"
    rm -f "$TMPFILE"

    echo "    Installed: $JAILER_BIN"
fi

# --- Download a minimal Linux kernel ---
# Firecracker provides pre-built kernels compatible with their VMM via CI artifacts.
KERNEL_BIN="$BIN_DIR/vmlinux"
KERNEL_URL="https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v${KERNEL_VERSION}/${ARCH}/vmlinux-${KERNEL_VERSION}.bin"

if [[ -f "$KERNEL_BIN" ]]; then
    echo ">>> Kernel binary already exists at $KERNEL_BIN (skipping)"
    echo "    Delete it to re-download."
else
    echo ">>> Downloading Linux kernel ${KERNEL_VERSION} for ${ARCH}..."
    curl -fSL "$KERNEL_URL" -o "$KERNEL_BIN"

    # Record the kernel checksum for future verification
    KERNEL_SHA="$(sha256_cmd "$KERNEL_BIN")"
    echo "    Kernel SHA256: $KERNEL_SHA"
    echo "    Installed: $KERNEL_BIN"
fi

# --- Ensure .gitignore covers bin/ ---
GITIGNORE="$SCRIPT_DIR/.gitignore"
if [[ ! -f "$GITIGNORE" ]] || ! grep -q "^bin/" "$GITIGNORE" 2>/dev/null; then
    echo "bin/" >> "$GITIGNORE"
    echo ">>> Added bin/ to $GITIGNORE"
fi

# --- Write versions manifest ---
cat > "$BIN_DIR/VERSIONS.txt" <<EOF
# Wakanda Firecracker Dependencies
# Downloaded by images/firecracker/download-deps.sh
#
# Firecracker
#   Version:  ${FC_VERSION}
#   URL:      ${FC_URL}
#   SHA256:   ${EXPECTED_FC_SHA256}
#   Source:   https://github.com/firecracker-microvm/firecracker/releases/tag/${FC_VERSION}
#
# Linux Kernel
#   Version:  ${KERNEL_VERSION}
#   URL:      ${KERNEL_URL}
#   Source:   Firecracker CI artifacts (s3://spec.ccfc.min)
#
# Architecture: ${ARCH}
# Downloaded:   $(date -u +"%Y-%m-%dT%H:%M:%SZ")
EOF

# --- Summary ---
echo ""
echo ">>> Dependencies downloaded successfully!"
echo ""
echo "    Firecracker: $FC_BIN (${FC_VERSION})"
echo "    Jailer:      $JAILER_BIN (${FC_VERSION})"
echo "    Kernel:      $KERNEL_BIN (Linux ${KERNEL_VERSION})"
echo "    Versions:    $BIN_DIR/VERSIONS.txt"
echo ""
echo "    Quick test (requires Linux + KVM):"
echo "      $FC_BIN --api-sock /tmp/fc.sock"
