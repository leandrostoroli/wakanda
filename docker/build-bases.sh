#!/usr/bin/env bash
# Build and tag all Anvil base images.
#
# Usage:
#   ./build-bases.sh           # build all base images
#   ./build-bases.sh python    # build only base-python
#   ./build-bases.sh --push    # build all and push to registry
#
# Images are tagged as:
#   anvil-base-python:latest
#   anvil-base-node:latest
#   anvil-base-system:latest
#   anvil-builder:latest

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REGISTRY="${ANVIL_REGISTRY:-}"
PUSH=false

IMAGES=(python node system builder)

usage() {
    echo "Usage: $0 [--push] [--registry REGISTRY] [IMAGE...]"
    echo ""
    echo "Images: python, node, system, builder (default: all)"
    echo ""
    echo "Options:"
    echo "  --push                Push images to registry after building"
    echo "  --registry REGISTRY   Registry prefix (e.g., ghcr.io/org)"
    exit 1
}

# Parse flags
TARGETS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --push)
            PUSH=true
            shift
            ;;
        --registry)
            REGISTRY="$2"
            shift 2
            ;;
        --help|-h)
            usage
            ;;
        *)
            TARGETS+=("$1")
            shift
            ;;
    esac
done

# Default to all images if none specified
if [ ${#TARGETS[@]} -eq 0 ]; then
    TARGETS=("${IMAGES[@]}")
fi

build_image() {
    local name="$1"
    local dockerfile

    if [ "$name" = "builder" ]; then
        dockerfile="${SCRIPT_DIR}/builder.Dockerfile"
    else
        dockerfile="${SCRIPT_DIR}/base-${name}.Dockerfile"
    fi

    local tag="anvil-base-${name}:latest"
    if [ "$name" = "builder" ]; then
        tag="anvil-builder:latest"
    fi

    if [ ! -f "$dockerfile" ]; then
        echo "error: Dockerfile not found: ${dockerfile}" >&2
        return 1
    fi

    echo "--- Building ${tag} from ${dockerfile##*/}"
    docker build -t "$tag" -f "$dockerfile" "$SCRIPT_DIR"

    if [ -n "$REGISTRY" ]; then
        local remote_tag="${REGISTRY}/${tag}"
        docker tag "$tag" "$remote_tag"
        echo "    Tagged: ${remote_tag}"

        if [ "$PUSH" = true ]; then
            echo "    Pushing ${remote_tag}..."
            docker push "$remote_tag"
        fi
    fi

    echo "    Done: ${tag}"
    echo ""
}

echo "=== Anvil Base Image Builder ==="
echo ""

FAILED=()
for target in "${TARGETS[@]}"; do
    if build_image "$target"; then
        :
    else
        FAILED+=("$target")
    fi
done

if [ ${#FAILED[@]} -gt 0 ]; then
    echo "=== FAILED: ${FAILED[*]} ==="
    exit 1
fi

echo "=== All images built successfully ==="
