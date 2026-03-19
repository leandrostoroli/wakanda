# anvil-base-node: Lean Node.js ecosystem base image
# Provides: Node.js 20, npm, Python 3.11+ (for CLI-Anything generated CLIs)
# Used as layer 1 in the Anvil 3-layer image pipeline for npm-based packages.

FROM node:20-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        git \
        python3 \
        python3-pip \
        python3-venv \
    && rm -rf /var/lib/apt/lists/*

# Suppress npm update notifier
RUN npm config set update-notifier false

# Non-root user for runtime
RUN useradd --create-home --shell /bin/bash anvil

# Session state directory
RUN mkdir -p /workspace && chown anvil:anvil /workspace
WORKDIR /workspace

USER anvil

LABEL maintainer="anvil" \
      description="Anvil base image for Node.js ecosystem packages" \
      org.opencontainers.image.title="anvil-base-node"
