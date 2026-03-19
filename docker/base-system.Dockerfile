# anvil-base-system: Lean system-level base image
# Provides: apt, Python 3.11+ (for CLI-Anything generated CLIs)
# Used as layer 1 in the Anvil 3-layer image pipeline for apt/system packages.

FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        python3 \
        python3-pip \
        python3-venv \
        software-properties-common \
    && rm -rf /var/lib/apt/lists/*

# Non-root user for runtime
RUN useradd --create-home --shell /bin/bash anvil

# Session state directory
RUN mkdir -p /workspace && chown anvil:anvil /workspace
WORKDIR /workspace

USER anvil

LABEL maintainer="anvil" \
      description="Anvil base image for system-level (apt) packages" \
      org.opencontainers.image.title="anvil-base-system"
