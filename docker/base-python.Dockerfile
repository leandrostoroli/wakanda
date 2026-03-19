# anvil-base-python: Lean Python ecosystem base image
# Provides: Python 3.11, pip, common build deps
# Used as layer 1 in the Anvil 3-layer image pipeline for pip-based packages.

FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        curl \
        git \
        libffi-dev \
        libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Non-root user for runtime
RUN useradd --create-home --shell /bin/bash anvil

# Session state directory
RUN mkdir -p /workspace && chown anvil:anvil /workspace
WORKDIR /workspace

USER anvil

LABEL maintainer="anvil" \
      description="Anvil base image for Python ecosystem packages" \
      org.opencontainers.image.title="anvil-base-python"
