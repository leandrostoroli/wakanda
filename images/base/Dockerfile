# wakanda-base: Lean sandbox image for Wakanda orchestrator
# Target: <200MB, includes Python3, Node.js, common tools
# Uses tini as PID-1 init for proper signal handling and zombie reaping.
# Kept alive by entrypoint.sh for command execution via docker exec.

FROM alpine:3.21

# Node.js version (major) — fetched as standalone binary
ARG NODE_VERSION=20

# Single layer: system packages + Node.js binary + cleanup
# Alpine packages are pre-stripped and minimal.
RUN apk add --no-cache \
        bash \
        ca-certificates \
        curl \
        git \
        iproute2 \
        jq \
        net-tools \
        nodejs \
        npm \
        procps \
        python3 \
        py3-pip \
        tini \
    # Suppress npm update notifier
    && npm config set update-notifier false \
    # Aggressive cleanup to stay under 200MB
    && rm -rf /usr/lib/python3.*/test \
              /usr/lib/python3.*/ensurepip \
              /usr/lib/python3.*/lib2to3 \
              /usr/lib/python3.*/turtledemo \
              /usr/lib/python3.*/pydoc_data \
              /usr/lib/python3.*/unittest \
              /usr/lib/python3.*/config-* \
              /usr/lib/python3.*/idlelib \
              /usr/lib/python3.*/tkinter \
              /usr/lib/python3.*/__pycache__ \
              /usr/lib/python3.*/site-packages/setuptools \
              /usr/lib/python3.*/site-packages/pkg_resources \
              /usr/lib/python3.*/site-packages/setuptools-*.egg-info \
              /usr/lib/python3.*/site-packages/_distutils_hack \
              /usr/lib/python3.*/site-packages/distutils-precedence.pth \
              /usr/share/doc \
              /usr/share/man \
              /tmp/* /var/tmp/* /root/.npm \
    # Strip .pyc files across all python packages
    && find /usr/lib/python3.* -name '*.pyc' -delete \
    && find /usr/lib/python3.* -name '__pycache__' -type d -exec rm -rf {} + 2>/dev/null || true

# Create workspace directory for sandbox operations
RUN mkdir -p /workspace
WORKDIR /workspace

# Profile directory for env var injection from pool upgrade
RUN mkdir -p /etc/profile.d

# Copy entrypoint
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

# Labels for identification
LABEL maintainer="wakanda" \
      description="Wakanda sandbox base image" \
      org.opencontainers.image.title="wakanda-base"

# tini as PID-1 init — handles signal forwarding and zombie reaping
ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/entrypoint.sh"]
