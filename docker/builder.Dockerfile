# anvil-builder: CLI-Anything build container with Claude Code
# Runs the CLI-Anything skill via Claude Code CLI to generate CLI wrappers.
# The ANTHROPIC_API_KEY is injected at runtime, never baked into the image.

FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        git \
        nodejs \
        npm \
    && rm -rf /var/lib/apt/lists/*

# Install Claude Code CLI globally
RUN npm install -g @anthropic-ai/claude-code

# Output directory where generated CLI artifacts land
RUN mkdir -p /output /build
WORKDIR /build

COPY builder-entrypoint.sh /usr/local/bin/builder-entrypoint.sh
RUN chmod +x /usr/local/bin/builder-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/builder-entrypoint.sh"]
