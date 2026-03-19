#!/usr/bin/env bash
# Anvil builder entrypoint
#
# Runs Claude Code with the CLI-Anything skill against a package to generate
# a CLI wrapper. Expects:
#   $1 — package name or path
#   $2 — ecosystem (python|node|system|github)
#
# Environment:
#   ANTHROPIC_API_KEY — required, injected at runtime
#
# Outputs generated artifacts to /output/

set -euo pipefail

PACKAGE="${1:?Usage: builder-entrypoint.sh <package> <ecosystem>}"
ECOSYSTEM="${2:?Usage: builder-entrypoint.sh <package> <ecosystem>}"

if [ -z "${ANTHROPIC_API_KEY:-}" ]; then
    echo "error: ANTHROPIC_API_KEY is not set" >&2
    exit 1
fi

echo "anvil-builder: generating CLI for package='${PACKAGE}' ecosystem='${ECOSYSTEM}'"

# Install the target package so CLI-Anything can introspect it
case "${ECOSYSTEM}" in
    python)
        pip install --quiet "${PACKAGE}"
        ;;
    node)
        npm install -g "${PACKAGE}"
        ;;
    system)
        apt-get update && apt-get install -y --no-install-recommends "${PACKAGE}"
        ;;
    github)
        git clone "${PACKAGE}" /build/repo
        ;;
    *)
        echo "error: unknown ecosystem '${ECOSYSTEM}'" >&2
        exit 1
        ;;
esac

# Run Claude Code with CLI-Anything to generate the wrapper
claude -p "Use CLI-Anything to create a CLI wrapper for the ${ECOSYSTEM} package '${PACKAGE}'. Output all generated files to /output/" \
    --output-dir /output

echo "anvil-builder: artifacts written to /output/"
ls -la /output/
