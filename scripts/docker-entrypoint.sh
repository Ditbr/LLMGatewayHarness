#!/bin/sh
set -eu

if [ "${1:-}" = uvicorn ] && [ "${2:-}" = app.main:app ]; then
    PROMETHEUS_MULTIPROC_DIR="$(mktemp -d /tmp/llmharness-metrics.XXXXXXXX)"
    export PROMETHEUS_MULTIPROC_DIR
fi
exec "$@"
