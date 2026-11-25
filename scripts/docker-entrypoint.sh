#!/bin/sh
set -eu

if [ -z "${PROMETHEUS_MULTIPROC_DIR:-}" ]; then
    for argument do
        if [ "$argument" = app.main:app ]; then
            PROMETHEUS_MULTIPROC_DIR="$(mktemp -d /tmp/llmharness-metrics.XXXXXXXX)"
            export PROMETHEUS_MULTIPROC_DIR
            break
        fi
    done
fi
exec "$@"
