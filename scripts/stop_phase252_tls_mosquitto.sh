#!/usr/bin/env bash
set -euo pipefail
RUNNER_TEMP="${RUNNER_TEMP:-/tmp}"
docker rm -f erp-son-phase252-mqtt >/dev/null 2>&1 || true
rm -f "$RUNNER_TEMP/cloud-mqtt-env.sh"
rm -rf "$RUNNER_TEMP/erp-son-phase252-mqtt" "$RUNNER_TEMP/phase252-mqtt-control"
