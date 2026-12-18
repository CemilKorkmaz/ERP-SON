#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec .demo-venv/bin/python -m scripts.local_demo stop
