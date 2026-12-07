#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [ -x .venv/bin/python ]; then PYTHON=.venv/bin/python; else PYTHON=python3; fi
command -v "$PYTHON" >/dev/null 2>&1 || { echo 'Python 3.11+ is required.' >&2; exit 2; }
exec "$PYTHON" scripts/cloud_demo.py start
