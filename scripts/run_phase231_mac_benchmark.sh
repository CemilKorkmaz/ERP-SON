#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON_BIN="${PYTHON_BIN:-$ROOT/.venv/bin/python}"
if [[ ! -x "$PYTHON_BIN" ]]; then
  PYTHON_BIN="$(command -v python3 || true)"
fi
if [[ -z "$PYTHON_BIN" || ! -x "$PYTHON_BIN" ]]; then
  echo "Python 3 executable not found. Set PYTHON_BIN to the repository virtualenv Python." >&2
  exit 2
fi
exec "$PYTHON_BIN" scripts/phase231_mac_benchmark.py \
  --write \
  --confirm-cloud-project-ref dycumykhciwzplyiqftz \
  "$@"
