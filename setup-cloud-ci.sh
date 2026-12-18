#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [[ -x .venv/bin/python ]]; then
  PYTHON=.venv/bin/python
elif [[ "$OSTYPE" == msys* || "$OSTYPE" == cygwin* ]]; then
  PYTHON=python
else
  PYTHON=python3
fi
"$PYTHON" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)' || {
  echo 'Python 3.11+ is required.' >&2; exit 2;
}
"$PYTHON" -c 'import psycopg, sqlalchemy, asyncua' >/dev/null 2>&1 || {
  echo 'Install backend requirements first: python -m pip install -r backend/requirements.txt' >&2; exit 2;
}
exec "$PYTHON" backend/scripts/setup_cloud_ci.py "$@"
