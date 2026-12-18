#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
python3 -c 'import sys; sys.exit(sys.version_info < (3,11))' || { echo 'Python 3.11+ required'; exit 1; }
test -x .demo-venv/bin/python || python3 -m venv .demo-venv
.demo-venv/bin/python -m pip install -q -r backend/requirements.txt
exec .demo-venv/bin/python -m scripts.local_demo start
