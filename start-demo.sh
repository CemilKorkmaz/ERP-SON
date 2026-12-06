#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
command -v python3 >/dev/null || { echo 'Python 3.11+ is required.'; exit 1; }
python3 -c 'import sys; raise SystemExit(0 if sys.version_info >= (3,11) else 1)' || { echo 'Python 3.11+ is required.'; exit 1; }
command -v node >/dev/null || { echo 'Node.js 20+ is required for the web UI.'; exit 1; }
node -e 'process.exit(Number(process.versions.node.split(".")[0]) >= 20 ? 0 : 1)' || { echo 'Node.js 20+ is required.'; exit 1; }
if [ ! -d .venv ]; then python3 -m venv .venv; fi
. .venv/bin/activate
python -m pip install -q -r backend/requirements.txt
export APP_ENV=local
export DATABASE_URL="${DATABASE_URL:-sqlite:///./industrial_erp.db}"
.venv/bin/alembic upgrade head
if [ ! -d frontend/node_modules ]; then (cd frontend && npm install); fi
mkdir -p .demo-logs .demo-pids gateway-data
python - <<'PY'
import json
p=json.load(open('gateway/config.example.json'))
p['transport']='http'; p['backend_url']='http://127.0.0.1:8000'; p['endpoint']='opc.tcp://127.0.0.1:4840/freeopcua/server/'
p['sqlite_path']='gateway-data/gateway.sqlite3'
json.dump(p,open('.demo-gateway.json','w'),indent=2)
PY
start(){ name="$1"; shift; nohup "$@" >".demo-logs/$name.log" 2>&1 & echo $! >".demo-pids/$name.pid"; }
start backend .venv/bin/uvicorn app.main:app --app-dir backend --host 0.0.0.0 --port "${API_PORT:-8000}"
start simulator .venv/bin/uvicorn simulator.app:app --host 0.0.0.0 --port "${SIMULATOR_API_PORT:-8001}"
start frontend bash -lc 'cd frontend && npm run dev -- --host 0.0.0.0'
echo 'Starting backend and simulator...'
for i in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${SIMULATOR_API_PORT:-8001}/health" >/dev/null && curl -fsS "http://127.0.0.1:${API_PORT:-8000}/health" >/dev/null; then break; fi
  sleep 1
done
curl -fsS "http://127.0.0.1:${SIMULATOR_API_PORT:-8001}/health" >/dev/null || { echo 'Simulator failed; inspect .demo-logs/simulator.log'; exit 1; }
start gateway env GATEWAY_TOKEN="${GATEWAY_TOKEN:-demo-gateway-token}" .venv/bin/python gateway/core.py --config .demo-gateway.json
printf '\nDemo started:\n  ERP:       http://localhost:5173\n  Backend:   http://localhost:8000/docs\n  Simulator: http://localhost:8001/docs\n  OPC UA:    opc.tcp://localhost:4840/freeopcua/server/\n\nDemo viewer token (local only): demo-viewer-token\nLogs: .demo-logs/     Stop: bash stop-demo.sh\n'
