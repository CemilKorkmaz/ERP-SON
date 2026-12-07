# macOS setup — local demo and Phase 2.2 cloud test

Requirements: Python 3.11+, Node.js 20+; Apple Silicon native builds recommended.

## Local demo

From repository root:
```bash
bash start-demo.sh
```
UI `http://localhost:5173`, FastAPI `http://localhost:8000/docs`, simulator `http://localhost:8001/docs`, OPC UA `opc.tcp://localhost:4840/freeopcua/server/`. This is local demo with SQLite/demo token, not cloud. Stop: `bash stop-demo.sh`.

## Local services + real Supabase test

1. Checkout `arena/4f3d5417-erp-son`, install Python 3.11+ and Node.js 20+.
2. `cp .env.cloud.example .env.cloud.local`, then edit that ignored file in a secure local editor. Use exact Database → Connect host/username from authorized project and CA-verified TLS (`sslmode=verify-full`). Runtime and fixture credentials must be separate.
3. Set unique Gateway token, server-only service role and five unique test passwords locally, not in Git/chat.
4. From repo root:
```bash
.venv/bin/python backend/scripts/seed_phase22_fixtures.py
.venv/bin/python backend/scripts/provision_phase22_auth_users.py
bash start-cloud-demo.sh
```
5. Open `http://localhost:5173`; stop via Ctrl+C or `bash stop-cloud-demo.sh` from another terminal.

No cloud run is claimed: this environment lacks `DATABASE_URL` and service-role key. `start-cloud-demo` will refuse to launch unless project/TLS/runtime preflight passes. macOS script execution was not tested in this session.
