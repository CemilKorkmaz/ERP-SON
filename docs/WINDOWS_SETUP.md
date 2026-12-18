# Windows setup — local demo and Phase 2.2 cloud test

## Local demo

Requirements: Python 3.11+, Node.js 20+, PowerShell. From repo root:
```powershell
.\start-demo.ps1
```
Open http://127.0.0.1:5173 after Demo ready. The launcher uses .demo-venv, .demo-data and .demo-logs. This starts local SQLite/demo processes; it is not cloud proof or a Windows Service. Stop with `./stop-demo.ps1`.

## Local services + real Supabase test

1. Checkout `arena/4f3d5417-erp-son`; install Python 3.11+ and Node 20+.
2. Create `.env.cloud.local` by copying `.env.cloud.example`; enter secure values locally only. Database → Connect values must come from the ERP-SON project, include `sslmode=verify-full` and a CA. Use a separate non-superuser runtime DSN and fixture/admin DSN.
3. Use a unique random Gateway test token, server-only service-role key and five distinct test passwords. Do not put them in browser config or Git.
4. In PowerShell at repo root:
```powershell
Copy-Item .env.cloud.example .env.cloud.local
# Edit the local ignored file with a secure editor.
.\.venv\Scripts\python.exe backend\scripts\seed_phase22_fixtures.py
.\.venv\Scripts\python.exe backend\scripts\provision_phase22_auth_users.py
.\start-cloud-demo.ps1
```
5. UI: `http://localhost:5173`; API docs `http://localhost:8000/docs`. Sign in using test account values held locally. Stop with Ctrl+C or from another PowerShell terminal run `./stop-cloud-demo.ps1`.

The new cloud flow has **not** been run here: `DATABASE_URL` is unset and no Auth service key/user exists. Do not report a successful Windows/cloud test from source/build alone. `FactoryGateway.exe`, Windows Service and installer are not implemented.
