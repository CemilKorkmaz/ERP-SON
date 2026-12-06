# Gateway setup — Phase 2.2 HTTP cloud-test path

## Local demo

Run existing local demo from repo root: macOS/Linux `bash start-demo.sh`; Windows PowerShell `./start-demo.ps1`. It uses the local simulator, SQLite database and local demo token. It is not cloud proof.

## Cloud HTTP test tools added

- Copy `.env.cloud.example` to ignored `.env.cloud.local` and fill only on the operator machine.
- Use the separate verified runtime and fixture DSNs; exact expected host from Supabase Connect; TLS `sslmode=verify-full` and CA file.
- Run `python backend/scripts/seed_phase22_fixtures.py` only after explicit project/fixture-write configuration. It is idempotent and generates ignored `gateway/config.phase22-cloud.json` for simulator Tenant A.
- Run `python backend/scripts/provision_phase22_auth_users.py` only with server-side service role and five local test passwords. It does not send e-mail.
- Start with `start-cloud-demo.ps1` or `bash start-cloud-demo.sh`; the script runs a read-only SQLAlchemy preflight before launching simulator, API, UI and HTTP Gateway. It binds local services to loopback. Stop by Ctrl+C or `stop-cloud-demo.ps1` / `bash stop-cloud-demo.sh`; supervisor terminates only child processes it started.

These scripts were added and local safety-tested, but were not run with cloud credentials. Current environment returned `DATABASE_URL is unset` and launched no processes.

## HTTP Gateway security

Outside local/demo/test mode, HTTP Gateway now requires explicit `GATEWAY_TOKEN`; it no longer silently uses the demo token. Backend checks the SHA-256 token against active gateway record/tenant/factory/machine assignments. Cloud sample config marks `source=simulation` and is accepted only in `APP_ENV=cloud_test`, not production.

## MQTT order and status

Do not start MQTT until the HTTP cloud path produces correlated receipt, telemetry, snapshot, UI value and application ACK. No real broker/TLS/ACL/QoS test occurred; no `start-mqtt-demo` script is claimed. Current local Compose anonymous broker remains demo-only.
