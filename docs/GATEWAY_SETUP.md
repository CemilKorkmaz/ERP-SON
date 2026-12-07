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

## Phase 2.3 upgrade — preserve existing operator files (macOS/Windows)

**Do not replace or delete** `.env.cloud.local`, the configured TLS CA, `gateway/config.phase22-cloud.json` / your generated gateway JSON, or the current SQLite database. Do not create a new Supabase project or change database region/role passwords. The gateway SQLite change is additive and retains all rows; keep the same `sqlite_path` in the same config. Back up the existing DB before maintenance.

1. Stop the current gateway/API using the existing project stop script (macOS/Linux: `bash stop-cloud-demo.sh`; Windows PowerShell: `./stop-cloud-demo.ps1`). Confirm the gateway process has stopped before touching files.
2. Update the code in place on the same checkout/branch. Keep the ignored cloud env file, CA file and machine-specific config untouched; do not overwrite them with `config.example.json`. Keep the existing configured DB `sqlite_path`; do not point to a new empty file.
3. Make a filesystem backup/copy of that SQLite DB using the OS file manager or a local copy command while the gateway is stopped. Never send the DB or secrets to chat.
4. Review the existing gateway JSON locally: `poll_interval_seconds` defaults to 2; `http_timeout_seconds` 8, `batch_size` 100 (maximum 500), `max_concurrency` 2 (bounded to 8), `flush_interval_seconds` 1. Merge only desired values into the existing config; preserve IDs, URL, TLS CA path and SQLite path. `timeout_seconds` remains OPC UA connection timeout, distinct from HTTP timeout.
5. Start via the existing cloud demo script (`bash start-cloud-demo.sh` or `./start-cloud-demo.ps1`). First open of the same SQLite file adds columns/tables in place; no queued messages are cleared. Check gateway log queue metrics. Readiness is `/ready` and liveness `/live`; `/health` remains available.
6. For retained permanent rejects, inspect the local gateway error queue under your own operational process, then deliberately requeue with `python -m gateway.requeue_errors --sqlite <same-path> --limit 100`. Requeue does not delete payloads; retrying can repeat a request, and backend receipt idempotency protects accepted IDs.
7. Optional sequence permission repair: securely load the existing runtime DB URL into `DATABASE_URL`, set `ERP_RUNTIME_ROLE=erp_runtime` if needed, then run `python -m backend.scripts.repair_telemetry_sequence`. It refuses superuser/BYPASSRLS roles and changes only USAGE/SELECT on the telemetry ID sequence. Never put DSN/password in command history, logs or chat; use your existing secret manager/environment workflow.

This release has local regression coverage only; no macOS/Windows or live Supabase run was performed by the agent. Preserve the original DB and revert by stopping the gateway and restoring the backup if local validation fails.
