# Phase 2.2 known issues / blockers

## Phase 2.3.1 blockers — 2026-12-05 UTC

- PostgreSQL integration tests are still skipped locally (no disposable PG URL/service); CI service workflow has not yet produced a result. No measured old-vs-new SQL timing/round-trip profile or 50/150/250 ms test values.
- Acceptance run remains outstanding: 3-machine/2-second workload for 10 minutes, ≥10 msg/s, live p95 ≤5 seconds, stable queue, then 3500-message history drain while live remains current, plus exact ID-set integrity and p50/p95.
- No safe localhost synthetic workload/cleanup run was performed. The benchmark's cloud mode preflights read-only but has no automatic deletion/cleanup; do not execute cloud writes without explicit user approval and a reviewed cleanup strategy.
- No real Supabase access or write was made. Do not read/copy `.env.cloud.local`, CA, cloud gateway config or SQLite queue as part of this phase.
- Frontend build passes but Vite reports a >500 kB JavaScript chunk. Browser-level reconnect/fanout behavior is not yet validated end-to-end.
- No Phase 2.3.1 commit/push or exact-SHA CI outcome yet; do not call phase complete.

- No runtime `DATABASE_URL`, project URL or DB host secret in environment. Preflight exited 2 before connection: `DATABASE_URL is unset; set the runtime-role DSN securely in the current shell/secret manager.` No SQLAlchemy→Supabase connection was made.
- No separate runtime DB role or fixture/migration DSN available. Do not use a postgres superuser for the running API; preflight explicitly rejects superuser runtime.
- No service-role key or Auth Admin connector function; no test users/JWT/JWKS/auth session. Do not create Auth users by editing Supabase-managed `auth.*` tables.
- Auth configuration update returned success for localhost Site URL and exact callback list, but readback then failed with provider 502. Returned config normalized some unrelated optional values to `null`; recheck/restore in Dashboard before relying on Auth. No further remote write attempted.
- No synthetic tenant/factory/machine/gateway test fixtures were created. Idempotent fixture and Auth scripts are code only.
- Supabase connector API returned 502 for `get_auth_config` and later `list_projects`; no subsequent read could confirm state. Verify exact ref/settings again after service recovers before any new mutation.
- Remote telemetry count was previously zero; no Phase 2.2 data was ingested. No 100-message test or three correlated trace examples.
- No MQTT broker started. Docker/Mosquitto/psql binaries absent; an AMQTT package exploration in ignored venv was not a broker run. No TLS/ACL/QoS/app ACK proof.
- No offline, 10-minute, duplicate, late telemetry, persistent alarm or cross-process WebSocket test.
- No Windows/macOS run; cloud scripts are not yet validated on either OS.
- GitHub manual cloud workflow remains gated until repository variable and environment secrets are configured. Latest commit/CI status to be confirmed after final Phase 2.2 push.

## Phase 2.3 remaining verification

- No real Supabase transaction/sequence repair or cloud load check has been performed from this checkout. The user previously reported a manual `USAGE` grant was necessary; use `backend/scripts/repair_telemetry_sequence.py` only after securely setting the existing runtime DSN and confirming the restricted role. Never paste its DSN into logs/chat.
- No PLC, 10-minute load/drain, Windows/macOS, broker-level MQTT, or outage/restart test was performed. Queue throughput and cloud latency remain unmeasured here. User-reported 7.6/min drain and 46m16s data age are not agent measurements.
- Heartbeat/queue reporting is implemented for HTTP Gateway (`/api/gateway/heartbeat`, `/api/gateway/health`); MQTT transport does not currently publish that HTTP heartbeat. Cloud reporting has local tests only; verify deployed end-to-end freshness and authorized user scope.
- Existing ~577 kB minified JS chunk warning is unresolved.
- A failed/permanently rejected HTTP message is retained in SQLite `error_queue`; operator requeue tool: `python -m gateway.requeue_errors --sqlite <existing-path>`. Preserve/backup the original DB.
