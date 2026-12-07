# Phase 2.2 known issues / blockers

## Phase 2.3.1 remaining blockers — 2026-12-05 UTC

- Local PostgreSQL binaries/service absent; PG tests passed in CI PostgreSQL 17 at SHA `22a2484698bd7f6eaa6ca607ae2bbe54760f159a` and the 10-minute manual CI profile passed. Real Supabase isn't tested.
- CI normal load is 3 synthetic machines / 2 sec / 600 sec with 900 accepted (1.5 msg/s) and a separate 600-message capacity burst; both are in-process FastAPI + disposable PG. It does not validate ≥10 msg/s through actual Gateway or real-network p95 ≤5 sec.
- CI drained 3500 history rows while 3 live messages were sent, exact IDs and 0 duplicates/retries/rejects. It does not measure actual OPC UA sampling, real user Gateway queue slope or browser render.
- Browser REST request counts before/after and websocket/reconnect in a real browser remain unmeasured. Vite >500 kB chunk warning remains.
- Mac runner `scripts/run_phase231_mac_benchmark.sh` and scoped cleanup have been added but never executed; verify its first run on the owner Mac. It needs the already-existing synthetic fixture, fixture DB cleanup role, local API readiness, and no recent synthetic gateway heartbeat. It will not read/write the Gateway SQLite file; queue metrics are marked unavailable.
- Real Supabase, user files and secrets were not accessed. The general `benchmark_telemetry_batch.py` still has no cleanup; do not use it for cloud writes. Use only the new narrowly scoped wrapper after its prerequisites are verified.
- Phase 2.3.1 is still not accepted until actual Mac/Supabase and Gateway/UI p95 evidence is available.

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
