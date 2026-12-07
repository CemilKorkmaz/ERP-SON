# ERP-SON architecture — Phase 2.2 cloud-test path

## Phase 2.3.1 reliability path update — 2026-12-05 UTC

Batch ingestion now prepares/deduplicates receipts and scope lookups in bounded sets, uses bulk telemetry/receipt writes, conditionally upserts latest snapshots by source timestamp and applies alarm lifecycle from ordered latest samples. Instrumentation captures SQL statements/executemany, DB execution and transaction time; these instrumented code paths are implemented but PostgreSQL timings are not yet measured.

Gateway HTTP mode has independent collector/writer/live sender/history sender/heartbeat/reporter responsibilities over the durable SQLite queue. Claim leases use per-send owner IDs, ACK is scoped to the lease owner and retries preserve queued messages. Live/history lanes are independently paced so slow history HTTP work does not block the live sender. The frontend updates live cards from timestamp-checked websocket events and batches selected-history updates for 750 ms; alarm refresh is change-triggered/debounced, gateway health refresh is 30 seconds, and reconnect loads current API snapshots.

PostgreSQL 17 CI verified batch auth/commit/rollback, duplicate conflict, concurrent snapshot/alarm and a 3500-message SQLite-lane→PostgreSQL drain with concurrent live ACK. A 10-minute 1.5 msg/s and separate 600-message burst passed in an in-process API/PG test. These results do not verify actual Gateway OPC UA, real network/Supabase or browser reconnect/render p95; they are not evidence of the real ≥10 msg/s or ≤5-second live UI acceptance gates. See `docs/PHASE2_3_1_TECHNICAL_REPORT.md`.

## Intended HTTP path

`OPC UA simulator → read-only Gateway → SQLite FULL/WAL queue → FastAPI HTTP ingestion → Supabase PostgreSQL receipt/telemetry/snapshot/alarm transaction → REST/FastAPI WebSocket → authenticated React dashboard`.

Phase 2.2 code now includes a guarded local cloud supervisor and generated test gateway config. The path has **not** been run against Supabase: no SQLAlchemy DSN or remote fixture was present. The browser uses Supabase Auth publishable key only; FastAPI receives server-side JWT issuer/audience and database DSN. Vite proxies same-origin `/api` calls to local FastAPI.

## New safety behavior

- `backend/scripts/cloud_preflight.py` fails before connect unless opt-in, exact project ref/URL, explicit expected DB host, PostgreSQL URL, TLS `verify-full`, CA file and DSN are present. It is read-only and reports role, RLS bypass flag, server version, Alembic head and visible model tables.
- Cloud HTTP Gateway must receive `GATEWAY_TOKEN`; it no longer defaults to local demo token outside local/demo/test.
- Cloud frontend does not populate fake demo machines when the API returns an empty list. Simulator controls in cloud mode need explicit `VITE_SIM_CONTROL_ENABLED=true`.
- The cloud supervisor starts only local processes after preflight and passes database/service secrets only to the API/preflight process; browser receives public URL/key only. Stop control affects only processes owned by supervisor.

## Test fixture and Auth provisioning

`backend/scripts/seed_phase22_fixtures.py` creates a fixed-id test tenant A/B hierarchy, machines, gateways, read-only OPC UA devices, roles, tags and mappings, idempotently, with no deletion. It requires a separate explicit fixture DSN/role and creates no Auth users. `provision_phase22_auth_users.py` uses Auth Admin API email-confirmed synthetic identities and links profiles/memberships through fixture DSN; does not test e-mail delivery. Neither script has been run remotely.

## Actual runtime status

Remote schema head is previously verified as `91485b87d171`, PostgreSQL 17.12, 29 app tables; no Phase 2.2 runtime DB session or telemetry exists. Current operational transport is still local/demo HTTP or unverified MQTT code. FastAPI WebSocket is current application channel. Real DB/JWT/MQTT/offline behavior remains an integration gate.

No PLC write/control/reset or safety bypass is present. Keep OPC UA and simulator controls isolated and monitoring-only.

## Phase 2.3 ingestion and gateway path

HTTP ingestion can use either compatibility `POST /api/telemetry/ingest` or `POST /api/telemetry/ingest/batch`. Batch requests are limited to 500 messages and one gateway scope. SQLAlchemy executemany appends telemetry and idempotency receipts in the same transaction as snapshot/alarm updates; per-message results are returned after commit. Exact duplicate payloads are accepted idempotently; payload-conflicting ID reuse is rejected. Late telemetry remains historical and cannot roll back the current snapshot/alarm state.

The gateway keeps its existing SQLite outbound rows and performs additive schema upgrades only. HTTP uses configurable bounded batches/concurrency and only deletes individual rows following a successful application ACK. Live and historical lanes are both serviced, with retries and dead-letter requeue. OPC UA polling runs independently with a 2-second default and capped backoff/jitter. The HTTP heartbeat is sent independently every 30 seconds and stores queue-lane/error counts; `/api/gateway/health` returns latest authorized scoped heartbeat data for the dashboard. `/live` is process-only; `/ready` (and legacy `/health`) requires the database. MQTT remains an available transport path and now shares fair queue scheduling/retry behavior; ingestion batching and HTTP heartbeat currently target HTTP. See the Phase 2.3 report for limits and validation boundaries.
