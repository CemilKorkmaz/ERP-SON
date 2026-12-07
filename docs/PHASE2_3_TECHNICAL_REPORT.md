# Phase 2.3 — Telemetry batching, durable gateway drain, and freshness

**Date:** 2026-12-05 UTC · **Branch:** `arena/4f3d5417-erp-son` · **Status:** locally implemented and regression-tested; remote Supabase/PLC validation remains operator-side.

## Implemented

### Backend ingestion

- Kept `POST /api/telemetry/ingest` as the compatibility path; added `POST /api/telemetry/ingest/batch` (`messages`, 1–500 entries).
- One batch is restricted to one tenant/factory/gateway identity and gateway auth is checked before persistence. Each message still validates active tenant, factory, gateway, and assigned machine. The app's production simulation-source guard remains.
- For new records, SQLAlchemy Core executes batched `INSERT`/executemany operations for telemetry and payload-bound ingestion receipts, then updates per-machine latest snapshots and alarm lifecycles and commits once. The batch response returns individual `inserted`, exact `duplicate`, `rejected`, or `retry` outcomes. ACK is emitted only after commit; a concurrent receipt race falls back to the existing single-message idempotent commit path.
- Duplicate message IDs with identical canonical payload and identity are ACKable; conflicting payload/identity reuse is rejected. Timestamps remain original; a late sample is retained in history but does not replace a newer latest-value snapshot or drive a stale alarm transition.
- Added `/live` process liveness and `/ready` database readiness; `/health` remains a compatibility readiness endpoint.

### Gateway

- Existing SQLite `outbound` rows and identifiers are retained. Store upgrade is additive (`retry_after`, `lane`, `last_attempt_at`) and creates a separate durable `error_queue`; it does not clear/rewrite the historical payloads.
- HTTP transport now sends bounded batches (configurable, 1–500) with bounded concurrent batch requests, configurable request timeout and flush interval. Each pending row is removed only by a matching per-message successful application ACK.
- New samples are scheduled in a live lane; aged samples and pre-upgrade queue entries use history. Each drain reserves work for both lanes (bounded half-slices) to avoid starvation. Delivery retry uses exponential backoff plus jitter; permanent HTTP rejections and retry exhaustion move to a retained error queue. `gateway/requeue_errors.py` reprocesses retained rows without deleting their payloads.
- OPC UA polling remains an independent task with a 2-second default; reconnect uses capped exponential backoff and jitter. Gateway logs periodically report pending/live/history/error counts, not credentials or payload contents. HTTP Gateway posts a separate authenticated 30-second heartbeat to `/api/gateway/heartbeat`; `/api/gateway/health` returns latest scoped heartbeat with age and queue counts, and the dashboard displays pending/live/history/error counts. OPC UA remains read-only. MQTT code path remains available; this phase's HTTP path uses the new batch endpoint.

### UI, repair and tooling

- Trend card now lets the operator choose a machine; title, current readings, and historical query all use the same selection. A request sequence guard prevents late responses for an old selection from replacing the current chart.
- Dashboard freshness shows age in seconds and retains the 15-second freshness threshold.
- `backend/scripts/repair_telemetry_sequence.py` is an opt-in, repeatable PostgreSQL grant repair for only the `telemetry.id` sequence: requires `DATABASE_URL`, checks the target role is not superuser/BYPASSRLS, grants only `USAGE, SELECT`, verifies the grant, and prints no DSN.
- `scripts/benchmark_telemetry_batch.py` measures caller-observed HTTP batch duration and message throughput for a supplied JSONL file. Token is read only from `GATEWAY_TOKEN` environment and never emitted. It is a local/operator measurement utility, not evidence of cloud performance.

## Validation performed in this checkout

- `./.venv/bin/python -m pytest -q` → **39 passed, 1 skipped**; the skipped check is explicitly opt-in cloud integration. One upstream Starlette/AnyIO deprecation warning.
- `npm run build` → passed; Vite warns about the existing ~577 kB minified JS bundle.
- `python -m json.tool gateway/config.example.json`, `py_compile` of changed Python modules/scripts → passed.
- A–G acceptance coverage plus authenticated heartbeat/dashboard scoping in `tests/test_phase23_batch_gateway.py`: batched exact duplicates/conflicts and ACK status; legacy route and identity boundary; late-sample snapshot behavior; additive migration preserving a legacy queue row; retained retry/dead-letter/requeue; request auth/size cap; and heartbeat queue metrics. Existing telemetry, OPC UA simulator, and MQTT ACK tests also passed.
- No 10-minute load/queue benchmark was run. No real Supabase SQL transaction/sequence repair, real PLC, MQTT broker, Windows, or macOS runtime test was run in this workspace. Therefore no throughput, queue drain rate, cloud latency, or production-readiness claim is made.

## User-observed baseline (not independently reproduced here)

The user reported 2,356 → 2,305 queued messages in 402 seconds (~7.6 net messages/min), while dashboard data age reached 46m16s across three furnaces. They also reported manually granting `USAGE` on `public.telemetry_id_seq` to `erp_runtime` restored telemetry inserts, and their temporary 30→90s startup / 1→15s URL timeout / 4→30s gateway timeout / 2→60s poll adjustments. These are user-environment findings, not agent-run measurements. Raising polling interval/timeout is not treated as a performance fix; defaults here keep polling at 2 seconds and optimize database/request batching instead.

## Upgrade safety

For macOS/Windows instructions preserving `.env.cloud.local`, CA, gateway JSON and the current SQLite database, see `docs/GATEWAY_SETUP.md`. Always stop the gateway cleanly and back up the original SQLite file before upgrade. Do not replace the configured DB path or copy any secrets into Git/chat. The additive migration operates in place when `StoreAndForward` opens the existing SQLite DB.
