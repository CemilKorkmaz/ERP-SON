# Phase 2.3.2 — Gateway backlog E2E design and interpretation

## Production path under test

The cloud profile starts three synthetic OPC UA furnace nodes, and a separate process runs the repository's production `gateway/core.py`. The Gateway polls each configured node at a two-second target interval. Each successful OPC UA sample is added through `StoreAndForward` to the durable SQLite `outbound` table. SQLite is configured for WAL journaling and `synchronous=FULL`; enqueue, lease, retry and acknowledgement operations are transaction-backed. No test-only database sender is used.

The lane is assigned once at durable enqueue from the source timestamp: recent samples enter `live`, older samples enter `history`. A newer same-machine sample never demotes an older unacknowledged message, and a live row never ages into history merely because delivery is slow. Live claims are FIFO, while history retains its own worker (`max_concurrency - 1`); this bounds concurrency while allowing both lanes to progress. Claims carry a worker owner and finite lease; expired leases can be reclaimed. HTTP errors and per-message rejections release/retry or block the relevant queue item according to the production sender rules. Only response results accepted by the API are ACKed/deleted locally; idempotent duplicate ACKs remain distinguishable. Shutdown first quiesces the OPC UA collector, then drains the same SQLite queue for a bounded period and writes allowlisted shutdown metrics.

The script first writes and fsyncs a separate manifest of exactly 3,500 unique historical source IDs and timestamps older than the live stream. Only then does it enqueue those messages. The acceptance check compares that independent manifest with the SQLite generated/ACK event set, persisted telemetry and ingestion receipts, and final queue state. The full workload deadline is ten minutes, followed by a bounded drain. Three simulator machines must generate at least 180 live messages over at least 120 seconds while historical delivery proceeds.

The API settlement endpoint is a test-environment-only barrier. It waits until every benchmark-tagged ingestion request has completed and no tagged request remains active before database reconciliation or cleanup. Cleanup uses the existing authorized `phase231_ci` cleanup identity, restricted to exact message IDs and health IDs recorded for this run, and restores snapshots only when their current message still belongs to this run.

The PostgreSQL 17 slow-success profile runs the same 3,500-history/three-machine workload and delays successful FastAPI responses cyclically by 3/4/6 seconds after the real ingestion transaction and ACK body have been prepared. It injects no HTTP failures and preserves batch size 50 and sender concurrency 2. `ERPSON_PHASE232_SLOW_SUCCESS_PROFILE=1` selects that profile; the normal workload remains unchanged. CI captures the pre-correction result and reruns the identical profile after the scheduler change.

## Snapshot ordering and measurements

The runner reconciles source IDs independently rather than inferring completeness from row counts. The synthetic live manifest is separately fsynced before each durable enqueue and must exactly match the queue's source-read witness set. It checks uniqueness/persistence for telemetry and receipts, missing/unknown/unsent/unresolved IDs, queue state, retry/HTTP totals, historical-versus-live source timestamps, and the machine-latest snapshot for each synthetic machine. Late-history evidence requires a newer live record to be both persisted and ACKed before the older history record, and the final database snapshots must still match the newest live source timestamp. No browser is opened, so browser freshness is not measured.

Audit-only timing uses Gateway monotonic timestamps for within-process stages, records source and API receive UTC stamps, and maps FastAPI request-scope authentication, pool acquisition, transaction, commit, advisory-lock and snapshot-lock durations back to messages in each batch. Only aggregate percentiles/counts leave the test process. Per-machine snapshot-update gaps/ages are inferred from persisted source timestamps and DB arrival times; source/server clock uncertainty remains explicitly unmeasured. Invalid/negative clock deltas are counted rather than clamped.

The standalone report is allowlisted JSON and Markdown. Raw source IDs, fixture identifiers beyond the approved project label, DSNs, tokens, payloads, exception text, and database identifiers are excluded. Failure paths emit a report too. Proposed latency limits are labeled as proposals, not owner-approved acceptance gates; the hard gates are workload bounds, settlement, scoped ID reconciliation, queue drain, and graceful shutdown.

## Database connection budget and evidence boundary

The existing runtime-role limit remains 4. The backlog uses one API process with pool size 3, `max_overflow=0`, and one reserved slot. The Gateway uses HTTP only and opens no direct PostgreSQL connection. The workflow selects this profile only when the backlog input is enabled, serializes the shared fixture writer profiles, runs from reviewed `main` only, and pauses in the already-protected `supabase-integration-test` environment for owner approval. The input defaults to false.

Secret-free CI tests use a disposable PostgreSQL 17 service and the production FastAPI app, Gateway SQLite store, and HTTP sender. They can establish SQL/application behavior on that disposable server; they do **not** emulate or establish live Supavisor behavior, Supabase performance, or production impact. No real cloud workflow is dispatched by this change. A post-merge, owner-approved run is required for those observations.

## Regression references

The repository already has PostgreSQL-backed 3,500-message batch regression coverage in `tests/integration/test_phase231_postgres_batch.py`; the cloud OPC UA simulator profile is implemented by `scripts/cloud_opcua_gateway_e2e.py`. This profile adds durable SQLite backlog delivery and concurrent live sampling without replacing those existing choices or running them concurrently against the shared fixture.
