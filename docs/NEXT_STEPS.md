# Phase 2.2 next steps

## Current Phase 2.3.1 next steps — 2026-12-05 UTC

The older checklist below documents Phase 2.2 and is historical. PG CI SQL/backlog/10-minute profiles now passed; remaining gates require owner workstation/cloud and real browser observation.

1. On the Mac with the existing stack and synthetic Phase 2.2 fixture, first verify the fixture cleanup DB role/CA and use `./scripts/run_phase231_mac_benchmark.sh`. Review the generated `.demo-logs/phase231-report-<run>.json`, especially `cleanup_succeeded`, ID integrity, accepted/retry/reject and cleanup status. Do not share `.env.cloud.local` contents.
2. The script intentionally does not touch/read the durable Gateway SQLite DB; queue values are `null`. Separately observe queue counts via approved operator UI/logs while the real Gateway is running. If its synthetic fixture heartbeat is recent, stop the test gateway before invoking the runner to avoid race/collisions.
3. Measure source→ERP browser render p50/p95/max and frontend REST request counts with browser instrumentation; current CI API ACK is not UI timing. Measure real-network RTT separately from SQL statement delay.
4. Validate Windows/Mac Gateway live/history scheduling/restart/lease recovery with synthetic isolated queue. Confirm `tail -f .demo-logs/cloud-gateway.log` output on the owner machine (no logs were captured in this workspace).
5. Keep Phase 2.3.1 unaccepted until cloud/user Mac evidence proves real total throughput, queue stability, UI p95 ≤5 sec, history drain and exact IDs. Never use the general benchmark for cloud writes; it lacks cleanup.
6. After code/report changes, push active branch and check exact-SHA CI; current CI success is documented in the technical report. Preserve `.env.cloud.local`, CA, existing Gateway config and SQLite DB.


1. Recheck Git state and finish local tests/secret scan. Commit/push only `arena/4f3d5417-erp-son`; verify CI for exact SHA.
2. Wait for Supabase connector/API recovery; verify project ref and read back Auth URL/allowlist plus optional settings changed/normalized by update. Do not repeat mutation until state is read.
3. Owner configures `.env.cloud.local` on an authorized workstation: exact project Connect host, TLS CA, restricted runtime DB DSN, separate fixture DSN/role, service-role key and unique test passwords. Never send credentials in chat.
4. Run read-only `backend/scripts/cloud_preflight.py`; require PostgreSQL 17.12, revision `91485b87d171`, 29 tables and non-superuser runtime role before continuing.
5. Run fixture seeder and Auth account helper; confirm tenant A/B, factory, machine, gateway identities and users in app tables.
6. Start cloud HTTP demo. Verify OPC UA reads, SQLite queue, gateway token, FastAPI commit, receipts, telemetry, snapshots, WebSocket/UI. Capture three correlated messages and reach 100 unique messages with a run ID. Check DB query before/after.
7. Test real user JWT/JWKS, token negative cases, tenant A/B, PostgREST/RLS, WebSocket and revocation.
8. Only after HTTP gate: start real TLS/auth/ACL MQTT broker; verify topic denial, QoS duplicate and signed application ACK after DB commit.
9. Measure backend/broker/DB interruptions, restart, 600-second queue behavior and ID-set equality; then test live PostgreSQL alarm lifecycle.
10. Do not begin Windows Desktop/real PLC stage until cloud reliability gates pass. Keep PLC read-only.

## Phase 2.3 operator verification next

1. Review `docs/PHASE2_3_TECHNICAL_REPORT.md`; verify exact commit and CI status after current-branch push.
2. On the existing operator machine, retain `.env.cloud.local`, CA, generated gateway JSON and SQLite. Back up SQLite while gateway is stopped; upgrade in place using `docs/GATEWAY_SETUP.md`.
3. Run the scoped sequence permission repair against the existing `erp_runtime` role only if required. Confirm role is neither superuser nor BYPASSRLS; do not share DSNs or credentials.
4. Start API/gateway and validate `/live`, `/ready`, one existing single-message request, small batch, duplicate retry, per-message rejection and late timestamp behavior. Check queue IDs before/after; make sure no old SQLite rows disappear.
5. After a controlled local check, measure actual cloud batch latency and queue drain using the provided benchmark/monitoring tools. Label measurements by environment and avoid synthetic production records without explicit authorization.
6. Perform a supervised 10-minute offline/recovery test, compare queued/ACKed message ID sets, inspect error queue and verify manual requeue. Then test on macOS and Windows; those are not validated in this agent run.
7. Keep PLC access read-only; preserve MQTT transport and verify broker QoS/signed-ACK path separately. Do not raise poll interval to hide lag; identify true source of throughput bottleneck.
