# Phase 2.2 next steps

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
