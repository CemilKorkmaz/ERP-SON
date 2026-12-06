# Changelog

## Phase 2.1 status follow-up — 2026-12-05

- Re-audited current branch/base, clean starting worktree, remote head and repository environment-file tracking.
- Re-ran pytest (21 passed, 1 upstream deprecation warning), Python compile, disposable SQLite Alembic upgrade/parity, and frontend production build (576.36 kB minified main JS warning).
- Targeted secret and destructive migration scans had no matches.
- Reconfirmed only authorized Supabase ref and read-only verified PostgreSQL 17.12 / Alembic `91485b87d171`, 29 app tables, 50 FKs, 73 indexes, RLS/grants and zero test/telemetry rows. No remote changes made in this continuation.
- Expanded technical handoff and added schema, Supabase, gateway and capacity/cost documents with explicit unverified status and no fabricated telemetry/outage evidence.

## Phase 2.1 — implementation and prior integration work

- Strengthened tenant/factory foreign-key integrity and payload-bound telemetry receipts.
- Added PostgreSQL RLS/grants migration, transaction-bound telemetry/latest/alarm persistence, and signed MQTT application ACK behavior.
- Added invite/accept backend flow, asymmetric Supabase JWT/JWKS verification, AAL2 checks for privileged actions, and cloud login/MFA UI path.
- Applied core schema, RLS/grants and integrity migrations to the confirmed ERP-SON project; disabled public signup. A transient synthetic RLS role/claim test passed and rolled back.
- Verification boundaries: Auth invite/JWT/PostgREST, MQTT real broker, end-to-end cloud telemetry, outage resilience, Windows Gateway/PLC, production deployment and capacity remain unverified.
