# ERP-SON — AI / engineering handoff

**Reviewed:** 2026-12-05 UTC
**Repository:** `CemilKorkmaz/ERP-SON` — https://github.com/CemilKorkmaz/ERP-SON
**Active branch:** `arena/4f3d5417-erp-son` (do not switch)
**Base:** `e697852c3fb40c68457af3b9245e8c114c30e407`

## User intent and hard limits

Complete Phase 2 before Phase 3 by making integrations measurable, not by adding shallow ERP modules. Preserve this repository/branch and existing work. Before every Supabase mutation, list projects and verify ref exactly `dycumykhciwzplyiqftz`; never touch the other project. No project creation/deletion, region change, paid service, destructive migration or data deletion without approval. Keep secrets out of Git/docs/chat. Alembic is canonical; do not alter Supabase-managed schemas; do not assume direct PostgreSQL API sessions enforce end-user RLS. Keep public signup off and do not invent callback domains. No PLC writes/reset/output, safety bypass, internet PLC exposure or disabling OPC UA certificate security.

## Current evidence summary

- Phase 2/2.1 code and updated documentation are committed/pushed to this feature branch. Main commits: `a62b36f`, `d90ae09`, `f703a91`, `7b9751b`, `c7de719`, `e7bc036`, `b96cd4f`, `9de82ae`. At report capture, `9de82ae` was both local and origin HEAD with clean worktree. CI run `47647348710` passed for docs-only `b96cd4f`; no separate run for `9de82ae` was visible.
- Existing confirmed Supabase project: `ERP-SON`, `dycumykhciwzplyiqftz`, `ap-northeast-1`, PostgreSQL 17.12, `ACTIVE_HEALTHY`. Latest connector list/get/read-only queries re-confirmed exact ref. No remote mutation was made in latest continuation.
- Remote migrations: `phase2_core_schema_repaired`, `phase2_rls_grants`, `phase2_1_integrity_receipt_binding`; Alembic `91485b87d171`. Read-only catalog: 29 app tables, 50 FKs, 73 indexes, 29 RLS tables, 12 policies, 12 authenticated SELECT grants, 0 anon table grants; app rows/telemetry estimated zero.
- Signup disabled, email enabled, auto-confirm disabled, TOTP enrollment/verification enabled. Site URL is `http://localhost:3000`, redirect allowlist empty; local Vite is `http://localhost:5173`, recovery path `/reset-password`. No user was invited; no Auth/JWT/MFA round trip.
- Prior synthetic RLS test used PostgreSQL `authenticated` role plus simulated `request.jwt.claim.sub` in a transaction and rolled back. It is not signed JWT/PostgREST/API proof.
- Latest local reruns: `.venv/bin/pytest -q` **21 passed**, 1 Starlette/AnyIO deprecation warning; Python compile passed; temporary SQLite upgrade + `alembic check` passed; frontend `npm run build` passed with 576.36 kB JS chunk warning (165.52 kB gzip). Targeted secret scan had no matches; tracked `.env.example` only.
- No actual gateway→Supabase telemetry, real MQTT TLS/ACL, application ACK over broker, offline/10-minute metric, remote alarm lifecycle, Windows GUI/service/EXE/installer or PLC test. Docker/Mosquitto/psql tools absent. No production deployment or PR.

## Architecture and source pointers

- `backend/app/models.py`, `backend/alembic/versions/`: models and canonical migrations; initial revision has tag unique-key repair, RLS revision `769f6b8ac412`, integrity revision `91485b87d171`.
- `backend/app/main.py`: transaction persistence, tenant API, invitations, alarms, FastAPI WebSocket.
- `backend/app/auth.py`: ES256/RS256 JWKS verifier and DB-backed tenant/factory scope; live signing key unverified.
- `backend/worker.py`, `gateway/core.py`: MQTT worker, signed ACK, durable SQLite queue and HTTP/MQTT delivery. Unit/mock only.
- `frontend/src/main.tsx`, `supabase.ts`, `LoginScreen.tsx`: demo dashboard/cloud auth UI. Not connected to a verified cloud API deployment; demo IDs/labels remain in UI.
- New detailed handoff/report/checklist: `docs/PHASE2_1_TECHNICAL_REPORT.md`; see also `docs/SUPABASE_SETUP.md`, `docs/DATABASE_SCHEMA.md`, `docs/GATEWAY_SETUP.md`, `docs/CAPACITY_AND_COST.md`.

## Critical next actions

1. `git status`, `git diff --check`, inspect exact doc diff; commit/push only current feature branch; query CI for current pushed SHA and PR status.
2. Do not repeat migrations on current target: they are applied. For any mutation, reconfirm project ref, history/schema, backup/restore and no-data-loss preflight.
3. Obtain owner-approved exact Auth callback and disposable test admin/user flow; use secret manager for backend runtime and migration credentials. Test real invitation/login/reset/refresh/logout/TOTP/AAL2, JWKS valid and negative cases, PostgREST and API RLS, revoked membership.
4. Provision isolated authenticated TLS broker with topic ACL; run OPC UA simulator→Gateway→worker→Supabase→API/WebSocket and correlate source time/message ID/receipt/telemetry/snapshot/ACK. Then test outage, duplicate, crash and queue drain with recorded counts.
5. Test PostgreSQL alarm persistence, then capacity/backup/latency. Only after these gates proceed to desktop Gateway/Windows service/build and actual Windows validation.
6. Reassess frontend chunking and AnyIO deprecation without unreviewed dependency churn.

## Safety and truthfulness

No test data is currently persisted remotely. Never label simulator values as factory measurements. Report local, mock, remote metadata, integration and production verification separately. Preserve read-only PLC boundary. Do not use real plant network/broker until approved isolation and safety review.
