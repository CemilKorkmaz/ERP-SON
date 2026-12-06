# Phase 2.1 progress — verified status

**Updated:** 2026-12-05 UTC
**Repository/branch:** `CemilKorkmaz/ERP-SON` / `arena/4f3d5417-erp-son`

This is not a production-readiness declaration. Evidence levels are kept distinct.

## Implemented and pushed

- Alembic schema revisions for PostgreSQL RLS/grants and tenant/factory/receipt integrity; canonical history remains `backend/alembic`.
- Receipt payload identity, duplicate conflict rules, commit-transaction telemetry/latest/alarm persistence, strict MQTT topic identity and signed application ACK code.
- Supabase invite/accept and asymmetric JWT/JWKS/AAL2 code path.
- Frontend Supabase login/reset/MFA UI path; no real Auth session proof.
- Read-only PLC boundary preserved.
- Main code commit: `d90ae09`; subsequent documentation/status commits are on the same feature branch.

## Fresh checks in this continuation

- `.venv/bin/pytest -q`: 21 passed, one Starlette/AnyIO deprecation warning.
- `python -m compileall -q backend gateway tests`: passed.
- Fresh disposable SQLite `alembic upgrade head` then `alembic check`: passed, no model drift.
- `npm run build` in `frontend/`: passed; 576.36 kB minified JS, 165.52 kB gzip, warning above 500 kB.
- Secret-pattern and migration destructive-token scans: no hit; only tracked environment file is `.env.example`.
- Docker/Mosquitto/PostgreSQL local executables not present in environment; no live Compose test.

## Live Supabase observation

The latest `list_projects` response confirmed exact target ref `dycumykhciwzplyiqftz`, name ERP-SON, Tokyo `ap-northeast-1`, PostgreSQL 17.12, `ACTIVE_HEALTHY`. No write was made in this continuation. Read-only query confirmed Alembic head `91485b87d171`, migrations `phase2_core_schema_repaired`, `phase2_rls_grants`, `phase2_1_integrity_receipt_binding`, 29 application tables, 50 FKs, 73 public indexes, 29 RLS-enabled tables, 12 policies, 12 authenticated SELECT grants and 0 anon table grants. Estimated app rows and telemetry rows are zero. DB system health was healthy; Realtime health metadata says `db_connected=false`, `replication_connected=false`.

Earlier completed work applied those migrations and changed Auth `disable_signup=true` after exact ref confirmation. A synthetic two-tenant transaction using PostgreSQL `authenticated` role and simulated JWT subject claim passed and rolled back. These are not real JWT, PostgREST, application API, Auth invitation or telemetry E2E tests.

## Not complete

- Live Auth invitation, login, password reset, refresh/logout, TOTP and signed JWT/JWKS.
- Real Data API/PostgREST RLS negative tests and production backend tenant revocation.
- Simulator/Gateway → Supabase receipt/telemetry/snapshot/UI and ACK correlation.
- Real MQTT TLS/auth/topic ACL, broker/DB outage, commit-before-ACK crash, measured offline/10-minute recovery.
- Persistent alarm lifecycle against remote PostgreSQL.
- Windows desktop/service/EXE/installer or any real PLC test.
- Backup restore, capacity/load/latency, retention and production deployment.

## GitHub

The documentation checkpoint `9de82ae` was committed and pushed; at status capture local and origin both pointed at that SHA and worktree was clean. CI passes observed: `47647200841` for `7b9751b`, `47647250831` for `c7de719`, `47647290415` for `e7bc036`, and `47647348710` for docs-only `b96cd4f`. No separate run for `9de82ae` was visible at capture time. No PR was open.

## Next gates

1. Commit/push reviewed documentation and inspect CI for resulting HEAD.
2. With owner-approved callback and secret-managed runtime role: real Auth/JWKS/AAL2/PostgREST and API multi-tenant tests.
3. Provision an isolated authenticated TLS broker with gateway ACL; then test HTTP and MQTT commit→receipt→snapshot→ACK and retries.
4. Measure outage, duplicate, loss, delay and queue-drain metrics before deciding Windows Gateway design/build.
5. Test alarm persistence, backup/restore, latency/capacity, and approved Turkey-vs-Europe decision.
