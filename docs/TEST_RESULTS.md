# Test results and evidence limits

**Updated:** 2026-12-05 (UTC)
**Scope:** Local Phase 2.1 working tree on `arena/4f3d5417-erp-son`; not cloud or factory verification.

## Local Phase 2.1 evidence

| Check | Result | Evidence boundary |
|---|---|---|
| Backend pytest | **PASS — 21 passed, 1 warning** | `.venv/bin/pytest -q`; includes SQLite, mock Supabase key/JWT tests, idempotency, tenant scope, alarms, and MQTT ACK handler tests. Warning: Starlette uses deprecated AnyIO `BlockingPortal` alias. |
| Python compilation | **PASS** | `python -m compileall -q backend gateway tests`; syntax/bytecode only. |
| Whitespace check | **PASS at last run** | `git diff --check`; rerun after final documentation/code edits. |
| SQLite migration upgrade | **PASS** | Fresh disposable SQLite DB: `DATABASE_URL=sqlite:////tmp/erp_21_finalverify.db .venv/bin/alembic upgrade head`. |
| SQLite model parity | **PASS** | Same migrated DB: `alembic check` → `No new upgrade operations detected`. |
| PostgreSQL migration SQL generation | **PASS (offline only)** | `alembic upgrade ... --sql` generated core/RLS/integrity SQL. No live PostgreSQL connection or execution. |
| Receipt/ACK behavior | **PASS (unit tests)** | Payload/identity-bound duplicate handling, signed ACK generation/verification, pending ID matching, failed transaction produces no ACK. No broker/network E2E. |
| Tenant and alarm behavior | **PASS (local SQLite tests)** | Cross-tenant list/history boundary, gateway/machine consistency, source-time ordering, alarm lifecycle and no physical reset. |
| JWT verification | **PASS (mock key)** | Generated RSA test key validates RS256 issuer/audience/expiry/signature and membership scoping. Not a real Supabase JWKS request or login. |
| Auth invite flow | **CODED, NOT INTEGRATION-TESTED** | Supabase Auth admin invite call, membership provisioning, pending acceptance, and AAL2 guards exist. No service-role key, live invite or callback test. |
| Supabase project/Auth | **PASS (limited)** | Exact target ref verified. `disable_signup=true` applied; site URL remains localhost and redirect allowlist empty. No Auth user was invited. |
| Git push / PR / CI | **PUSHED; PR NONE; CI PASS** | Commits pushed on the feature branch. `gh pr list` returned `[]`. CI run `47647200841` passed for implementation SHA `7b9751b`; run `47647250831` passed for docs-only SHA `c7de719`. Later commits are documentation-only. |
| Live PostgreSQL migration | **PASS after corrected retry** | First attempt rolled back on missing tag composite unique key. After repair, three migrations applied; 30 public tables (29 app), remote Alembic head `91485b87d171`, expected constraints verified, all 29 app tables RLS-enabled, 12 authenticated SELECT grants and no anon table grants, receipt hash NOT NULL, telemetry/tenant row counts zero. |
| Live RLS policy test | **PASS (synthetic DB role/claim)** | All 29 app tables RLS-enabled and 12 policies found. Transactional two-tenant fixture, `authenticated` role and simulated request subject asserted cross-tenant isolation; transaction rolled back and read-back found no fixtures. Not a real JWT/PostgREST/API login. |
| MQTT broker/TLS/ACL E2E | **NOT RUN** | No actual broker credentials/TLS/ACL, outage test, or measured QoS retry. |
| Frontend production build | **NOT RE-RUN IN PHASE 2.1** | Earlier Phase 2 report recorded a successful Vite build with a large-chunk warning; that is not fresh Phase 2.1 evidence. |
| Docker Compose / Windows / PLC | **NOT RUN** | No Docker/Windows hardware execution/PLC read test is claimed. |

## Migration notes

- Initial revision `fbaabff3dbfd` has a one-constraint repair (`uq_tags_tenant_id`) after the first live PostgreSQL attempt exposed a missing unique FK target and rolled back. The corrected core, RLS and integrity migrations then applied successfully to the verified empty target. Follow-up `91485b87d171` conditionally ensures the key for already-stamped DBs. Check every deployed environment because the pushed revision changed.
- The follow-up is forward-only. Existing relational inconsistencies abort the migration; no migration cleanup/deletion is performed.
- Legacy receipts receive an explicit unverified sentinel hash and are not ACKed as verified duplicates until reconciled.
- `alembic check` ran on a fresh migrated SQLite DB. No live PostgreSQL/Alembic parity check occurred.

## Remote project status

The intended project `dycumykhciwzplyiqftz` is `ERP-SON`, `ap-northeast-1`, PostgreSQL 17.12. The remote project showed healthy top-level DB/Auth/REST/Realtime service status but Realtime metadata reported no DB/replication connection. Auth self-signup is disabled; the localhost site URL and empty redirect allowlist remain. The three schema/RLS/integrity migrations are applied and verified. No secret, persistent synthetic DB row, or Auth invite was added.
