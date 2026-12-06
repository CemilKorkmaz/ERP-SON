# AI / developer handoff — ERP-SON

**Last reviewed:** 2026-12-05 (UTC)
**Repository:** `CemilKorkmaz/ERP-SON`
**Active branch:** `arena/4f3d5417-erp-son` (do not switch branches)
**Phase 2.1 implementation/docs commits** (including `d90ae09`, `f703a91`, and `7b9751b`) were pushed to `origin/arena/4f3d5417-erp-son`. Re-check current `HEAD`, GitHub CI/PR state, and `git status` before reporting or editing.

## User intent and non-negotiable limits

Continue the existing repository; do not rewrite it. Prioritize secure multi-tenant persistence, telemetry reliability, tenant/RLS isolation, invite-only Auth, MQTT ACK/offline behavior, alarms, and truthful handoff. Keep the PLC interface **read-only**: never add PLC writes/control, physical reset/output, safety bypass, public PLC exposure, or unsafe OPC UA configuration. Do not represent simulator values as real. Do not delete data, touch another Supabase project, create a new project, change region, incur paid upgrades, or perform destructive migrations. Never store credentials or tokens in Git/docs/chat.

Before each Supabase mutation, re-list projects and verify ref exactly `dycumykhciwzplyiqftz`; only that project is in scope. Alembic is canonical schema history; do not mutate Supabase-managed `auth` schemas or assume a backend DB connection enforces JWT RLS. Keep server/service-role credentials out of browser code. Do not weaken JWT signature checks. Report mocked, local, integration, and production verification separately.

## Current repository work

- The pushed Phase 2 commit is `a62b36f` (`feat: implement phase 2 database auth and tenant infrastructure`). The pushed initial Alembic revision `fbaabff3dbfd` has one minimal repair: add `uq_tags_tenant_id`, required because the original `tag_mappings` composite FK references `(tags.tenant_id, tags.id)` and live PostgreSQL rejected the missing unique key. The attempted Supabase migration rolled back; the project had no public tables/history. Follow-up `91485b87d171` after `769f6b8ac412` conditionally adds that key for already-initialized databases and contains the remaining Phase 2.1 schema work. Since the initial file is changed after push, inspect every deployed environment before release.
- `backend/app/models.py`: tenant/factory composite integrity constraints and indexes, including tenant-bound notification, alarm acknowledgement, maintenance record, PLC device, and batch/order references; payload-bound telemetry receipt.
- `backend/alembic/versions/91485b87d171_phase2_1_integrity.py`: forward-only additive/integrity migration. It checks existing relationship consistency before DDL, backfills legacy receipt hashes with an explicit all-zero “unverified” sentinel (not a fabricated digest), and refuses to treat those legacy message IDs as ACKable duplicates. Review both Python migration and generated SQL before any remote deployment. No row deletion is intended.
- `backend/app/main.py`: transaction-persisted telemetry/latest value/alarm lifecycle, tenant/factory/gateway/machine validation, 64 KiB values cap, simulation rejection in production, payload hash duplicate binding, invite/accept endpoints, and AAL2 checks for privileged provisioning actions.
- `backend/app/auth.py`: asymmetric Supabase JWT verification (ES256/RS256), issuer/audience/expiry checks, DB membership scopes, pending invite context, and JWT `aal` propagation.
- `backend/worker.py`, `gateway/core.py`: broker configuration checks, allowlisted topic identity, HMAC-signed identity-bound ACKs, and gateway pending-message/receipt validation before local queue deletion.
- `tests/`: MQTT acknowledgement and tenant/auth/receipt/alarm tests. A passing unit suite is not a real broker or production integration test.
- `infrastructure/supabase/migrations/`: generated PostgreSQL snapshots. Alembic remains canonical; do not apply snapshots and then replay the same schema revisions.

## Verified locally in this work

- `.venv/bin/pytest -q`: **21 passed**, one Starlette/AnyIO `BlockingPortal` deprecation warning.
- `python -m compileall -q backend gateway tests`: passed.
- `git diff --check`: passed at last check (re-run after docs/final edits).
- Fresh SQLite `alembic upgrade head` and `alembic check`: passed; parity output `No new upgrade operations detected`.
- PostgreSQL-dialect offline SQL generated for the core, RLS/grants, and Phase 2.1 integrity revisions. This is **not** live PostgreSQL execution.
- No local Docker/PostgreSQL/Mosquitto/Windows runtime evidence is available. No live MQTT TLS/ACL E2E, real PLC, Windows install/run, API deployment, or browser-to-Supabase login was performed.

## Supabase project observation and action

The only in-scope project was re-confirmed by `list_projects` and `get_project` as ref `dycumykhciwzplyiqftz`, name `ERP-SON`, region `ap-northeast-1` (Tokyo), PostgreSQL 17.12, project status `ACTIVE_HEALTHY`. Before schema work, its migration list and public table inventory were empty. DB/Auth/REST/Realtime service health reported healthy, but Realtime metadata said `db_connected:false` and `replication_connected:false`; retain FastAPI WebSocket rather than assuming Supabase Realtime is used.

Auth was read, then **only `disable_signup` was changed to `true`** to enforce invite-only signup. Email remains enabled, auto-confirm remains disabled, TOTP enroll/verify are enabled, current `site_url` remains `http://localhost:3000`, and redirect allowlist remains empty. No production domain was invented. Invite redirect/email delivery is not production-ready until the owner supplies an approved deployed URL and configures the allowlist.

The first core migration attempt rolled back because PostgreSQL rejected the missing unique target required by the existing `tags` composite FK. The pushed initial revision now has the minimal `uq_tags_tenant_id` repair; follow-up `91485b87d171` conditionally ensures it for already-stamped DBs. After re-confirming the exact ref, three migrations were successfully applied: `phase2_core_schema_repaired`, `phase2_rls_grants`, and `phase2_1_integrity_receipt_binding`. Verification found 30 public tables (29 app + Alembic), Alembic head `91485b87d171`, RLS on all 29 app tables, 12 SELECT policies, only 12 authenticated SELECT table grants (none for anon), expected composite FKs, and a NOT NULL 64-char receipt hash. A two-tenant synthetic `authenticated`-role RLS test with a simulated subject claim passed inside a transaction; rollback and follow-up read confirmed zero test rows. This is not a real signed JWT/PostgREST/API test. No persistent synthetic records, secrets, credentials, or Auth user invites were added. Auth `disable_signup=true` is the other live change. Reconfirm project ref before every further remote mutation.

## Immediate next actions

1. Inspect `git status`, review the complete diff (especially auth/invite and MQTT ACK code), scan for secrets, and complete the Phase 2.1 docs.
2. Re-run pytest, compileall, SQLite Alembic upgrade/check, PostgreSQL offline SQL generation, `git diff --check`, and secret-pattern scan.
3. Re-check the applied migration history and live grants/constraints read-only. Continue with real Supabase invited-user/JWKS/AAL2 and app/API tests only after the owner supplies the actual callback URL and first-admin procedure. Keep test data transient/synthetic and rollback-clean.
4. Re-check CI/PR status after the latest push. `gh pr list` is empty. CI run `47647200841` passed for implementation SHA `7b9751b` and run `47647250831` passed for docs-only SHA `c7de719`; later branch commits are documentation-only.
5. Continue broker/TLS/ACL E2E, live PostgreSQL/RLS/Auth tests, latency/load/retention/backup design, and Windows build/run separately as dependencies permit.

See [`PHASE2_1_TECHNICAL_REPORT.md`](PHASE2_1_TECHNICAL_REPORT.md) for detailed implementation, evidence, limits, and deployment status.
