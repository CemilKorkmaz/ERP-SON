# Phase 2.1 progress status

**Updated:** 2026-12-05 (UTC)
**Repo/branch:** `CemilKorkmaz/ERP-SON` / `arena/4f3d5417-erp-son`
This status is specific to the existing repository and branch. Do not infer deployment readiness from a passing local suite.

## Implemented in the repository

- Retained SQLAlchemy's 29-table application model and made Alembic the canonical schema history. The pushed initial revision `fbaabff3dbfd` has a minimal repair adding `uq_tags_tenant_id`: a first PostgreSQL migration attempt was rolled back because `tag_mappings` referenced non-unique `(tags.tenant_id, tags.id)`. Follow-up revisions `769f6b8ac412` (PostgreSQL RLS/grants) and `91485b87d171` (tenant integrity and receipt binding, including conditional key addition for already-stamped DBs) extend the history. Inspect all deployed environments because the initial revision changed after push.
- Added composite tenant/factory FKs and indexes for notification membership, alarm acknowledgements, maintenance records, PLC devices, and production-order batches. Migration preflight aborts on existing mismatched rows without deleting or rewriting them.
- Added payload-hash-bound telemetry receipts, fail-closed legacy receipt sentinel handling, idempotency identity/payload checks, 64 KiB values limit, production simulation rejection, and active tenant/factory/gateway/machine consistency checks.
- Kept persistence of telemetry, receipt, latest snapshot, and alarm edges atomic; out-of-order source timestamps do not overwrite a newer snapshot.
- Added HMAC-SHA256 identity-bound MQTT acknowledgements. Gateway removes only a currently pending row after verifying topic, identity, accepted status, and signature. Production startup requires TLS/credentials/allowlist and per-gateway ACK secrets.
- Added Supabase Auth invite/accept backend path, pending membership context, and cloud AAL2 checks for privileged provisioning actions. Server role key is a placeholder only and must never be exposed to the browser.
- Added/generated PostgreSQL SQL snapshots under `infrastructure/supabase/migrations/` from the Alembic history.
- Preserved the monitoring-only/read-only PLC boundary. Alarm ACK is an application audit record and does not reset physical equipment.

## Local verification completed

- `.venv/bin/pytest -q`: **21 passed**, 1 Starlette/AnyIO deprecation warning.
- `python -m compileall -q backend gateway tests`: passed.
- Fresh SQLite `alembic upgrade head` and `alembic check`: passed; `No new upgrade operations detected`.
- PostgreSQL dialect offline SQL generation: passed for core, RLS/grants, and Phase 2.1 integrity revisions.
- Offline SQL generation is not live PostgreSQL execution. Unit tests and fakes are not a real MQTT broker/TLS/ACL E2E.

## Supabase / cloud status

The intended project was re-confirmed as ref `dycumykhciwzplyiqftz` (`ERP-SON`, `ap-northeast-1`, PostgreSQL 17.12). Before remote schema work its public application schema and migration history were empty. DB/Auth/REST/Realtime reported top-level healthy, but Realtime metadata showed `db_connected:false` and `replication_connected:false`.

After confirming exact ref, Auth `disable_signup` was changed to `true` (invite-only). Email remains on, auto-confirm off, TOTP enrollment/verification enabled, site URL `http://localhost:3000`, redirect allowlist empty; no production URL was invented. The initial migration attempt was rolled back after a missing tag unique key was detected. Three corrected migrations then succeeded: core (`phase2_core_schema_repaired`), RLS/grants (`phase2_rls_grants`), and integrity (`phase2_1_integrity_receipt_binding`). Remote Alembic head is `91485b87d171`; 30 public tables, 29/29 app tables RLS-enabled, 12 SELECT policies, expected composite constraints. Synthetic two-tenant authenticated-role RLS check passed inside a rolled-back transaction; read-back confirmed no fixtures remain. No persistent synthetic records, service-role secret, Auth user/invite, or database credential was added.

## Not verified / not complete

- Live migration now applied; however real signed JWT/PostgREST access, Supabase Auth invite/email callback/JWKS flow, production backend authorization, and full RLS via an actual Supabase session remain untested. A synthetic role/claim SQL test is not a real user session.
- Real MQTT broker with TLS/auth/topic ACL, QoS retry, offline recovery, DB/network outage, and end-to-end application ACK/queue deletion.
- Windows executable/service build and actual Windows install/run; real PLC polling/read-only commissioning.
- API/UI/database load targets, retention/partitioning, backup/restore/PITR, capacity, deployment and DR runbooks.
- No Phase 2.1 PR, release, CI result, application deployment, or production result is claimed.

## Next work

1. Reconfirm CI/PR state for latest branch head. CI `47647200841` passed for implementation SHA `7b9751b` and `47647250831` passed for docs-only SHA `c7de719`; later commits are documentation-only. No PR was open at last check.
2. Re-check applied remote history/schema read-only; any future remote mutation requires exact ref confirmation, backup/preflight review, and no destructive SQL.
3. Test real Supabase invite/JWT/JWKS/AAL2 and PostgREST user-scoped RLS after the owner supplies actual callback and first-admin provisioning details; preserve backend authorization.
4. Establish real broker/TLS/ACL and Windows build infrastructure; report each level of test evidence separately.
5. Measure Turkey-to-region latency and validate data residency before considering Tokyo vs Europe. Do not create a project or move region without separate approval.
