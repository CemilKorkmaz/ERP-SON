# ERP-SON Phase 2.1 Technical Report

**Review date:** 2026-12-05 (UTC)
**Repository / branch:** `CemilKorkmaz/ERP-SON` / `arena/4f3d5417-erp-son`
**Scope:** Phase 2.1 work in the existing repository; no rewrite.
**Delivery status:** Implementation and local verification in progress. This report distinguishes code, local tests, remote metadata changes, and production evidence.

## Executive summary

Phase 2.1 strengthens tenant consistency, binds MQTT delivery acknowledgements to committed payload receipts, validates gateway-to-machine identity, adds invite-only Auth provisioning support, requires AAL2 for privileged provisioning endpoints in cloud mode, and records alarm lifecycle edges. A PostgreSQL migration attempt exposed a missing unique target for the original `tag_mappings` composite FK; the remote migration tool rolled back and the project had no public tables/history. The pushed initial revision `fbaabff3dbfd` now has a minimal `uq_tags_tenant_id` repair, while follow-up `91485b87d171` after RLS/grants revision `769f6b8ac412` conditionally adds this key for databases already at the initial version. Because an already-pushed revision changed, every deployed database must be inspected before release; do not assume the target project is the only environment.

Local evidence: **21 pytest passed** (one upstream Starlette/AnyIO deprecation warning), Python compilation passed, SQLite Alembic upgrade and model parity passed, and PostgreSQL-dialect offline SQL generation succeeded. The first live PostgreSQL migration attempt failed on a missing unique FK target and was rolled back; after fixing it, core/RLS/integrity migrations succeeded and the remote Alembic head was verified. A synthetic authenticated-role tenant/factory RLS check passed inside a transaction and left no rows. Real signed Supabase JWT/PostgREST/API login, MQTT broker E2E, Windows run, and PLC test remain unverified.

The intended Supabase project was identified and re-confirmed as `dycumykhciwzplyiqftz` (`ERP-SON`, `ap-northeast-1`, PostgreSQL 17.12). Initial read-only inspection found no public application tables and no migration history. We changed only the Auth setting `disable_signup` from enabled to **disabled** (invite-only); the existing localhost site URL and empty redirect allowlist were intentionally left unchanged. The core, RLS/grants, and Phase 2.1 integrity migrations were subsequently applied to the verified target project and verified at Alembic head `91485b87d171`; the earlier failed attempt had rolled back. A synthetic two-tenant RLS test ran inside a transaction and was rolled back, leaving zero fixture rows. No persistent synthetic data, invited user, or secret was added.

## 1. Scope and safety boundaries

- Preserve the existing OPC UA gateway, durable SQLite store-and-forward, FastAPI API/WebSocket, frontend, and demo workflows.
- Maintain the strict **read-only PLC** boundary. No write/control/reset/output/safety-bypass API or physical action was added.
- Keep simulator data identified as simulation; production ingestion rejects `source=simulation`.
- Do not touch another Supabase project, create a new project, change region, delete records, weaken JWT checks, or expose a service-role key.
- Alembic is the canonical database history. PostgreSQL direct connections used by the API do not automatically enforce Supabase user RLS; backend authorization remains mandatory.

## 2. Implemented changes

### 2.1 Migration history and tenant integrity

`backend/alembic/versions/fbaabff3dbfd_initial_core_schema.py` has one repair over pushed Phase 2 history (`a62b36f`): `uq_tags_tenant_id` is required for the existing composite FK from `tag_mappings` to `(tags.tenant_id, tags.id)`. The target Supabase migration attempt rolled back before applying any schema because the project was empty. This is not proof about any other environment. The follow-up revision contains an idempotent ensure-key step for databases already stamped at the original initial revision.

Follow-up revision `backend/alembic/versions/91485b87d171_phase2_1_integrity.py` extends the current history after `769f6b8ac412`. It:

- adds a payload hash to `telemetry_ingestion_receipts`;
- strengthens tenant/factory relationships for notifications, alarm acknowledgements, maintenance records, PLC devices, and production batches;
- adds the parent unique keys and lookup indexes needed for those composite FKs;
- checks existing relationships before changing constraints and aborts on mismatched/orphan records rather than rewriting or deleting them;
- is deliberately forward-only because downgrading would remove receipt binding/security and could make accepted data ambiguous.

Legacy receipts are backfilled with an all-zero hash sentinel. That value is explicitly **not** a digest. Application code refuses to accept/ACK those IDs as verified duplicates; operators must reconcile them before relying on a retry. This is a fail-closed compatibility choice.

PostgreSQL deployment snapshots are under `infrastructure/supabase/migrations/`. Alembic remains canonical. The snapshots must not be applied and then followed by a second replay of the same schema history. On the verified target, the remote migration runner has three records (`phase2_core_schema_repaired`, `phase2_rls_grants`, `phase2_1_integrity_receipt_binding`) and `alembic_version` is `91485b87d171`.

### 2.2 Telemetry transaction and idempotency

`persist_sync` now validates that tenant, factory, gateway, and machine are active and correctly assigned; checks simulation prohibition in production; serializes `values` with non-finite values rejected; enforces a 64 KiB serialized-values cap; and computes a stable SHA-256 of the normalized payload.

Telemetry, ingestion receipt, latest-value snapshot, and alarm lifecycle updates commit together. A matching message ID, identity, and payload is a duplicate; reusing an ID with a different tenant/factory/gateway or payload raises an error and is not ACKed. Concurrent exact-duplicate unique conflicts are acknowledged only after the winning receipt is visible and matches the same digest/identity. Out-of-order source timestamps do not replace a newer snapshot or reopen stale alarm state.

### 2.3 MQTT acknowledgement and offline delivery

`backend/worker.py` requires a strict topic shape, allowlisted gateway identity, and payload/topic identity agreement. The worker publishes a QoS 1 acknowledgement only after `persist_sync` returns successfully. The ACK body includes tenant, factory, gateway, message ID, accepted/duplicate flags, and an HMAC-SHA256 signature using a per-gateway secret.

`gateway/core.py` subscribes only to its expected ACK topic; it verifies the identity, accepted flag, signature, and that the message ID is currently in the local durable queue before removing that row. A forged, stale, mismatched, or unsigned ACK cannot delete queued data. Production worker startup requires MQTT credentials, TLS CA, gateway allowlist, and per-gateway ACK secrets. Demo secrets in `.env.example` are placeholders/local-demo-only and must be replaced by an out-of-band secret manager before deployment.

Unit tests cover correct signed ACK generation/verification, pending message identity, malformed identity, duplicate receipt ACK, and not-ACKing an exception. This is **not** a real broker test: TLS chain, broker ACLs, QoS retransmission, network outage, DB outage, durable queue recovery, and broker-to-PostgreSQL end-to-end behavior remain unverified.

### 2.4 Auth, invite-only access, and AAL2

The existing backend validates only asymmetric Supabase JWT signatures (ES256/RS256), trusted JWKS `kid`, issuer, audience, expiry/iat/sub, and loads profile/membership/factory access from the application database. The `aal` claim is preserved in `UserContext`.

Cloud-mode AAL2 is checked before tenant/factory/machine creation and user invitation. `UserInvite` normalizes email, validates the tenant role and active factory IDs, prevents non-platform-admin assignment of top-level tenant roles, calls the Supabase Auth invite endpoint using a server-only service role secret, provisions a profile with invited membership and factory grants in a DB transaction, and writes an audit entry. Invitees have no active authorization until the explicit acceptance endpoint changes the membership status to active. If Auth invite succeeds but the ERP DB provisioning transaction fails, the API returns an error and the invitee remains denied access; manual reconciliation is required.

The invitation endpoint is coded but has **not** been integration-tested against Supabase Auth; no server key was added or retrieved in this work. `SUPABASE_SERVICE_ROLE_KEY` is only a placeholder in `.env.example` and must remain server-side.

### 2.5 RLS and Data API

`769f6b8ac412` provides PostgreSQL-only policies/grants on application-owned `public` tables, with security-definer helper functions for platform admin, active membership, and factory scope. It revokes broad API grants and grants only scoped reads. Backend database connections still rely on backend authorization and are not represented as automatically subject to end-user RLS.

The migrations are applied on the verified project. Read-only checks confirmed RLS enabled on all 29 application tables and the 12 intended SELECT policies. A synthetic two-tenant fixture transaction switched to DB role `authenticated`, set a simulated `request.jwt.claim.sub`, and asserted only the caller's tenant, factory, profile, and factory-access rows were visible; the transaction was rolled back and a follow-up count found zero fixtures. This is a live PostgreSQL policy test with a simulated claim, not a real signed Supabase JWT or PostgREST/API session test.

### 2.6 Alarms

Alarm lifecycle tracks the configured boolean fields (`alarm_active`, `fault`, and names ending `_alarm`): active samples coalesce into one event with updated `last_seen_at`; inactive edges end it. An alarm acknowledgement remains a software audit record and never resets a PLC alarm. The evaluator is intentionally simple; full rule-driven severity, correlation, concurrency testing, notification delivery, and retention are not implemented.

## 3. Supabase project observations and remote changes

The connected Supabase project list and project details identified the intended `ERP-SON` project as ref `dycumykhciwzplyiqftz`, region `ap-northeast-1` (Tokyo), PostgreSQL 17.12. The project was `ACTIVE_HEALTHY`. Before any remote write, migration history was empty and an information-schema read found zero application tables in `public`.

Service health returned DB, Auth, REST and Realtime as top-level healthy. Realtime metadata separately reported `db_connected:false` and `replication_connected:false`, so it is not evidence of app Realtime use; FastAPI WebSocket remains the current app transport.

Read Auth settings included self-signup enabled, email enabled, email auto-confirm disabled, TOTP enrollment/verification enabled, site URL `http://localhost:3000`, and an empty redirect allowlist. After re-confirming the exact project ref, **only `disable_signup=true` was changed**. The email and auto-confirm settings, current site URL, empty allowlist, and TOTP support were left as reported. No redirect URI or production domain was invented. Production invitations will not complete the intended flow until the user supplies the actual deployed redirect URL and configures the allowlist. MFA enrollment capability is not the same as an enforced AAL2 policy for every user; the application currently enforces AAL2 for its privileged provisioning actions.

After a first failed-and-rolled-back attempt, the three reviewed migrations were successfully applied only to `dycumykhciwzplyiqftz`: `phase2_core_schema_repaired`, `phase2_rls_grants`, and `phase2_1_integrity_receipt_binding`. Read-only verification found 30 public base tables (29 app + Alembic), all 29 app tables RLS-enabled, 12 SELECT policies, 12 `authenticated` SELECT table grants and no `anon` table grants, helper-function execution denied to `anon` and granted to `authenticated`, the expected composite constraints, a `NOT NULL varchar(64)` receipt hash, and `alembic_version=91485b87d171`; telemetry/tenant row counts were zero. A synthetic two-tenant Postgres `authenticated`-role test using a simulated claim passed isolation assertions inside `BEGIN`/`ROLLBACK`; subsequent read found zero fixture rows. This validates policy behavior for that synthetic DB-role context, not a real signed Supabase JWT or PostgREST/API login. No persistent user, production data, service-role secret, or DB credential was added. Reconfirm `dycumykhciwzplyiqftz` immediately before every future remote mutation. Do not use the second project in the account. No new project or region change is proposed.

### Tokyo vs Europe decision

The existing project is already in Tokyo (`ap-northeast-1`). No new project/branch or region change was made. For Istanbul users, a European region may reduce expected network distance, but this report contains no measured ERP/API latency and no legal/data-residency assessment. Before any migration or region decision, measure representative p50/p95 API and MQTT RTT from actual factory networks, validate regional hosting/data-transfer requirements with the owner, and estimate backup/restore and service availability implications. If the existing project is kept, tune connection pooling and test latency from Turkey. Do not create a new project or move data without separate approval.

## 4. Verification results and evidence limits

| Check | Result | What it proves / does not prove |
|---|---|---|
| `.venv/bin/pytest -q` | **21 passed**, 1 deprecation warning | Local unit/integration tests on SQLite and fakes; not cloud, broker, or PLC E2E. |
| `python -m compileall -q backend gateway tests` | Pass | Python syntax/bytecode compilation only. |
| `git diff --check` | Pass at last run | Whitespace/conflict-marker hygiene only; rerun after final docs. |
| Fresh SQLite `alembic upgrade head` | Pass | Initial + RLS no-op-on-SQLite + Phase 2.1 forward migration against an empty test DB. |
| SQLite `alembic check` | Pass: `No new upgrade operations detected` | Current model parity on the migrated SQLite test DB. |
| PostgreSQL dialect `alembic --sql` | Pass | SQL generation, not connection to or execution against PostgreSQL. |
| Supabase project/schema migration | **PASS on target** | Three Supabase migrations applied after exact-ref confirmation; 30 public base tables, `alembic_version=91485b87d171`, 29/29 app tables RLS-enabled, 12 SELECT policies, expected composite constraints. |
| Live RLS policy isolation | **PASS (synthetic DB-role test)** | Transaction inserted two synthetic tenants/users, switched to `authenticated`, set a simulated subject claim, and asserted cross-tenant rows hidden; transaction rolled back and follow-up query confirmed zero fixture rows. Not real signed JWT/PostgREST/API. |
| Supabase Auth settings | **PARTIAL** | Signup disabled after exact ref confirmation; email/TOTP config read. No actual invitation, login, callback, or JWT/JWKS integration. |
| MQTT TLS/ACL/DB E2E | Not done | No broker/credentials/test rig. |
| Windows build/install/service/PLC execution | Not done | No Windows runner/device evidence. |
| Production load, retention, backup/restore | Not done | No capacity, load, or DR evidence. |

Known warning: Starlette test client references deprecated `anyio.abc.BlockingPortal`; it did not fail the suite.

## 5. Deployment and operational cautions

1. Review the full migration diff and inspect live schema/migration state again before applying. The Phase 2.1 migration preflight must be allowed to abort if existing relationships do not match; do not bypass it or manually delete rows.
2. Make and verify a managed backup/restore point before any production schema migration. The Phase 2.1 migration is forward-only; recovery is a reviewed forward fix or restore from a verified backup, not an unreviewed downgrade.
3. Provision `DATABASE_URL`, Supabase server URL/JWT issuer/audience, server-only service role key (only if inviting users), gateway allowlist/credentials, MQTT TLS, and per-gateway ACK secrets through an external secret manager. Never commit values.
4. Choose the actual deployed invitation callback and add only its exact approved URI to Supabase Auth redirect allowlist; currently the allowlist is empty and site URL is localhost.
5. Provision a first platform administrator using a reviewed, audited method before relying on management endpoints. No user/profile/tenant seed was added to the remote project.
6. Confirm TLS certificate verification, private broker credentials, ACLs scoped to exact `v1/{tenant}/{factory}/{gateway}` paths, gateway revocation/rotation, durable spool capacity, disk protection, and gateway restore procedures.
7. Plan telemetry retention/partitioning, backup PITR, audit-log retention, and alarm event archival before production data volume grows. No retention deletion or cleanup job was added.
8. Keep PLC nodes read-only; require site-specific node/tag approval and network segmentation. Never expose PLC endpoints to the internet.

## 6. Remaining work

- Finish and review all phase documentation, secret scan, unit/integration tests, and migration parity.
- Apply reviewed schema revisions only after exact project ref confirmation and appropriate backup/approval; verify PostgreSQL execution, RLS policies/grants, and Alembic revision in the intended project.
- Test real Supabase invited-user lifecycle, email redirect, JWT/JWKS, membership activation, role/factory scopes, and AAL2 enforcement without weakening signature verification.
- Add real broker TLS/auth/topic-ACL E2E, DB/network failure tests, QoS duplicate and retry measurement, and queue durability/recovery measurements.
- Add concurrency coverage for alarm lifecycle, schema/time/rate limits, and measured UI/API/database load performance.
- Provide repeatable Windows build infrastructure, then label source/build/run/installation evidence separately; no actual Windows execution is claimed.
- Reassess Tokyo vs Europe only using measured Turkey-region latency, data residency requirements, and cost/DR analysis; do not create another Supabase project without separate approval.

## 7. Git and delivery status

Phase 2 commit `a62b36f` is pushed. Phase 2.1 commits `d90ae09`, `f703a91`, and `7b9751b` were pushed to `origin/arena/4f3d5417-erp-son` (current HEAD `7b9751b`). At last GitHub check, no PR existed. CI run `47647200841` passed for implementation SHA `7b9751b`, and run `47647250831` passed for documentation-only SHA `c7de719`; later branch commits are documentation-only. No release or application deployment is claimed. The Supabase schema/RLS migrations were applied and verified as described above. Continue only on this feature branch; report actual git/gh/CI outcomes.
