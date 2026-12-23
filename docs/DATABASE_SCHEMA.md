# ERP-SON database schema and Alembic status

**Current verified target:** ERP-SON Supabase project ref `dycumykhciwzplyiqftz` (Tokyo, `ap-northeast-1`). Do not touch another project. This document contains schema metadata only, not credentials.

## Source of truth and revisions

SQLAlchemy models are in `backend/app/models.py`; Alembic revisions under `backend/alembic/versions/` are canonical. Generated SQL under `infrastructure/supabase/migrations/` is a review/deployment snapshot, not a second history to replay after applying Alembic revisions.

- `fbaabff3dbfd` — initial core schema; includes `uq_tags_tenant_id` required for the existing composite `tag_mappings` foreign key.
- `769f6b8ac412` — PostgreSQL-specific RLS and Supabase Data API grants.
- `91485b87d171` — tenant/factory integrity, foreign keys/indexes, telemetry receipt payload hash.
- `bc419ad67e21` - active profile required for authenticated reads (pending deployment).
- `ca7d55e136b2` - evaluate telemetry visibility per factory.
- Last observed remote `alembic_version`: `91485b87d171`.

The initial revision was modified after it had already been pushed. Before deploying this branch to any other environment, inspect its current migration history and schema instead of assuming the initial revision has never run. The latest integrity migration intentionally fails closed on mismatched relationships and is forward-only; do not run an unreviewed downgrade.

## Remote schema inventory (read-only observation)

PostgreSQL server reported `17.12`. `public` contains 29 app tables plus `alembic_version` (30 base tables total):

`alarm_acknowledgements`, `alarm_events`, `alarm_rules`, `audit_logs`, `energy_readings`, `factories`, `factory_access`, `gateway_health`, `gateways`, `machine_latest_values`, `machine_status_history`, `machines`, `maintenance_orders`, `maintenance_records`, `notifications`, `permissions`, `plc_devices`, `production_batches`, `production_lines`, `production_orders`, `profiles`, `role_permissions`, `roles`, `tag_mappings`, `tags`, `telemetry`, `telemetry_ingestion_receipts`, `tenant_memberships`, `tenants`.

Read-only catalog counts at report time: **50 foreign-key constraints**, **73 indexes** in `public`, 29/29 app tables with RLS, 12 policies. `authenticated` had 12 SELECT table grants; `anon` had none. Application tables had no estimated live rows; no persistent test tenants or telemetry were left behind.

Selected types/constraints: UUID IDs; JSON/JSONB payload values; boolean flags; timezone-aware timestamps; SHA-256 digest in `telemetry_ingestion_receipts.payload_hash` as `NOT NULL varchar(64)`. Composite tenant/factory references prevent cross-scope parent links. SQLite and PostgreSQL dialects differ; RLS policy migration is PostgreSQL-specific and becomes a no-op for SQLite.

## Local migration verification

Verified in a disposable SQLite database:
```bash
DATABASE_URL=sqlite:////tmp/erp-son-phase21-check.db .venv/bin/alembic upgrade head
DATABASE_URL=sqlite:////tmp/erp-son-phase21-check.db .venv/bin/alembic check
```
Expected parity output: `No new upgrade operations detected.` This is not a PostgreSQL connection/integration test. PostgreSQL offline SQL generation is likewise not execution.

## Connection roles

Keep a restricted runtime role separate from the migration owner. Do not expose database credentials in `.env.example`, frontend variables, logs, chat, or commits. API direct PostgreSQL sessions do not automatically apply an end-user Supabase JWT/RLS context; backend tenant checks remain mandatory. Actual least-privilege runtime grants and connection-pool sizing have not been verified for a deployed API. In the current Phase 2.2 attempt, `DATABASE_URL` was unset; the read-only SQLAlchemy preflight stopped before connecting. It checks exact project URL/ref, expected host, TLS `verify-full`/CA file, server role/revision/table visibility, and a second pool checkout when configured, but has not been exercised against the live project. No Phase 2.2 write occurred. Choose Direct or Session Pooler only from the project Connect screen; the project metadata host is not proof of the right connection method or reachability.

## Data and retention

At observation time `telemetry`, `telemetry_ingestion_receipts`, and latest snapshot estimated live rows were zero. No partitioning, retention cleanup, backup/restore test, or high-rate aggregation job is in place. Do not add destructive retention until owner approval, backup/restore, and audit/event retention requirements are established.
