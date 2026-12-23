# Supabase deployment artifacts

Alembic revisions under `backend/alembic/versions/` are the canonical schema source. The SQL files in `migrations/` are generated PostgreSQL deployment snapshots, including Alembic's `alembic_version` updates. Do not manually apply snapshots and then replay the same schema revisions. The Supabase migration runner records remote migration history separately from `alembic_version`; both should reflect the deployed head.

Current sequence:

1. `20261205_erp_phase2_core_schema.sql` — initial revision `fbaabff3dbfd`.
2. `20261205_erp_phase2_rls_and_api_grants.sql` — revision `769f6b8ac412`.
3. `20261206_erp_phase2_1_integrity.sql` — revision `91485b87d171`.
4. `20261222_active_profile_rls.sql` - revision `bc419ad67e21`, active profiles required.
5. `20261223_telemetry_factory_scope.sql` - revision `ca7d55e136b2`, set-based telemetry scope.

Generate for review in offline mode (no database connection required):

```bash
DATABASE_URL=postgresql+psycopg://user:placeholder@localhost/db \
  .venv/bin/alembic upgrade fbaabff3dbfd --sql > /tmp/core.sql
DATABASE_URL=postgresql+psycopg://user:placeholder@localhost/db \
  .venv/bin/alembic upgrade fbaabff3dbfd:769f6b8ac412 --sql > /tmp/security.sql
DATABASE_URL=postgresql+psycopg://user:placeholder@localhost/db \
  .venv/bin/alembic upgrade 769f6b8ac412:91485b87d171 --sql > /tmp/phase2_1_integrity.sql
DATABASE_URL=postgresql+psycopg://user:placeholder@localhost/db \
  .venv/bin/alembic upgrade 91485b87d171:bc419ad67e21 --sql > /tmp/active_profile_rls.sql
DATABASE_URL=postgresql+psycopg://user:placeholder@localhost/db \
  .venv/bin/alembic upgrade bc419ad67e21:head --sql > /tmp/telemetry_factory_scope.sql
```

The committed snapshots omit the outer `BEGIN`/`COMMIT` wrappers because the Supabase migration runner owns the transaction. The Phase 2.1 migration performs a data preflight and aborts on inconsistent tenant/factory references; it does not delete or repair rows. Old receipt hashes are marked unverified (all-zero sentinel) and cannot be ACKed as exact duplicate payloads. The migration is forward-only.

Secrets and DB credentials must be injected out of band and never stored here. Before each remote mutation, re-confirm project ref `dycumykhciwzplyiqftz`; never run these snapshots against another project. Current project metadata was read, Auth signup was disabled, and all three schema snapshots were applied to verified ref `dycumykhciwzplyiqftz` through the Supabase migration runner. Remote migration names are `phase2_core_schema_repaired`, `phase2_rls_grants`, and `phase2_1_integrity_receipt_binding`; `alembic_version` is `91485b87d171`.
