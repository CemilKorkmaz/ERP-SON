# ERP-SON AI / engineering handoff — Phase 2.2

**Branch:** `arena/4f3d5417-erp-son` only. Implementation `ad2d305` passed exact-SHA CI run `47650814286`; documentation-only follow-up `81398a6c87738efb5c5d15450f2af61595b40b42` passed CI run `47650906619`. This status update changes documentation only; check its push-triggered CI in Actions.

## Hard constraints

Use only Supabase ref `dycumykhciwzplyiqftz`, re-confirm before every remote mutation. Keep signup off; no new paid service/project/region/delete/destructive migration. Never commit/chat credentials. Alembic canonical; do not alter Supabase-managed schemas; direct backend PostgreSQL is not user RLS. PLC read-only only.

## Phase 2.2 actual result so far

- Supabase Auth update was performed after ref listing; tool returned success with Site URL `http://localhost:5173`, exact redirect URIs root and `/reset-password`, signup disabled. Follow-up Auth config read and project list returned connector API 502, so current state is not independently read back. Update response showed some optional fields as null; inspect Dashboard before trusting settings.
- Runtime preflight was attempted with exact ref and URL; it exited before connecting because `DATABASE_URL` is unset. Every relevant cloud env var is unset; no `.env.cloud.local` present. No Auth user, fixture, DB transaction or telemetry row created.
- New code: `backend/scripts/cloud_preflight.py`, `seed_phase22_fixtures.py`, `provision_phase22_auth_users.py`, `scripts/cloud_demo.py`, cloud demo wrappers, `.env.cloud.example`, manual DB preflight workflow, fixture/safety tests, and frontend/gateway cloud fail-closed changes.
- New scripts are local-tested, not cloud-run. Exact details in `docs/PHASE2_2_TECHNICAL_REPORT.md`.

## Validation completed; delivery remains

- Full pytest **28 passed, 1 skipped** (the cloud DB test is explicitly opt-in); compileall passed; frontend TypeScript/Vite build passed with 576.51 kB JS chunk warning; `git diff --check` passed. No cloud DB connection was attempted because `DATABASE_URL` is unset.
- `.env.cloud.local` and generated Gateway config are ignored by Git. The expected DB host is intentionally blank in the template; copy the exact host/method from project Connect.

## Required continuation

1. Implementation and the first documentation-only follow-up were pushed and their exact-SHA CI runs passed. This handoff status update is also documentation-only; verify the resulting head SHA's CI in Actions.
2. Owner configures secure ignored `.env.cloud.local`: exact DB host/username from Supabase Connect, TLS CA/verify-full runtime DSN, separate fixture DSN/role, service-role and unique test passwords. Never request values in chat.
3. Reconfirm ref after connector recovery; read Auth config and inspect optional-null fields.
4. Run read-only DB preflight then fixtures/Auth scripts. If blocked by grants, revise role design rather than bypassing security.
5. Complete HTTP OPC UA→Gateway→SQLite→FastAPI→Supabase→UI and trace three messages/≥100 IDs; only then MQTT TLS/ACL/ACK/outage tests.

No real JWT, login, HTTP cloud telemetry, MQTT, offline, Windows or PLC result exists yet. Do not claim Phase 2.2 complete.
