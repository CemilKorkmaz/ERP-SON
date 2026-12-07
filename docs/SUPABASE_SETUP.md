# Supabase setup — Phase 2.2 required local credentials and current state

## Authorized project only

Target project ref is `dycumykhciwzplyiqftz`. Before every remote mutation re-list projects and verify this exact ref. Phase 2.1 migrations were already applied at Alembic `91485b87d171`; do not rerun them. No Phase 2.2 DB fixture/telemetry write was made.

## Auth URL update

After confirming the exact project ref, the Auth update tool returned success for:
- Site URL `http://localhost:5173`.
- Redirect allowlist exactly `http://localhost:5173` and `http://localhost:5173/reset-password`.
- Signup remained disabled; email remained enabled and auto-confirm disabled.

Frontend source confirms recovery callback `/reset-password`; invitation env example uses local root. A subsequent connector readback failed with 502. The update response also represented some optional settings as null; verify Auth → URL Configuration and Auth settings in Dashboard before use. No further Auth mutation was made.

## Local configuration — never commit

Copy `.env.cloud.example` to `.env.cloud.local`. Keep `DATABASE_URL` for a restricted runtime role separate from `ERPSON_FIXTURE_DATABASE_URL` for one-time fixtures. Use the project Database → Connect panel for the exact Direct or Session Pooler hostname/user, and a verified CA bundle. Require `sslmode=verify-full`; never disable certificate validation or paste secret DSNs into chat.

`backend/scripts/cloud_preflight.py` checks the exact project ref/URL, expected host, TLS CA, PostgreSQL, current role/superuser, 29 model tables and Alembic revision without writing. Its only attempted run stopped before connection because `DATABASE_URL` was unset.

The fixture seeder needs `ERPSON_ALLOW_FIXTURE_WRITES=YES`, `ERPSON_FIXTURE_DB_ROLE`, exact project values, a separate fixture DSN and test Gateway token. The Auth helper prefers server-only `SUPABASE_SECRET_KEY` (`sb_secret_...`) and retains `SUPABASE_SERVICE_ROLE_KEY` only as a legacy fallback; it also needs five unique local test passwords. It creates `email_confirm=true` synthetic accounts and does not send invitation email. Neither was run.

## Connector incident

After the successful Auth update, `get_auth_config` returned 502 at the Supabase management API URL for this project, and a later `list_projects` call also returned 502. Do not infer the update failed; the update action itself returned success. Do not infer the config is fully verified; inspect Dashboard/read connector when available. No SQL was used to alter `auth.*`.

## Local Session Pooler setup wizard (2026-12-05)

A read-only project query found no `erp_runtime` or `erp_fixture` roles. All 29 application tables have RLS enabled; the existing 12 policies target `authenticated`. `setup-cloud.sh` (macOS) / `setup-cloud.ps1` (Windows) launch `backend/scripts/setup_cloud.py`. The wizard accepts the exact Session Pooler values and CA locally, prompts passwords without echo, creates only these two non-superuser/NOBYPASSRLS roles, applies table grants and role-specific RLS policies, writes a private ignored `.env.cloud.local`, then runs read-only preflight automatically. The trusted runtime service policy is broad across application tables, so FastAPI's verified JWT tenant/factory checks remain mandatory and the runtime DSN must never reach the browser. Fixture DML is scoped to the two fixed Phase 2.2 tenants and seed tables; there is no fixture delete permission. The wizard was not run here and no DB changes occurred. See `CLOUD_SETUP_REPORT_TR.md` for design and exact commands.

## Live integration still required

Run real FastAPI SQLAlchemy preflight using the restricted runtime DSN; read-only project-backed API access; actual Auth Admin test users/login/JWKS/JWT; tenant isolation with real tokens; then HTTP gateway telemetry. Connector SQL metadata is not a substitute for a Python runtime DB transaction.
