# Supabase setup and current ERP-SON integration status

## Scope and safety

The only authorized target is Supabase project `ERP-SON`, ref `dycumykhciwzplyiqftz`, region `ap-northeast-1`. Every remote write requires a fresh project-list/ref confirmation. No other project, region change, paid upgrade, project creation, destructive migration, or user/data deletion is authorized. Never paste database password, service-role secret, publishable key or access token into repository/chat.

## Current remote state (latest read-only check)

- Project `ACTIVE_HEALTHY`, PostgreSQL `17.12`, region `ap-northeast-1`.
- Applied migrations: `phase2_core_schema_repaired`, `phase2_rls_grants`, `phase2_1_integrity_receipt_binding`; Alembic head `91485b87d171`.
- 29 app tables, 50 FKs, 73 indexes, all 29 app tables RLS-enabled, 12 SELECT policies; 12 authenticated SELECT grants, no anon table grants.
- Signup disabled (`disable_signup=true`), email auth enabled, auto-confirm disabled, TOTP enroll/verify enabled. No Auth test user or tenant was created. No production callback configured.
- Existing site URL `http://localhost:3000`; URI allowlist is empty. Repository Vite dev origin is `http://localhost:5173`; reset callback path in `frontend/src/LoginScreen.tsx` is `/reset-password`. Do not assume either is allowlisted. Production redirect must be supplied/approved by the project owner and added exactly.
- Realtime top-level health is healthy, but health metadata reports `db_connected=false`, `replication_connected=false`. ERP-SON currently uses FastAPI WebSocket; no Realtime subscription was tested or needed.
- Storage service health does not imply buckets/policies or file workflows are configured; Storage is not being used.

## Application code and credentials

Frontend accepts only public `VITE_SUPABASE_URL` and `VITE_SUPABASE_PUBLISHABLE_KEY`. Backend cloud config uses `SUPABASE_URL` or `SUPABASE_JWT_ISSUER`, `SUPABASE_JWT_AUDIENCE`, a server-side DB URL, and a server-only Supabase service-role key only for admin invitation calls. Do not put privileged secrets in `VITE_*` variables or browser bundles. Use an approved secret manager.

The repository includes invite/accept, membership provisioning, JWT/JWKS validation and cloud AAL2 guards, but these flows have not been exercised against real Auth. No user was invited. No real token/signing algorithm was verified. Frontend login/reset/MFA screens are not proof of a working live authentication flow.

## Migration procedure for a future reviewed rollout

Alembic is canonical; review the exact revision and current target state before any mutation. Use a disposable PostgreSQL environment first, perform a verified backup/restore plan, confirm exact project ref immediately before the remote change, and compare migration history/schema. Use a migration-only role for deployment and a least-privilege runtime role for API. No DSN is included in this document.

```text
# Supply DATABASE_URL securely in the terminal/secret manager; do not save it to Git.
.venv/bin/alembic current
.venv/bin/alembic upgrade head
.venv/bin/alembic current
```

Do not rerun the connector-applied SQL snapshots as a second schema deployment. Do not alter Supabase-managed `auth`, `storage`, or `realtime` schemas. This repository's current remote schema is already at head; the commands above are generic future-deployment guidance, not an instruction to mutate the current project again.

## Integration tests still needed

1. Confirm exact callback URL and e-mail sender configuration with owner; do not add wildcards or invented production origins.
2. Create a temporary invite using an authorized admin and confirm invite/accept, email password set, sign-in, reset, token refresh, and sign-out.
3. Test real project JWKS with valid, wrong issuer/audience, altered signature, expired, rotated key, and foreign-project tokens. Never disable signature checking.
4. Enroll/verify TOTP and prove AAL2 enforcement server-side for privileged routes.
5. Validate real PostgREST `authenticated` and `anon` roles plus backend tenant checks with two synthetic users/tenants. Confirm no self-admin escalation and membership revocation takes effect.
6. Clean up only with explicit owner-approved test-data retention/deletion plan; no destructive remote cleanup has been performed.
