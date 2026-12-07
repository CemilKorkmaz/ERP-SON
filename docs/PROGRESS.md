# ERP-SON Phase 2.2 progress

## Phase 2.3.1 status — 2026-12-05 UTC

Phase 2.3.1 remains in progress and is **not accepted**. The new manual-only Supabase integration workflow, optional real Auth/JWT tenant-isolation smoke, optional Chromium ERP-screen smoke, sanitized report generator, and CI-only fixture setup are implemented on the active branch. Local latest: 47 passed, 9 skipped, 1 warning; frontend build passes with >500 kB warning; workflow YAML/scripts parse and compile. Cloud implementation PostgreSQL 17 CI and frontend build passed at SHA `623491892e9a3f0c1b2199b221de2658a727cf78` (run `47814368144`); subsequent documentation-only CI also passed at `3f64a263d9322767d1eba4dd2abb921cf9f334ee` (run `47814819006`). Manual 10-minute PostgreSQL load passed at backend-equivalent SHA `22a2484698bd7f6eaa6ca607ae2bbe54760f159a` (run `47806038466`). These are isolated API/PG results, not real Supabase/Gateway-to-screen acceptance. New cloud workflow has not run; GitHub environment/reviewer/rules/secret availability is unverified (GitHub API returned 403). Supabase catalog was read-only checked: expected project healthy, schema head `91485b87d171`, `erp_fixture`/`erp_runtime` roles exist and are non-BYPASSRLS; seed target tables have RLS and current fixture policy; dedicated `erp_cloud_ci_cleanup` does not yet exist. Connector session used `postgres` with BYPASSRLS, so runtime role TLS connectivity and cleanup role grants are not verified. Owner must review/perform additive fixture seed, configure protected `supabase-integration-test` and cleanup credentials per `docs/CLOUD_INTEGRATION_GITHUB_ACTIONS.md`, and explicitly approve a run. No Supabase SQL writes or local user-file mutation occurred. The 5-second live UI p95 remains unverified.

**Date:** 2026-12-05 UTC. **Branch:** `arena/4f3d5417-erp-son`.

## Actual outcome

Phase 2.2 cloud telemetry is **not yet working**. The local SQLAlchemy preflight was invoked after exact project URL/ref checks but stopped before any network connection because `DATABASE_URL` was unset. No Auth users, synthetic fixture rows, telemetry rows or live API sessions were created.

## New implementation prepared

- Read-only TLS/project/role/revision preflight for a true PostgreSQL SQLAlchemy DSN.
- Explicitly gated/idempotent synthetic tenant/factory/gateway/PLC/machine/tag/mapping seed script using a separate fixture DSN; no delete behavior.
- Synthetic Auth Admin account provisioner with confirmed test users, membership/profile linking and local-only passwords; not run because service-role key absent.
- Foreground cloud demo supervisor plus Windows/macOS start/stop wrappers; preflight before start, only owner child processes stopped, restricted env passed per process.
- Cloud UI does not show hardcoded demo machines when API returns empty; cloud HTTP gateway no longer silently falls back to demo token outside local/demo/test.
- Manual `workflow_dispatch` DB preflight, only if repository variable and environment secrets are intentionally configured.

## Supabase

On 2026-12-05, read-only connector checks confirmed the exact ERP-SON project and returned no `erp_runtime` or `erp_fixture` roles. Catalog inspection showed RLS enabled on all 29 app tables, 12 existing `authenticated` policies, and no forced RLS. No role/GRANT/policy DDL was executed.

Prepared cross-platform `setup-cloud.sh` / `setup-cloud.ps1` and `backend/scripts/setup_cloud.py`: private interactive password/API-key prompts, TLS-verified Session Pooler, restricted roles and explicit RLS policies, private ignored `.env.cloud.local`, automatic read-only preflight. Role design applies broad app-table service policy only to secret server-side `erp_runtime` (FastAPI tenant checks remain the user isolation boundary); `erp_fixture` write policy is restricted to the fixed synthetic fixture tables/tenants.

Supabase key inventory shows a new Secret API Key type exists. App code now prefers `SUPABASE_SECRET_KEY` with legacy `SUPABASE_SERVICE_ROLE_KEY` fallback, server-only. Connector output included legacy key material; it was not copied to repo or used. See `docs/CLOUD_SETUP_REPORT_TR.md`.

Before Auth write, project list confirmed exact ERP-SON ref `dycumykhciwzplyiqftz`. Auth update tool returned success changing Site URL to `http://localhost:5173` and allowlist to exact root and `/reset-password`; signup remained disabled in response. The subsequent Auth read returned 502, and project listing later returned 502; no post-write readback or further remote operation. The Auth update response exposed optional metadata fields as null that had non-null values previously, so owner should verify Auth configuration in Dashboard before use.

Earlier known DB state: PostgreSQL 17.12, migration head `91485b87d171`, 29 app tables/RLS, empty telemetry. No migration was rerun.

## Tests and environment

Current local suite: `pytest -q` → 31 passed, 1 cloud DB test skipped by explicit opt-in; compileall and `git diff --check` passed; frontend TypeScript/Vite build passed with 576.51 kB minified JS chunk warning. Preflight exact blocker: `DATABASE_URL is unset; set the runtime-role DSN securely in the current shell/secret manager.` No Docker, psql, Mosquitto or MQTT CLI. Supabase Auth Admin credentials not available. No MQTT, offline or Windows test.

## Status classifications

Coded/tested locally: safe preflight guards, fixture idempotency, no cloud fake fallback, no demo gateway token in cloud mode, process supervisor wrappers. Configured but not read-back: local Auth URLs. Not verified: actual Supabase DB connection/write, Auth login/JWT/JWKS, HTTP telemetry, dashboard session, real tenant/PostgREST, MQTT, ACK, offline, alarm PG, Windows and PLC.

Next gate: securely configure exact runtime/fixture connection and Auth admin test secret locally, re-check current project/ref/config, execute guarded scripts, then run HTTP E2E before any MQTT work. See `docs/PHASE2_2_TECHNICAL_REPORT.md`.

## Phase 2.3 progress update

Backend batch path and gateway durability/performance changes are implemented; local regression status is **39 passed, 1 skipped**, and the frontend build passed. The code includes batched SQL inserts/one commit for new messages, per-message statuses, sequence repair, bounded concurrent batch delivery, fair live/history service, persistent retry/error queue, and trend selection/data-age fixes. Full report: `docs/PHASE2_3_TECHNICAL_REPORT.md`.

Remote testing is still pending. No real Supabase/PLC/10-minute test was run. Earlier operator measurements (2356→2305 queue in 402s and 46m16s data age) remain user-reported only. The old gateway queue is preserved by additive in-place schema changes; retain the current SQLite file and configuration during upgrade.
