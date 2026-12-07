# ERP-SON AI / engineering handoff — Phase 2.2

## 2026-12-05 CI role/E2E continuation (latest)

PR review follow-up: fixed the missing `target_tables(policy_map)` helper and removed the role-map overwrite; the selected runtime or cleanup policy map now flows consistently into its grants and policies. Admin SQLAlchemy `postgresql+psycopg` URLs are converted to libpq conninfo before `psycopg.connect`. Added a disposable PostgreSQL CI E2E that separately creates runtime and cleanup roles, validates exact policy/grant scopes, performs actual SCRAM password login, and proves the Phase 2.2 Mac telemetry row remains invisible/undeletable. On the latest revision, this test passed inside the push and PR PostgreSQL 17 CI jobs on commit `50d3050da813b6b19f99d766643a599031d18f57` (runs `47825273951`, `47825283721`). No Supabase write was made. `ERPSON_CLOUD_TEST_ENABLED` must be a repository-level Actions Variable because the cloud job gate reads it in `jobs.cloud-integration.if`; environment-level vars are unavailable at job-level `if` evaluation. The Turkish setup guide now explains this.

This section supersedes older cloud-CI setup descriptions below where they refer to `erp_runtime` as the CI identity or imply that a CI cleanup identity may cover the Phase 2.2 Mac fixture. Current branch: `arena/4f3d5417-erp-son`, branched from `b6b87cc`/`main`. PR #2 to `main` remains open and unmerged. The existing `cloud-integration.yml` is manual `workflow_dispatch`; the PR adds an optional OPC UA → Gateway → runner-temp SQLite → FastAPI → Supabase smoke, strict `erp_cloud_ci_runtime` effective-grant/RLS checks, and a cleanup identity fixed exclusively to `phase231-ci-*` synthetic rows. The CI cleanup role explicitly rejects the Phase 2.2 Mac fixture. `alembic_version` SELECT is granted only to CI runtime for the read-only revision preflight. Fixed-policy checks compare normalized full expressions (not just string markers).

PR review uncovered and fixed the missing `target_tables(policy_map)` helper, a role-policy map overwrite, and direct use of a SQLAlchemy `postgresql+psycopg` URL with psycopg. The admin URL now converts to libpq conninfo. A new PostgreSQL 17 CI E2E separately provisions runtime and cleanup roles in a disposable database, verifies grants/RLS and SCRAM login, and confirms Mac fixture telemetry remains invisible/undeletable. This test passed for commit `50d3050` in push and PR CI runs `47825273951` / `47825283721`. No Supabase credentials were used and no Supabase-side connection, DDL, fixture seed, dispatch, or live Gateway E2E occurred. Temporary CI database roles/tables were created and discarded only within the disposable PostgreSQL service.

Owner actions remain deferred: prepare secrets locally, apply only the runtime role for the first read-only preflight, upload only the runtime Secret, then separately approve cleanup-role creation, CI fixture seed, cleanup Secret upload, and any cloud E2E/benchmark. Supabase/GitHub Environment configuration remains unverified; Phase 2.3.1 is not accepted.

Latest local checks: full pytest **58 passed, 10 skipped, 1 Starlette/AnyIO deprecation warning**; changed Python files compile; shell launcher and workflow YAML/inline shell parse; `git diff --check` passes. No live OPC UA → Supabase run exists. Prior archive `ERP-SON-cloud-integration-review-663ecc7.zip` remains untracked and must not be overwritten/committed accidentally. Do not merge PR #2 without owner approval.

## 2026-12-05 GitHub Actions cloud-test automation update

On active branch `arena/4f3d5417-erp-son`, a new manual-only `.github/workflows/cloud-integration.yml` is being added. It separates a no-secret disposable-PostgreSQL/local regression job from a protected Supabase job, uses only `erp_runtime` for the API and a dedicated tightly scoped cleanup login for the optional CI fixture benchmark, and does not request Supabase Secret Key/service_role/admin credentials. Auth/JWT tenant scope and Chromium ERP-screen smoke are optional manual inputs; 600-second cloud HTTP load is a separate explicit checkbox. JSON/Markdown artifacts are allowlisted/redacted. Existing push/PR CI receives no cloud secrets.

A one-time owner-run `backend/scripts/seed_phase231_ci_fixture.py` provisions a dedicated CI factory/gateway/machines under the existing synthetic tenant only; it refuses to overwrite credentials or existing mismatched fixture rows. It is separate from the Mac Phase 2.2 gateway/config/SQLite. Benchmark cleanup checks effective grants, RLS, owner/BYPASSRLS/membership and fixed IDs before sending writes. No secret, `.env.cloud.local`, CA, user gateway config, SQLite, Supabase connector, or remote write was accessed/run in this implementation turn.

Current verification: local `pytest -q` **47 passed, 9 skipped, 1 warning**; Python compile, YAML parse, shell syntax, Node syntax, `git diff --check`, and frontend build passed. These checks did not connect to Supabase; PostgreSQL-only tests skip locally. GitHub environment listing returned no configured environments; secrets/variables listing API returned HTTP 403, so values/names are not independently inspectable here. Create `supabase-integration-test`, configure required reviewers/branch rules and variables/secrets per `docs/CLOUD_INTEGRATION_GITHUB_ACTIONS.md`, then merge the workflow to default branch for reliable UI dispatch. Do not trigger cloud run until the owner completes those steps. Phase 2.3.1 remains **not accepted** until the real benchmark and endpoint goals are verified.

## Phase 2.3.1 continuation update

Current phase remains **not accepted**. Latest exact-SHA CI on `c9b99cc31352503dc848a62c2f1b4bd316850a99` passed PostgreSQL 17 tests and frontend build (run `47809553529`); manual 10-minute PG load CI (run `47806038466` on the same backend code) passed. Actual profiles, including SQL 25/50/100, synthetic per-statement delays, 3500 backlog drain and 10-minute API/PG load, are recorded in `docs/PHASE2_3_1_TECHNICAL_REPORT.md`.

Measured caveat: CI normal-load API ACK p95 was 13.05 ms only inside FastAPI TestClient + disposable PostgreSQL; it is not Gateway-to-screen latency, not Supabase/Tokyo RTT, and does not validate ≤5 s real live p95. The concurrent backlog CI drain was 3500 history in 2.552 s with three live ACKs and exact ID integrity; no actual gateway OPC-UA or browser was part of it. CI batch SQL calls were 227/450/900 (former lookup pattern) vs 9 (bulk) for 25/50/100. Driver calls are not network round-trips.

Latest local test evidence before the new standalone Mac script: 44 passed, 9 skipped (PG-only tests skipped locally); local PostgreSQL/Docker binaries are absent. A one-command Mac tool is now added: `scripts/run_phase231_mac_benchmark.sh` + `scripts/phase231_mac_benchmark.py`. It is not executed here. It requires existing synthetic Phase 2.2 fixture, `.env.cloud.local`, CA, DB cleanup role, and local API readiness; it refuses non-test tenant identity, opens no Gateway SQLite file, preflights the narrow cleanup/snapshot-compensation privileges before writes, and performs exact-ID cleanup. Verify its first Mac execution report and cleanup before claiming cloud acceptance. No secrets/local user files were accessed in this workspace.

Checkpoint commits already pushed; after documentation/script updates, verify the final branch SHA and CI again. Preserve real user credentials/config/queue and do not restart/reseed the Supabase setup. See the Phase 2.3.1 technical report for measured and unmeasured gates.

## Phase 2.3.1 handoff update — 2026-12-05 UTC

Current branch is `arena/4f3d5417-erp-son`; Phase 2.3.1 is still unaccepted and uncommitted. See `docs/PHASE2_3_1_TECHNICAL_REPORT.md` for the source-of-truth test matrix. Latest local verification: `pytest -q` = 43 passed, 4 skipped, 1 warning; Python compile/config JSON/diff checks pass; frontend production build passes with a large-chunk warning. PostgreSQL opt-in tests skipped locally and CI has no result yet. No live Supabase test, 10-minute load, 3500-message drain, p50/p95 acceptance run or exact-SHA CI proof exists. Do not claim completion.

Implementation in progress: backend batch persistence and measurement, gateway separate lane workers/lease-based ACK and metrics, frontend websocket event merging/history throttle and alarm/health refresh cadence. Preserve `.env.cloud.local`, CA, user gateway config and SQLite backlog; none were read or changed. No cloud writes were made. Continue first with isolated PostgreSQL verification; the optional cloud benchmark now has scoped cleanup but still requires the owner's explicit authorization and review of its prerequisites before running.

**Branch:** `arena/4f3d5417-erp-son` only. Session Pooler wizard/Secret Key commit `d6048f7822f0e9a38d498b6cf31deac2e3463db5` was pushed and passed exact-SHA CI run `47764599258`. No remote DB mutation was performed.

## Hard constraints

Use only Supabase ref `dycumykhciwzplyiqftz`, re-confirm before every remote mutation. Keep signup off; no new paid service/project/region/delete/destructive migration. Never commit/chat credentials. Alembic canonical; do not alter Supabase-managed schemas; direct backend PostgreSQL is not user RLS. PLC read-only only.

## Phase 2.2 actual result so far

- Supabase Auth update was performed after ref listing; tool returned success with Site URL `http://localhost:5173`, exact redirect URIs root and `/reset-password`, signup disabled. Follow-up Auth config read and project list returned connector API 502, so current state is not independently read back. Update response showed some optional fields as null; inspect Dashboard before trusting settings.
- Runtime preflight was attempted with exact ref and URL; it exited before connecting because `DATABASE_URL` is unset. Every relevant cloud env var is unset; no `.env.cloud.local` present. No Auth user, fixture, DB transaction or telemetry row created.
- New code includes `backend/scripts/setup_cloud.py`, local env loader, cross-platform `setup-cloud` wrappers, role/RLS setup and automatic preflight, plus `backend/app/supabase_keys.py` preferring new `SUPABASE_SECRET_KEY` and retaining legacy fallback. These are preparations only; wizard and remote role DDL were not run.
- Supabase read-only queries now confirm roles `erp_runtime` and `erp_fixture` are absent; RLS enabled on 29 app tables with 12 existing `authenticated` policies. No remote mutation was made.
- New scripts are local-tested, not cloud-run. Exact details in `docs/PHASE2_2_TECHNICAL_REPORT.md`.

## Validation completed; delivery remains

- Full pytest **31 passed, 1 skipped** (the cloud DB test is explicitly opt-in); compileall passed; frontend TypeScript/Vite build passed with 576.51 kB JS chunk warning; `git diff --check` passed. No cloud DB connection was attempted because `DATABASE_URL` is unset.
- `.env.cloud.local` and generated Gateway config are ignored by Git. The expected DB host is intentionally blank in the template; copy the exact host/method from project Connect.

## Required continuation

1. Setup wizard code is pushed and its exact-SHA CI passed; these report updates are documentation-only and should be pushed to this branch with the same exact-SHA check.
2. Before running role DDL, re-list projects and confirm the exact ref. On the owner's machine run `bash setup-cloud.sh` (macOS) or `./setup-cloud.ps1` (Windows). Enter exact Session Pooler details and CA locally; the wizard creates `.env.cloud.local` and runs read-only preflight automatically. Do not paste credentials into chat.
3. Review/acknowledge that `erp_runtime` is a trusted backend policy and not per-user RLS. Never give its DSN to frontend; retain backend tenant enforcement.
4. Verify Auth URL config in Dashboard because prior management connector readback got 502. New Secret Key is preferred in backend, old service_role is fallback only. Connector key metadata response included a legacy key value; assess rotation/revocation privately.
5. Only after preflight passes, continue fixtures/Auth tests and HTTP OPC UA→Gateway→SQLite→FastAPI→Supabase→UI. Trace three messages/≥100 IDs; only then MQTT TLS/ACL/ACK/outage tests.

No real JWT, login, HTTP cloud telemetry, MQTT, offline, Windows or PLC result exists yet. Do not claim Phase 2.2 complete.

## Phase 2.3 handoff (2026-12-05)

- Implemented and locally tested batch ingestion, additive gateway SQLite queue migration, batch HTTP drain with per-message post-commit ACK, live/history fairness, backoff/jitter and retained dead-letter/requeue, liveness/readiness, sequence-grant repair helper, benchmark script, and machine-consistent trend selector. Full details: `docs/PHASE2_3_TECHNICAL_REPORT.md`.
- Exact local validation: 39 passed, 1 skipped; frontend build passed with existing large-chunk warning. No live Supabase, PLC, 10-minute load, Windows/macOS, or MQTT broker run. Do not represent local test output as cloud performance.
- User-observed but not agent-reproduced: 51 messages net drained in 402s (2356→2305; ~7.6/min), dashboard age 46m16s; user manually granted sequence USAGE to restore inserts.
- Upgrade instructions must preserve `.env.cloud.local`, CA, `gateway/config.phase22-cloud.json` (if present), and existing SQLite file. No secrets should enter Git/chat. Sequence repair is opt-in and narrowly scoped.
- Next: run tests/build, inspect diff and ignored config paths, commit/push only current branch `arena/4f3d5417-erp-son`; read exact SHA CI. Then operator validates against existing Supabase and PLC without changing tenant/project or deleting queue data.
