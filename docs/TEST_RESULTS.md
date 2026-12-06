# Phase 2.2 test results

**Date:** 2026-12-05 UTC. Cloud tests are opt-in and are not allowed to touch Supabase in ordinary pytest.

## Phase 2.2 checks run

| Test | Command / environment | Result | Scope |
|---|---|---|---|
| Fixture script idempotency | `pytest -q tests/test_phase22_fixtures.py` on disposable SQLite | PASS; deterministic fixture inserts once, second run creates 0 new rows | No remote rows; local test only |
| Cloud safety guards | `pytest -q tests/test_phase22_cloud_safety.py` | PASS for exact-project guard, no cloud preflight without opt-in, no service role for Auth Admin, cloud Gateway refuses demo token | No live calls |
| Cloud PostgreSQL preflight | invoked with exact project ref/URL but no `DATABASE_URL` | BLOCKED before connection: `DATABASE_URL is unset...` (exit 2) | No DB connection was attempted |
| Live Auth user provisioning | Not run | BLOCKED: service-role key absent; Supabase connector exposes no user Admin create API | No account created |
| Auth config write | Supabase connector after re-listing exact project | Update response success for local Site URL and exact allowlist; follow-up read 502 | Config write reported by API, no independent readback |
| Real HTTP telemetry | Not run | No DSN/fixtures/user; no local services started | No remote telemetry/receipt/snapshot |
| MQTT/offline/Windows | Not run | No real broker/outage/device | No counts or E2E claim |

## Final local regression/build checkpoint in this work session

- `source .venv/bin/activate && pytest -q` → **27 passed, 1 skipped** in 4.58s. The skipped test is the explicitly opt-in remote SQLAlchemy preflight; no DB credentials were present. One Starlette/AnyIO deprecation warning.
- `python -m compileall -q backend gateway scripts tests` → passed.
- `(cd frontend && npm run build)` → TypeScript + Vite build passed. Bundle: 576.51 kB minified JS, 165.56 kB gzip; Vite warns the chunk is above 500 kB.
- `git diff --check` → passed.
- `.env.cloud.local` and generated cloud Gateway config both confirmed ignored by Git.
- GitHub CI run `47650814286` passed on implementation commit `ad2d3052ea736451b500acc581582252ae5f0967`: Python dependency install, pytest, frontend `npm ci`, and production build all passed. Documentation-only follow-up `81398a6c87738efb5c5d15450f2af61595b40b42` also passed CI run `47650906619`; no application source changed in that commit.

These local checks do not prove Supabase connectivity, Auth, MQTT, Windows, or cloud E2E. The preflight remains blocked before connection because the runtime DSN is absent.

Cloud preflight test is in `tests/integration/test_supabase_runtime_preflight.py`, marked `cloud_db` and module-skipped unless `ERPSON_CLOUD_TEST_ENABLE=1`. Manual CI workflow is `.github/workflows/phase22-cloud-preflight.yml`; it stays skipped until explicitly enabled and secret-managed DSN/host are configured.
