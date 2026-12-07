# Phase 2.2 test results

## Phase 2.3.1 latest verification — 2026-12-05 UTC

| Check | Result | Limits |
|---|---|---|
| `./.venv/bin/python -m pytest -q` | **43 passed, 4 skipped, 1 warning** | PostgreSQL opt-in integration tests skipped; no PG URL/service locally. |
| Gateway/API/MQTT focused suite | **19 passed** | Includes latest unique lane lease-owner edits. |
| Python `py_compile`, gateway example JSON, `git diff --check` | PASS | Ran after recent gateway changes. |
| `frontend/npm run build` | PASS | Vite warns generated JS chunk is >500 kB. |
| PostgreSQL 17 CI suite | NOT YET VERIFIED | Workflow now declares disposable PostgreSQL service; no CI run/result yet. |
| Artificial 50/150/250 ms PG benchmark | NOT RUN | Must remain labelled synthetic delay, not real geographic RTT. |
| 10-minute/3500 backlog/live p95/ID integrity benchmark | NOT RUN | No acceptance claim. |
| Real Supabase writes | NOT RUN | No project writes or secret-file access. Benchmark script lacks cleanup. |

Latest lease ownership change is included in the full test result. See `docs/PHASE2_3_1_TECHNICAL_REPORT.md` for implementation and unverified gates.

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

- `source .venv/bin/activate && pytest -q` → **31 passed, 1 skipped** in 4.20s. The skipped test is the explicitly opt-in remote SQLAlchemy preflight; no DB credentials were present. One Starlette/AnyIO deprecation warning.
- `python -m compileall -q backend gateway scripts tests` → passed.
- `(cd frontend && npm run build)` → TypeScript + Vite build passed. Bundle: 576.51 kB minified JS, 165.56 kB gzip; Vite warns the chunk is above 500 kB.
- `git diff --check` → passed.
- `.env.cloud.local` and generated cloud Gateway config both confirmed ignored by Git.
- Setup wizard/Secret Key code commit `d6048f7822f0e9a38d498b6cf31deac2e3463db5` passed exact-SHA CI run `47764599258` (Python install, pytest, npm ci, frontend build). CI does not run remote Supabase DDL or connect to the database.

These local checks do not prove Supabase connectivity, Auth, MQTT, Windows, or cloud E2E. The preflight remains blocked before connection because the runtime DSN is absent.

Cloud preflight test is in `tests/integration/test_supabase_runtime_preflight.py`, marked `cloud_db` and module-skipped unless `ERPSON_CLOUD_TEST_ENABLE=1`. Manual CI workflow is `.github/workflows/phase22-cloud-preflight.yml`; it stays skipped until explicitly enabled and secret-managed DSN/host are configured.

## Phase 2.3 local test results (2026-12-05 UTC)

- `./.venv/bin/python -m pytest -q` → **39 passed, 1 skipped** in 5.17s. Skip is opt-in remote cloud preflight; one Starlette/AnyIO deprecation warning.
- New `tests/test_phase23_batch_gateway.py` exercises: per-message inserted/duplicate/conflict results, gateway identity constraints, legacy single endpoint, old timestamp snapshot protection, lossless legacy SQLite schema upgrade, retained error queue and requeue.
- `npm run build` → TypeScript/Vite passed; 577.73 kB minified JS chunk warning remains.
- `python -m json.tool gateway/config.example.json` and `py_compile` on changed backend/gateway/scripts → passed.
- Cloud PostgreSQL/Supabase sequence repair and ingestion, physical PLC, MQTT broker, Windows/macOS, and 10-minute queue/load/latency benchmark → **not run**. No cloud performance result claimed.
- User's reported baseline (~7.6 queued messages/min net drain; 46m16s dashboard age) is separately labeled as user-observed in the Phase 2.3 report, not a local test.
