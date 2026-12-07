# Phase 2.2 test results

## 2026-12-05 cloud-workflow implementation checks

- Local `pytest -q`: **47 passed, 9 skipped, 1 warning**. Remote PostgreSQL/Supabase tests skipped; no remote connection attempted.
- Frontend production build: **PASS**, Vite >500 kB chunk warning remains.
- `npm audit` reports four advisories in existing Supabase JS/Auth and Vite/esbuild dependency chains; no forced or unrelated dependency upgrade was applied.
- Python compile, shell/Node syntax, YAML parsing, Git diff whitespace: **PASS**.
- CI environment preparation synthetic smoke: valid CA/DSN input normalization, enforced `verify-full`, private temporary file permissions; test credentials were dummy values, no database connection.
- GitHub Actions cloud workflow, Auth, Playwright, Supabase, and cleanup role: **not run**. No secrets or environment values were read or written. Setup/run steps: `docs/CLOUD_INTEGRATION_GITHUB_ACTIONS.md`.

## Phase 2.3.1 latest verification

| Check | Result | Limits |
|---|---|---|
| Local `pytest -q` | **44 passed, 9 skipped, 1 warning** | Local PostgreSQL/psql/Docker/Podman absent; opt-in PG tests skip. |
| Python compile / JSON / whitespace | PASS | Includes benchmark tool compile and `git diff --check`. |
| Frontend `npm run build` | PASS | Vite emits >500 kB JS chunk warning. |
| Latest PG 17 CI run `47809553529` | PASS, exact SHA `c9b99cc31352503dc848a62c2f1b4bd316850a99` | Real PostgreSQL service container; 3500 backlog, lane ACK, ID, transaction/auth tests pass. |
| Manual 10-minute PG CI `47806038466` | PASS, exact SHA `22a2484698bd7f6eaa6ca607ae2bbe54760f159a` | 900/900 normal samples (1.5 msg/s), API p50/p95/max 11.67/13.05/65.66 ms; isolated API/PG only. Separate 600-message burst: 1839.41 msg/s. Backend code unchanged afterward. |
| 3500 history + 3 live CI profile | PASS | 3500 drained in 2.552 s; live enqueue→API ACK 92.67 ms (one sample only); 0 duplicate/retry/reject/error, exact IDs. Not browser p95. |
| Old/bulk SQL profile (25/50/100) | PASS | 227/450/900 old calls vs 9 bulk calls; 2 executemany. Cursor calls are not round-trips. Exact times in technical report. |
| Artificial statement delays | PASS | 50/150/250 ms per SQL call, measured separately; not actual network RTT. |
| Mac real Supabase tool | Added, **not run** | Must run on owner Mac after checking fixture and cleanup role; Supabase writes not performed in this workspace. |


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
