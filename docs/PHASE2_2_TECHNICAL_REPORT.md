# ERP-SON — Phase 2.2 implementation and integration report

**Date:** 2026-12-05 UTC
**Repo/branch:** `CemilKorkmaz/ERP-SON` / `arena/4f3d5417-erp-son`
**Starting commit:** `2d041c1` (verified before changes in this work session)
**Scope:** Real cloud HTTP flow was the requested priority. Changes made in this session improve a safe, explicit cloud-test path and remove misleading cloud UI fallbacks. However, real remote runtime connectivity and telemetric E2E remain blocked; this report does not claim them.

## Executive result

Phase 2.2 is **not complete**. I did not obtain a FastAPI-to-Supabase PostgreSQL connection, create Auth accounts/tenant rows, send OPC UA readings to the remote DB, or validate a real dashboard session. The exact read-only preflight attempted with the current environment failed before connecting:

```text
{
  "ok": false,
  "error": "DATABASE_URL is unset; set the runtime-role DSN securely in the current shell/secret manager."
}
preflight_exit=2
```

This is not a PostgreSQL server error: no DSN was supplied and no connection attempt occurred. Environment-variable presence checks found `DATABASE_URL`, `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, `VITE_SUPABASE_URL`, publishable key, MQTT host/user/password/TLS CA, gateway allowlist and ACK secrets all **UNSET**. No `.env` or `.env.cloud.local` file was present. No secret value was printed or requested.

Independent code work was completed: a read-only DB safety preflight, idempotent synthetic fixture seeder, guarded synthetic Auth user provisioner, local cloud-test supervisor/scripts, manual GitHub cloud-preflight workflow, cloud UI removal of fake demo fallback, and rejection of the HTTP gateway's demo token fallback outside local/demo/test. The implementation was committed and pushed to the current branch as `ad2d305`; GitHub CI run `47650814286` passed on exact SHA `ad2d3052ea736451b500acc581582252ae5f0967`. The first documentation-only follow-up `81398a6` also passed GitHub CI run `47650906619` on exact SHA `81398a6c87738efb5c5d15450f2af61595b40b42`; no application code changed in that follow-up.

## A. Phase 2.1 vs Phase 2.2

| Feature | Phase 2.1 state | Phase 2.2 state | Test evidence this session | Remaining |
|---|---|---|---|---|
| Supabase schema | Migrations applied; head `91485b87d171` | Read-only preflight code added; live FastAPI DSN not present | Preflight stopped with exact `DATABASE_URL is unset` message | Runtime DSN, TLS CA and non-superuser runtime role required; no connection yet |
| Auth callback | Signup disabled; localhost URL mismatched | Auth config update tool returned success for Site URL `http://localhost:5173` and exact allowlist `http://localhost:5173`, `/reset-password` | Update response confirmed requested values; subsequent config read got provider 502 | Cannot read back current config after 502; no auth user/session created |
| Auth test accounts | None | Admin-API provisioner added, no passwords embedded | Guard test confirms no request without service-role key | Service-role key absent; user-create endpoint not available in connector tools; outbound Supabase API inaccessible from this shell |
| Test tenant/factory | No persistent synthetic tenant data | Idempotent fixed-ID fixture script added for 2 tenants, 2 factories, 4 machines, 2 gateways, 2 read-only PLC rows, roles/tags/mappings | SQLite idempotency test passed; **not run against Supabase** | Requires explicit fixture DSN/role and project verification |
| OPC UA→HTTP→Supabase | Local/code path, no remote row | Cloud HTTP supervisor added; cloud display no longer fabricates rows | Python/unit tests and UI build; preflight prevented launch | No app process connected to Supabase; zero telemetry E2E evidence |
| Message chain | No correlated remote message | No message was sent in this session | No remote records to correlate | ≥100 messages and three fully traced IDs still missing |
| Dashboard | Demo fallback could appear when cloud endpoint empty | Cloud mode now renders empty API state instead of synthetic demo machines | TypeScript/Vite build passes | No real Supabase Auth login/API-backed view/WebSocket test |
| MQTT | Unit/mocked code only | MQTT was intentionally not started before HTTP cloud gate passed | No broker was launched | Real broker, TLS, ACL, app ACK and outage testing pending |
| Offline | Unmeasured | No outage test run | No metrics | 600-second test and message ID set comparison pending |
| Delivery | `2d041c1` was last confirmed start SHA | Implementation commit `ad2d305` pushed to the current branch | GitHub CI run `47650814286` passed for exact implementation SHA `ad2d3052ea736451b500acc581582252ae5f0967` | The later documentation-only status recording changed no application code; its commit and exact-SHA CI result are noted above |

## B. Source changes in this Phase 2.2 work

### Added

- `backend/scripts/local_env.py` — reads the ignored `.env.cloud.local` for preflight/fixture/Auth commands without overriding explicit shell values or printing settings.
- `backend/scripts/cloud_preflight.py` — opt-in, read-only SQLAlchemy preflight. Validates exact project URL/ref, explicit expected DB host, PostgreSQL driver, TLS `verify-full` and CA file before import/connect; checks server, active role/superuser/BYPASSRLS state, Alembic revision and model table visibility; never migrates or writes.
- `backend/scripts/seed_phase22_fixtures.py` — idempotent, fixed-ID synthetic tenant/factory/gateway/OPC-UA/machine/tag fixture creator. Requires exact ref, separate fixture DSN, explicit fixture-write opt-in, matching DB role, TLS CA, expected Alembic revision, and a unique Gateway token. It does not create Auth users or delete data. It generates ignored `gateway/config.phase22-cloud.json`.
- `backend/scripts/provision_phase22_auth_users.py` — explicitly gated Supabase Auth Admin API helper for five synthetic identities (`platform_admin`, tenant A admin/viewer, tenant B admin, no tenant). Requires local service-role/password environment values; sets `email_confirm=true`, so this does not send or test invitation/confirmation mail. It links application `profiles`/memberships only using the separate fixture DSN. It never prints passwords, tokens or secret key. **Not run** in this environment.
- `scripts/cloud_demo.py`, `start-cloud-demo.{sh,ps1}`, `stop-cloud-demo.{sh,ps1}` — local supervisor for simulator, FastAPI, Vite and HTTP gateway; read-only DB preflight happens before launch; environment parsed from ignored `.env.cloud.local`; secrets are passed only to relevant processes; stop request terminates only child processes that supervisor started.
- `.env.cloud.example` — placeholder-only template; `.env.cloud.local` and generated gateway config are ignored by Git.
- `tests/test_phase22_fixtures.py`, `tests/test_phase22_cloud_safety.py`, `tests/integration/test_supabase_runtime_preflight.py`, `pytest.ini`, `.github/workflows/phase22-cloud-preflight.yml` — local guards/idempotency and manually enabled, environment-gated remote DB preflight.

### Modified

- `gateway/core.py`: HTTP Gateway now refuses to default to `demo-gateway-token` outside local/demo/test mode; fail occurs before queue creation.
- `frontend/src/main.tsx`: cloud mode no longer initializes or falls back to hardcoded demo machines when API returns an empty list. Cloud tenant/factory labels and gateway/source display avoid presenting demo values as remote state. Simulator controls in cloud mode require explicit `VITE_SIM_CONTROL_ENABLED=true`.
- `frontend/src/supabase.ts`: exports simulation control opt-in.
- `.gitignore`: ignores cloud-local settings and generated fixture Gateway config.

No new database migration and no new REST endpoint were added. Existing model/API code was reused. No remote fixture or telemetry write was made.

## C. Supabase real-work evidence and Auth change

### Ref and source status

Before the Auth settings write, `list_projects` confirmed only the intended ref `dycumykhciwzplyiqftz` was targeted. Earlier in the session/current work history, DB catalog evidence showed PostgreSQL 17.12, remote Alembic `91485b87d171`, 29 application tables, RLS enabled, and empty telemetry. The Supabase connector then successfully returned the Auth update response:

- Site URL set to `http://localhost:5173`.
- Exact redirect allowlist set to `http://localhost:5173` and `http://localhost:5173/reset-password`.
- `disable_signup=true`, email enabled, phone disabled, auto-confirm disabled, TOTP enroll/verify remained enabled in the returned configuration.
- No wildcard or production URI added.

The actual code paths were checked: Vite dev origin is `http://localhost:5173`; password recovery uses `${location.origin}/reset-password`; invitation default in `.env.example` is the local root.

### Read-back issue

After the successful update response, the next `get_auth_config` call returned **502**:

```text
502 Client Error for url: https://api.supabase.com/v1/projects/dycumykhciwzplyiqftz/config/auth
```

A later `list_projects` call also returned a Supabase connector/API **502**. I did not repeat these failed calls. Consequently, the callback update is confirmed by the update response but not independently read back after the write. The update response also showed several unrelated optional metadata fields as `null` (including email rate limit, CAPTCHA provider, session timeout and SMS provider fields, which had non-null values in the previous read). Whether these are actual changed settings or response normalization could not be established because read-back failed. **Recheck Auth settings in Supabase Dashboard before relying on email/reset flows.** I did not attempt a speculative restore.

### DB connection / rows / users

- SQLAlchemy runtime `DATABASE_URL`: **unset**; exact preflight error above. No runtime role or connection method actually exercised.
- Supabase Auth Admin service key: unset; no Auth Admin API tool was exposed by the connected Supabase connector. No user created.
- `ERPSON_FIXTURE_DATABASE_URL`: unset; no fixture insert.
- Telemetry count before/after: no new query was possible after the connector returned 502. No Phase 2.2 telemetry was written by this process; earlier verified count was zero.
- Test run ID, tenant/factory rows, Auth UUIDs, JWT results: **none**; no real run was performed.
- The scripts are not a substitute for running against the remote project; they remain unexecuted cloud tooling.

## D. Telemetry correlation evidence

No message was sent to the remote Supabase database in this session. No test run ID, OPC UA read sample, gateway SQLite row, HTTP request receipt, telemetry row, snapshot, WebSocket frame or ACK exists to correlate. Message IDs, readings, quality and source timestamps are therefore **not available**, and I will not invent three sample journeys.

The newly generated Gateway config is created only after running the fixture seeder; the fixture seeder was not run against Supabase. The local simulator/UI source code remains explicitly marked as simulated.

## E. MQTT

No MQTT broker was launched and no message was sent. There is no broker hostname/version for a Phase 2.2 test, no TLS/auth/topic ACL result, no QoS publish count, no DB unique-message count, no app ACK, and no unauthorized topic test. Docker/Mosquitto binaries are not installed. I did not bypass the requested order by claiming a broker test before the HTTP cloud path passed. An AMQTT package was inspected/installed into the ignored local virtual environment as a possible native broker option, but it was **not started or tested** and is not a declared project dependency.

## F. Offline and alarm tests

No HTTP outage, DB outage, gateway restart, retry, worker crash, 10-minute hold, duplicate replay, late telemetry or persistent alarm run was performed. There are no measured counts or latencies. No `zero loss` claim is made. No WebSocket alarm/telemetry event was observed from another process.

## G. Real UI evidence/screenshots

No screenshot is presented as evidence of cloud operation. Auth settings update is configuration metadata, not a logged-in UI session. Cloud UI code now displays an empty state rather than hardcoded demo machines if its API returns no cloud machines; the build does not prove that live login/data works.

## H. Local run steps prepared (not executed against cloud)

### Windows PowerShell

1. Checkout branch `arena/4f3d5417-erp-son`; install Python 3.11+, Node 20+.
2. In the repository root, copy `.env.cloud.example` to `.env.cloud.local` and edit locally with secure values. Never commit/share it. Provide exact host/DSN from the target project's Supabase Connect screen; use TLS `sslmode=verify-full` plus CA file. `DATABASE_URL` is the non-superuser runtime DSN; `ERPSON_FIXTURE_DATABASE_URL` is a separate short-lived fixture/migration DSN.
3. Add `GATEWAY_TOKEN` (unique random value 32+ chars), service-role key and five strong `PHASE22_*_PASSWORD` values locally only.
4. Run:
```powershell
.\.venv\Scripts\python.exe backend\scripts\seed_phase22_fixtures.py
.\.venv\Scripts\python.exe backend\scripts\provision_phase22_auth_users.py
.\start-cloud-demo.ps1
```
5. Open `http://localhost:5173`, sign in as a synthetic test user, and inspect API-backed values. Stop using `Ctrl+C` in the start terminal or `./stop-cloud-demo.ps1` from a second terminal.

### macOS / Linux

1. Checkout the same branch; install Python 3.11+, Node 20+.
2. Copy `.env.cloud.example` to `.env.cloud.local`, edit in a local editor, and protect it (`chmod 600 .env.cloud.local`). Use exact project Connect details and verified TLS; do not paste secrets in chat or Git.
3. Run:
```bash
.venv/bin/python backend/scripts/seed_phase22_fixtures.py
.venv/bin/python backend/scripts/provision_phase22_auth_users.py
bash start-cloud-demo.sh
```
4. Open `http://localhost:5173`. Stop via Ctrl+C or `bash stop-cloud-demo.sh` in another terminal.

The above are prepared workflows, **not tested instructions**. Current host lacks required settings and the exact DSN/service key; preflight will stop safely before launching processes. MQTT start scripts are intentionally not declared ready until HTTP cloud ingestion is proven.

## I. Actual blockers and minimum action

| Blocked work | Actual observed blocker | Minimum safe next action |
|---|---|---|
| FastAPI runtime PostgreSQL | Exact preflight output: `DATABASE_URL is unset...` (exit 2); all DB/Supabase env values unset; no local `.env.cloud.local`. No network connection was attempted. | In Supabase Dashboard → Project Settings → Database → Connect, copy Direct or Session Pooler details for **this project**, CA bundle and exact host. Create/use a restricted runtime role distinct from fixture/migration role. Enter DSN only in ignored `.env.cloud.local`/secret manager. Do not send it in chat. |
| Runtime role privileges | No runtime role/DSN exists in environment; no test to discover whether it can read/write or bypass RLS. | Provide a least-privilege role with required app-table DML; retain backend tenant checks. Preflight rejects a superuser. Do not use database owner as application runtime. |
| Synthetic Auth users | `SUPABASE_SERVICE_ROLE_KEY` unset; no Auth Admin create-user function in connector tools. Shell egress cannot call Supabase Auth directly from this environment. The new script requires the key and local passwords. | Put service role key + unique test passwords in local secret store / `.env.cloud.local`, then run the provided script on an environment allowed to reach `https://dycumykhciwzplyiqftz.supabase.co`. `email_confirm=true` avoids email delivery and does not prove invitation mail. |
| Auth settings read-back | Connector `get_auth_config` failed with 502 for exact URL above; project listing also 502 after the update. | Reconnect/retry the Supabase connector later or verify Auth → URL Configuration in the project Dashboard. Confirm only the two localhost URLs are present and signup remains disabled; inspect email/security settings because update response normalized unrelated optional fields to null. |
| Fixture creation | No fixture DSN; Supabase connector unavailable after 502. | After exact ref confirmation and separate fixture role config, run the guarded, idempotent fixture script. It will not delete records. |
| MQTT | No Docker/Mosquitto binary; HTTP cloud gate has not passed. | After HTTP receipt→telemetry→snapshot→UI is proven, run the broker integration workflow/native broker test. No anonymous external broker or real secret usage. |
| Windows/macOS real run | Current environment is Linux; no user desktop runtime. | Run the prepared scripts on owner's machine after secrets are installed securely; capture outputs without secrets. |

## J. Readiness / next steps

- **Gateway Core:** local unit tests, SQLite queue and app-ACK code exist; queue behavior under real outages remains unmeasured.
- **Cloud data transfer:** not connected; primary Phase 2.2 goal remains unachieved.
- **Auth:** local code and UI exist; callback update was requested successfully; no real Auth user/token session. Config read-back needs follow-up after connector 502.
- **Tenant isolation:** remote RLS schema and earlier simulated role test exist; no real signed user token/PostgREST/API negative tests.
- **Offline durability:** unverified; no 10-minute data.
- **MQTT security:** no real broker/TLS/ACL; not ready.
- **Windows Desktop:** source not implemented; do not start the installer phase as if cloud core were proven.
- **Real S7-1200:** not ready. Keep read-only; first complete simulator/cloud path and commissioning plan.

Phase 2.2 should proceed in order: (1) obtain and locally configure TLS runtime/fixture DSNs; (2) run read-only preflight and resolve role privilege design; (3) seed synthetic fixtures and Auth users; (4) run HTTP simulator→OPC UA→Gateway→FastAPI→remote PostgreSQL and inspect receipts/snapshots; (5) test dashboard and tenant access; (6) only then run real broker/TLS/ACL, ACK, duplicate and outage tests. No VPS or paid service is required for these local-to-cloud development tests.

## K. Acceptance criteria — per-item disposition

The status below is the actual state at this report revision. “Partial” means preparatory code or configuration exists but live evidence does not; it is not a pass.

| # | Acceptance item | Status | Evidence / gap |
|---:|---|---|---|
| 1 | Use only the authorized ERP-SON Supabase project | **Partial** | Exact ref `dycumykhciwzplyiqftz` was listed before Auth update; later connector 502 prevented current re-list/readback. No other project was mutated. |
| 2 | FastAPI connects to PostgreSQL through SQLAlchemy | **Blocked** | Preflight stopped before connection because `DATABASE_URL` is unset. |
| 3 | PostgreSQL TLS certificate verification is enabled | **Partial** | Preflight/seed/Auth scripts require `sslmode=verify-full` and existing CA file; no actual TLS handshake performed. |
| 4 | Use only the verified Direct or Session Pooler method/hostname | **Blocked** | Exact Connect-panel method and DSN were not provided; no pooler/direct connection attempted. |
| 5 | Separate least-privilege runtime role from fixture/migration owner | **Partial** | Separate runtime and fixture DSN variables are implemented; no roles/GRANTs were supplied or tested. |
| 6 | Verify connection, pool, tables, reads, writes, denial and restart behavior | **Partial** | Preflight code checks server/role/revision/table metadata and a second pool checkout read; it did not execute live. No write/denial/restart tests. |
| 7 | Configure exact local Auth callback/site URLs | **Partial** | Update response reported localhost Site URL and two exact redirect paths; no later readback due 502. |
| 8 | Keep public signup disabled and preserve valid redirects | **Partial** | Auth update response reported signup disabled and exact local callback list; current project state not read back. |
| 9 | Create synthetic Auth users and isolated tenant/factory/machine/gateway fixtures | **Partial** | Guarded scripts and local SQLite fixture test exist; no remote Auth user or DB fixture created. |
| 10 | Exercise real login, JWT claims and JWKS verification | **Blocked** | No Auth credentials, users or live backend request. |
| 11 | Exercise TOTP and AAL2 | **Blocked** | No authenticated user/session; no TOTP challenge performed. |
| 12 | Verify tenant-scoped user revocation | **Blocked** | No real token/session or revocation test. |
| 13 | Verify tenant isolation and RLS with real user identities | **Blocked** | No real JWT/PostgREST request. DB preflight rejects superuser and BYPASSRLS, but not yet run. |
| 14 | Read-only OPC UA simulator → Gateway integration | **Partial** | Generated synthetic OPC UA config and process supervisor exist; no cloud Gateway run. PLC remains read-only. |
| 15 | Durable SQLite queue under the actual cloud route | **Partial** | Existing queue implementation and local tests; no cloud run/outage/restart evidence. |
| 16 | Authenticated HTTP ingestion into FastAPI | **Blocked** | Gateway token guard/code exists; no request reached live FastAPI. |
| 17 | PostgreSQL receipt, telemetry and snapshot created by Gateway/API | **Blocked** | No cloud API transaction or telemetry row. Direct DB seeding is explicitly not represented as Gateway telemetry. |
| 18 | Real authenticated ERP/dashboard reads those rows | **Blocked** | UI build only; no real Supabase login or API-backed remote data. |
| 19 | Real WebSocket update from cloud data | **Blocked** | No authenticated session or WebSocket frame captured. |
| 20 | At least 100 distinct telemetry messages | **Blocked** | Zero messages were sent; no count or run ID. |
| 21 | Three redacted, correlated end-to-end evidence records | **Blocked** | No valid end-to-end chain exists; no IDs/readings are fabricated. |
| 22 | Real MQTT broker with TLS, device authentication and per-gateway ACL | **Blocked** | No broker launched; no credentials/broker provided. |
| 23 | QoS 1, commit-bound application ACK and DB idempotency | **Partial** | Existing code covers QoS publisher/signed ACK/unique IDs; no real broker or DB test. PUBACK is not claimed as application ACK. |
| 24 | Short/10-minute outages, restart, queue drain/loss metrics, stale telemetry | **Blocked** | No interruption or recovery measurement; no loss count claimed. |
| 25 | Persisted alarm lifecycle and authenticated cross-process updates | **Blocked** | No live alarm insert/state transition/WebSocket test. |

## L. Work completion ledger

**Locally implemented and tested:** cloud fail-closed guards, synthetic fixture idempotency on SQLite, Gateway no-demo-token behavior in cloud mode, project/URL validation and local frontend production build. **Not delivered as working live integration:** PostgreSQL runtime/write checks, Auth/JWT/TOTP/RLS, telemetry, dashboard/WebSocket, MQTT, outage and alarms. Current blocker requiring the smallest owner action: configure a non-superuser runtime DSN and a separate fixture DSN using exact Connect-panel values/CA inside ignored `.env.cloud.local`; configure server-only Auth key/test passwords locally only after verifying project/Auth settings. Never paste those values into chat. Then run `start-cloud-demo.ps1` on Windows or `bash start-cloud-demo.sh` on macOS/Linux, beginning with read-only preflight.

## M. Final local validation log

- `source .venv/bin/activate && pytest -q` — **28 passed, 1 skipped** in 4.59 seconds. The skipped test is the explicit cloud DB integration test because cloud opt-in was not enabled. One upstream Starlette/AnyIO deprecation warning.
- `python -m compileall -q backend gateway scripts tests` — passed.
- `(cd frontend && npm run build)` — TypeScript/Vite passed; JavaScript output 576.51 kB minified / 165.56 kB gzip; Vite emitted its >500 kB chunk advisory.
- `git diff --check` — passed.
- `.env.cloud.local` and `gateway/config.phase22-cloud.json` — verified Git-ignored.
- Credential-shaped string scan in new scripts/report/workflow — no matches. The repository contains placeholder-only settings; no usable DSN, key or password was added.

No cloud service, PostgreSQL transaction, Auth user, MQTT broker, simulator/Gateway process, screenshot or PLC was exercised by these checks.

## N. 2026-12-05 setup-request addendum

A later read-only Supabase connector check found that `erp_runtime` and `erp_fixture` do not exist. The 29 public application tables have RLS enabled; the 12 existing policies target `authenticated`; no role RLS policies were applied. A cross-platform local Pooler setup wizard and Secret API Key preference are now prepared in `setup-cloud.sh`, `setup-cloud.ps1`, `backend/scripts/setup_cloud.py`, and `backend/app/supabase_keys.py`. This newer setup code has not been run against the project. Detailed findings, service-role RLS boundary, local commands, secret-key exposure caution, and current test/CI state are in [`CLOUD_SETUP_REPORT_TR.md`](CLOUD_SETUP_REPORT_TR.md).
