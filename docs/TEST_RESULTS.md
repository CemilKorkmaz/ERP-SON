# Test results and verification evidence

**Updated:** 2026-12-05 UTC
**Branch:** `arena/4f3d5417-erp-son`

## Regression checks rerun in this continuation

| Command | Result | Interpretation |
|---|---|---|
| `.venv/bin/pytest -q` | **21 passed**, 1 warning, 4.53s | Unit/local suite passed. Starlette test client emitted upstream `anyio.abc.BlockingPortal` deprecation warning. No live Auth, broker, Windows or PLC proof. |
| `python -m compileall -q backend gateway tests` | **PASS** | Python syntax/bytecode compilation only. |
| Fresh temporary SQLite `alembic upgrade head` + `alembic check` | **PASS**; `No new upgrade operations detected.` | SQLite migration/parity, not PostgreSQL. |
| `npm run build` (`frontend/`) | **PASS with warning** | Vite 6.0.5, 2,065 modules; JS 576.36 kB minified / 165.52 kB gzip, CSS 16.49 kB; exceeds 500 kB chunk warning. No bundle optimization attempted. |
| Secret regex scan, tracked env inventory | **No pattern match** | Only tracked env file is `.env.example`. This is a targeted grep, not a comprehensive secret scanner. |
| Alembic/Supabase SQL destructive-token grep | **No match** | No `DROP TABLE/SCHEMA/DATABASE`, `TRUNCATE`, `DELETE FROM` strings in migrations/snapshots. |

## Remote state read-only verified

After `list_projects` confirmed `dycumykhciwzplyiqftz`, connector read-only queries observed PostgreSQL 17.12, revision `91485b87d171`, 29 app tables, 50 FKs, 73 public indexes, RLS on 29/29 app tables, 12 policies, 12 authenticated SELECT table grants, no anon table grants, and zero estimated live app rows. Remote migration names are `phase2_core_schema_repaired`, `phase2_rls_grants`, `phase2_1_integrity_receipt_binding`. Auth metadata has signup disabled; site URL remains localhost:3000 and redirect allowlist empty. No remote change was made in this continuation.

The earlier transactional synthetic RLS role/claim test passed and rolled back. It used PostgreSQL role `authenticated` with a simulated subject claim; **not** a real signed token, PostgREST session or API integration.

## Verification matrix

| Capability | Evidence | State |
|---|---|---|
| JWT RS256/ES256 | Local mock key/auth unit tests | Local-only; not project JWKS/token |
| Auth invite/accept/password/login/reset/refresh/logout | Code and frontend UI | Live flow not run; no user invited |
| TOTP/AAL2 | Auth configuration metadata and code guards | No enrollment/challenge or signed AAL2 backend test |
| Tenant API/WebSocket/RLS | Local tests plus synthetic DB role/claim RLS transaction | Real JWT/API/PostgREST and revocation tests pending |
| HTTP gateway to Supabase DB | No correlated remote rows; telemetry tables empty | Not run |
| MQTT TLS/auth/ACL/QoS/application ACK | Unit tests only; no real broker available; Docker absent | Not run |
| Offline/outage/duplicate/10-minute | No measurements | Not run; counts and latency N/A |
| Alarm persistence in PostgreSQL | Local tests only | Not run remotely |
| Windows/EXE/service/installer/PLC | No Windows/PLC execution | Not run |
| Compose stack | `docker` and `docker-compose` absent | Blocked in this environment |
| Live PostgreSQL migrations | Previously applied through Supabase connector; now read-only verified | Remote schema migration succeeded; API connection and PostgreSQL app integration not tested |

## GitHub checks at report capture

The docs checkpoint `9de82ae` was pushed to `origin/arena/4f3d5417-erp-son`; local and remote heads matched and worktree was clean. `gh pr list --head arena/4f3d5417-erp-son` returned empty. CI run `47647348710` passed for prior docs-only commit `b96cd4f`; separate CI for `9de82ae` was not visible at capture time. Prior Phase 2.1 implementation CI runs passed for `7b9751b`, `c7de719`, and `e7bc036` (see technical report for run IDs). No PR/release/deployment is claimed.

Detailed test commands, output boundaries, acceptance criteria and handoff are in `docs/PHASE2_1_TECHNICAL_REPORT.md`.
