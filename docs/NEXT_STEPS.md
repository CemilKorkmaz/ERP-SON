# Phase 2.1 next steps

Updated 2026-12-05 (UTC). Continue on `arena/4f3d5417-erp-son` only.

## Immediate — repository quality and delivery

1. Review complete committed diff, migration snapshots, invitation/AAL2 code, MQTT ACK changes, and verify no real secret is present.
2. Run pytest, compileall, SQLite Alembic upgrade/check, PostgreSQL offline SQL generation, and `git diff --check` again after the final edits.
3. Verify latest CI/PR state. CI run `47647200841` passed for implementation SHA `7b9751b` and `47647250831` passed for docs-only SHA `c7de719`; later commits are documentation-only. No PR existed at last check.

## Database/auth rollout — exact project and non-destructive plan

1. Immediately before each remote write, list projects and verify target ref exactly `dycumykhciwzplyiqftz`. Do not use another project.
2. Re-read migration history, public schema, roles/grants and Auth settings. Three migrations are applied on `ERP-SON`; Alembic head is `91485b87d171`, all app tables have RLS, and Auth signup is disabled.
3. Compare applied remote objects to Alembic/generated snapshots and inspect constraint/index definitions. Migration preflight aborts on inconsistent data. Never delete or “clean up” rows automatically; verify backup/recovery before any future production schema change.
4. Keep Supabase-managed schemas untouched. Reconfirm exact project ref before every future remote mutation.
5. Configure only the actual approved deployed invitation redirect URL. The current site URL is localhost and allowlist empty; do not invent a domain.
6. Run Supabase invited-user/JWKS/JWT, membership activation, factory scope, signed-token/PostgREST RLS, AAL2 and revoked-user tests. Provision a first platform administrator by a reviewed, audited method.

## Reliability and integration

- Extend live PostgreSQL/RLS verification from applied schema and the synthetic `authenticated`-role claim test to a real signed Supabase JWT/PostgREST/API session.
- Add authenticated TLS MQTT broker with per-gateway users/topic ACLs. Measure QoS duplicates, offline queue durability, retry latency, DB outage behavior, and commit-before-ACK/queue deletion end-to-end.
- Exercise payload replay/size/rate controls, alarm duplicate/concurrency edges, timestamp ordering, API/WebSocket scopes, and graceful DB/network failure.
- Benchmark API, database pool, telemetry writes/history, frontend load and WebSocket scale. Set measured SLOs, retention/partitioning, backup/PITR and restore plan.

## Platform and site work

- Add a repeatable Windows build pipeline and record build vs. install/run separately.
- Test OPC UA only against approved read-only lab/simulator targets before any site commissioning. No PLC write/control/reset or internet exposure.
- Measure Turkey-to-region p50/p95 network latency and obtain data-residency guidance before considering Tokyo vs Europe. Do not create a new project or change region without separate approval.

## Completion gates

Do not call Phase 2.1 production-ready until live Postgres/RLS/Auth, real MQTT TLS/ACL/outage E2E, backup/restore, measured capacity, deployment security, and Windows/site evidence have been reviewed and recorded. Keep mocks and local SQLite results clearly labeled.
