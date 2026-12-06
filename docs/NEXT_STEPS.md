# Next steps — Phase 2.1 completion gates

Continue on `arena/4f3d5417-erp-son` only. Do not call Phase 2 complete until integration and resilience evidence exists.

## Immediate repo delivery

1. Inspect `git status`, review report/docs changes, and run `git diff --check`.
2. Commit on current branch, push only to `origin/arena/4f3d5417-erp-son`, then verify remote HEAD, CI for that exact SHA, PR list and worktree.
3. Do not state that newest docs commit passed CI until the run is visible and successful.

## Auth/JWT/tenant RLS — use authorized test setup

- Target remains `dycumykhciwzplyiqftz`; remote migration history/head already show the expected schema. No migration repeat is needed.
- Owner supplies exact callback and email delivery config; keep signup off and add only the exact approved URI.
- Provision an auditable temporary admin/test identity, secret-managed DB runtime credentials and least-privilege role. Test invite/accept/login/reset/refresh/logout/TOTP, AAL2, real JWKS signing algorithm, wrong/expired/foreign token, revocation, PostgREST policies, backend API/WebSocket scopes and privilege escalation negative cases.
- Never expose secret/service role key to frontend or commit credentials.

## Telemetry/MQTT/offline

- First run HTTP OPC UA simulator→Gateway→FastAPI→Supabase path and correlate OPC source timestamp/quality, gateway ID, receipt, telemetry, snapshot, UI and ACK.
- Then configure isolated real MQTT TLS/auth/ACL broker and run worker E2E; validate ACK after committed receipt, QoS duplicates and ACK spoof denial.
- Measure backend/broker/DB outages, restart durability, commit-before-ACK crash, late data/snapshot ordering and at least 10-minute queue/recovery. Record generated/queued/unique/duplicate/lost counts, delay and drain time. No current measurements exist.
- Test persistent alarms in PostgreSQL: lifecycle, restart, idempotent active state, late samples and BAD/STALE quality behavior.

## Platform and deployment

- After cloud and broker gates, design Gateway desktop/service/IPC single-writer queue, credential vault, Windows build pipeline and manual installer build. Test actual Windows service/GUI/OPC UA simulator/queue/MQTT/uninstall. No implementation/build currently exists.
- Review frontend 576.36 kB JS chunk warning for lazy loading without hiding it; diagnose upstream AnyIO deprecation without risky dependency upgrade.
- Establish backup/restore, retention/partitioning, measured capacity, connection pool and monitoring. Evaluate Turkey→Tokyo/Europe RTT and data-residency requirements; no project creation/region change without approval.
- Build deployment for frontend, FastAPI, worker and MQTT broker separately from Supabase DB/Auth; seek approval before paid hosting.
