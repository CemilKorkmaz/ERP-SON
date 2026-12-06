# Known issues, constraints and unverified areas

**Updated:** 2026-12-05 UTC. This file records actual evidence; no item below should be treated as production sign-off.

## Schema and live database

- Supabase target `dycumykhciwzplyiqftz` is at PostgreSQL 17.12/Alembic `91485b87d171`; three reviewed migrations are applied. Initial revision has a unique-key repair after a first attempt failed and rolled back. Inspect all other environments because that revision file changed after it was pushed.
- Latest read-only metadata found 29 app tables, 50 foreign keys, 73 indexes, all app tables RLS-enabled, 12 SELECT policies, 12 authenticated SELECT grants, and no anon table grants. This metadata does not prove API/JWT execution.
- Migrations fail closed for mismatched rows; no auto-repair/deletion. The integrity migration is forward-only. Verified backup/restore has not been tested.
- Runtime database role least privilege, pool sizing, retention/partitioning, PITR/restore, and production monitoring are not implemented/verified.

## Authentication and tenant security

- Signup is disabled on the confirmed project; email is enabled; auto-confirm disabled; TOTP enroll/verify configured. No user/invite/login/MFA test was done.
- Site URL is `http://localhost:3000`, redirect allowlist empty. Vite dev address is `http://localhost:5173`; reset callback is `/reset-password`. Neither actual app callback nor any production origin is verified in Supabase configuration.
- JWT code uses project JWKS and validates asymmetric signatures/claims, but actual project signing algorithm and live JWKS/token acceptance/negative cases remain untested. Local tests use a generated mock key.
- Transactional synthetic two-tenant SQL isolation ran with role `authenticated` and simulated subject claim, then rolled back. Real signed JWT, PostgREST and API RLS tests remain open. Backend tenant authorization must remain enforced because direct PostgreSQL API connections do not automatically inherit end-user RLS.
- No first platform-admin provisioning process has been executed. Invite endpoint can call server-only Auth admin APIs but needs approved callback and secret-managed configuration.

## Telemetry, broker and alarms

- Remote telemetry/receipt/latest tables are empty (zero estimated rows). No correlated simulator→gateway→API→Supabase→dashboard record or application ACK is available.
- Signed receipt-bound MQTT ACK is unit-tested only. No actual broker TLS, authentication, topic ACL, QoS retry, ACK spoof, network failure, DB outage or queue restart was tested.
- No 10-minute outage test or queue metrics. Do not report zero loss, duplicate count or drain time as measured.
- Alarm code uses selected boolean tag keys; no live PostgreSQL persistence/restart/concurrency/late-quality test, generic rule engine, notification delivery or retention.

## Runtime, UI and desktop

- Docker/Mosquitto/PostgreSQL CLI are not installed in this environment; Compose was not run.
- Frontend production build passes but emits >500 kB chunk warning (576.36 kB minified, 165.52 kB gzip); no route/lazy optimization has been done. Simulator/dashboard labels include demo data.
- Starlette emits upstream AnyIO `BlockingPortal` deprecation warning. The 21 tests pass; dependency upgrade was not attempted.
- No Gateway desktop UI, Windows Service, IPC/control plane, EXE, installer, Windows run, or PLC test exists. Python terminal/core is not the requested deployable Windows application.
- Tokyo region remains. No Turkey-factory latency measurement, legal/data residency decision or European comparison exists; no new project or region move occurred.
- No production deployment, PR, release or artifact is claimed. CI passes exist for prior commits; latest docs follow-up has to be checked separately.
