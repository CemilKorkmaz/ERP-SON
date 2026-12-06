# Known issues and unverified areas

**Updated:** 2026-12-05 (UTC)

## Database and migration history

- Phase 2.1 changes are in follow-up revision `91485b87d171`. A live Supabase migration attempt failed because the original `tag_mappings` composite FK targeted a non-unique tag key; the connector rolled it back before schema/history changes. The initial revision now has a minimal missing unique key repair, and the follow-up conditionally handles databases stamped at the old revision. Other environments must be inspected because the initial revision was already pushed.
- The intended Supabase project `dycumykhciwzplyiqftz` initially had no public application tables or migration history. Corrected core/RLS/integrity migrations are now applied; remote Alembic head is `91485b87d171`, 29 app tables have RLS, and 12 SELECT policies were verified. No user data or persistent synthetic fixtures exist.
- Migration preflight fails closed for existing notification, alarm-ack, maintenance, PLC-device, or batch/order references that are inconsistent with tenant/factory scope. No data is deleted or repaired automatically.
- Legacy receipt IDs that lack a verifiable payload hash get an explicit sentinel and cannot be acknowledged as exact duplicate payloads until reconciled.
- Phase 2.1 migration is forward-only; do not run an unreviewed downgrade. A verified backup/restore process or reviewed forward fix is required.
- No retention/partitioning policy, PITR/backup restore test, immutable audit retention, capacity benchmark, or production DB monitoring has been completed.

## Auth, tenant scope, and RLS

- Supabase Auth self-signup is now disabled on the verified ERP-SON project. Email remains enabled, auto-confirm disabled, TOTP enroll/verify available. The project site URL is still `http://localhost:3000` and redirect allowlist is empty; a real deployed invite callback must be supplied and explicitly allowlisted before user invitations can work in production.
- The Auth invite/provision/accept endpoints are coded but not exercised against live Supabase Auth. No service-role key was set/read, and no test user was invited.
- A first platform administrator still needs a reviewed, auditable provisioning procedure. No remote profile, tenant, factory, or role records were created.
- Privileged provisioning routes check signed JWT AAL2 in cloud mode. TOTP capability being enabled does not prove that all users have MFA or that platform-level MFA policy is enforced.
- RLS/grants are applied and metadata-verified. A synthetic transactional test switched to PostgreSQL role `authenticated`, set a simulated subject claim, verified two-tenant isolation and rolled back all fixtures. Real signed JWT, PostgREST client and API connection tests remain pending. Backend authorization remains required because direct API database connections do not automatically apply user JWT RLS.
- Realtime reports top-level healthy but its health metadata says `db_connected:false` and `replication_connected:false`. FastAPI WebSocket remains the app’s realtime channel unless architecture changes.

## MQTT, telemetry, alarms, and gateway

- Signed ACK/receipt checks have local unit tests only. Real MQTT TLS verification, credentials, per-gateway topic ACLs, QoS retry behavior, database/network outage tests, and queue recovery have not been exercised.
- Demo MQTT config is not production-ready. Production requires authenticated TLS broker, strict topic ACL, allowlisted gateways, per-gateway HMAC secrets, rotation and secure storage.
- Alarm events are generated only from selected boolean telemetry keys (`alarm_active`, `fault`, `*_alarm`). Generic configured threshold rules, concurrency/race handling, notification delivery, severity policy, and retention are not complete.
- Telemetry size, tenant/gateway/machine identity, production simulation and payload-bound dedupe checks are implemented locally; rate limits, replay-window policy, long-term storage sizing, and production load remain unmeasured.

## Deployment and safety

- No real PLC/Siemens/plant test or Windows executable build/install/service test occurred. Keep PLC nodes read-only and use site-approved tag mappings/network segmentation.
- No Docker Compose environment was run in this work. Earlier Phase 2 frontend build evidence is not a Phase 2.1 rerun.
- Tokyo (`ap-northeast-1`) is the existing project region. There is no Turkey-to-region latency benchmark or legal/data-residency assessment; no region change or new project is authorized by this report.
- No cloud deployment, CI run covering Phase 2.1, PR, release, or production readiness is claimed.
