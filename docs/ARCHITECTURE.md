# ERP-SON architecture — Phase 2.2 cloud-test path

## Intended HTTP path

`OPC UA simulator → read-only Gateway → SQLite FULL/WAL queue → FastAPI HTTP ingestion → Supabase PostgreSQL receipt/telemetry/snapshot/alarm transaction → REST/FastAPI WebSocket → authenticated React dashboard`.

Phase 2.2 code now includes a guarded local cloud supervisor and generated test gateway config. The path has **not** been run against Supabase: no SQLAlchemy DSN or remote fixture was present. The browser uses Supabase Auth publishable key only; FastAPI receives server-side JWT issuer/audience and database DSN. Vite proxies same-origin `/api` calls to local FastAPI.

## New safety behavior

- `backend/scripts/cloud_preflight.py` fails before connect unless opt-in, exact project ref/URL, explicit expected DB host, PostgreSQL URL, TLS `verify-full`, CA file and DSN are present. It is read-only and reports role, RLS bypass flag, server version, Alembic head and visible model tables.
- Cloud HTTP Gateway must receive `GATEWAY_TOKEN`; it no longer defaults to local demo token outside local/demo/test.
- Cloud frontend does not populate fake demo machines when the API returns an empty list. Simulator controls in cloud mode need explicit `VITE_SIM_CONTROL_ENABLED=true`.
- The cloud supervisor starts only local processes after preflight and passes database/service secrets only to the API/preflight process; browser receives public URL/key only. Stop control affects only processes owned by supervisor.

## Test fixture and Auth provisioning

`backend/scripts/seed_phase22_fixtures.py` creates a fixed-id test tenant A/B hierarchy, machines, gateways, read-only OPC UA devices, roles, tags and mappings, idempotently, with no deletion. It requires a separate explicit fixture DSN/role and creates no Auth users. `provision_phase22_auth_users.py` uses Auth Admin API email-confirmed synthetic identities and links profiles/memberships through fixture DSN; does not test e-mail delivery. Neither script has been run remotely.

## Actual runtime status

Remote schema head is previously verified as `91485b87d171`, PostgreSQL 17.12, 29 app tables; no Phase 2.2 runtime DB session or telemetry exists. Current operational transport is still local/demo HTTP or unverified MQTT code. FastAPI WebSocket is current application channel. Real DB/JWT/MQTT/offline behavior remains an integration gate.

No PLC write/control/reset or safety bypass is present. Keep OPC UA and simulator controls isolated and monitoring-only.
