# ERP-SON architecture — Phase 2.1 implementation and evidence

## Intended data flow

`Read-only PLC or OPC UA Simulator → OPC UA Gateway → durable SQLite queue → HTTP commit-ACK or MQTT QoS 1 → FastAPI / ingestion worker → PostgreSQL → REST/FastAPI WebSocket → React UI`.

- Simulator exposes deterministic sample machines/nodes; real PLC endpoint/node map and certificates remain site-specific.
- Gateway core in `gateway/core.py` polls configured nodes and stores messages locally. HTTP route is used by fast demo; MQTT worker/gateway ACK code exists for broker profile.
- `backend/app/main.py::persist_sync` validates tenant/factory/gateway/machine binding and persists telemetry, receipt, snapshot and alarm changes transactionally. Identical ID/payload can be idempotent; changed identity/payload must not be acknowledged.
- MQTT worker accepts strict gateway/topic identity and publishes HMAC-signed application ACK after persistence. Gateway removes a queued row only after validating pending message, identity, accepted status and signature.
- React uses relative `/api` and WebSocket URLs. Vite development proxy forwards API to local FastAPI and simulator requests to local simulator.

## Evidence distinction

The local regression suite, SQLite migration checks and Vite build passed. Supabase migrations are already applied to the authorized project and current schema metadata has been read-only verified. A synthetic database role/claim RLS test passed transactionally and rolled back. This does **not** prove the complete data flow. Supabase telemetry tables currently contain no test/real telemetry rows. No real project token, PostgREST session, API cloud deployment, MQTT broker, offline outage, Windows service or PLC test has been performed.

## Persistence and security

SQLAlchemy models are in `backend/app/models.py`; canonical migration history is Alembic under `backend/alembic`. `public` currently has 29 app tables; RLS enabled on all 29 with 12 policies; 50 FKs and 73 public indexes observed. Backend API queries use a server database connection and must enforce tenant/factory access independently; a direct connection does not automatically run as the end-user's JWT role.

Cloud JWT code accepts asymmetric ES256/RS256 with JWKS, key ID and issuer/audience/time checks. Context loads profile, active membership and factory grants from DB. Local tests use mock keys. Supabase invite/AAL2 code exists but is not live tested.

## Realtime, Auth and operations

The application transport is FastAPI WebSocket. Supabase Realtime is not required by the current design; platform metadata showed `db_connected=false` and `replication_connected=false` despite top-level health. Do not enable replication or replace WebSocket without an architectural need/test. Supabase Auth signup is disabled; the current configured URL is localhost:3000, while Vite uses localhost:5173 and reset path `/reset-password`; callback remains unconfigured. No app file Storage workflow or bucket policy has been set up.

## Deployment topology

Supabase DB/Auth do not host continuous FastAPI, MQTT broker, or ingestion worker automatically. Production topology requires separate frontend host, API, worker, authenticated TLS broker, reverse proxy, secret manager, monitoring and tested backup/restore. Compose describes a local demo only and was not run because Docker is absent. For full project status, see `docs/PHASE2_1_TECHNICAL_REPORT.md`.

## Safety and scope

No PLC write/control/reset/physical output or safety bypass is included. Simulator controls must stay isolated to simulation. Real PLC endpoints must stay segmented and off public internet. MES, maintenance, inventory and Storage modules are not the current reliability priority.
