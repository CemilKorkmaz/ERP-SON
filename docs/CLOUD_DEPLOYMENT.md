# Cloud deployment — architecture, region and current readiness

**Status:** preparation only; no application production deployment is claimed.

## Current Supabase project

Authorized project is ERP-SON ref `dycumykhciwzplyiqftz`, Tokyo region `ap-northeast-1`, PostgreSQL 17.12. Latest read-only check confirms migration head `91485b87d171`, 29 app tables, RLS on all 29, 12 SELECT policies, 12 authenticated SELECT grants, zero anon table grants, and empty app data. Auth signup is disabled; site URL remains localhost:3000, redirect list empty. Do not create a project or change region without separate approval.

## Required independent runtime services

Supabase provides the managed database/Auth platform but does not automatically run the ERP's continuous services. A deployment needs separately managed:

- frontend host and TLS termination;
- always-on FastAPI API;
- ingestion worker;
- authenticated TLS MQTT broker and topic ACL;
- reverse proxy (Nginx/Caddy or managed equivalent), health checks and observability;
- secret manager for runtime database/user/gateway/broker credentials;
- managed backup/restore process.

A browser preview or Vite dev server is not production. The current local Vite proxy forwards API calls to local FastAPI; no backend/API, worker or broker cloud deployment was made. No paid hosting, external service, or new Supabase project was created.

## Connection roles and migrations

Alembic under `backend/alembic` is canonical. Keep elevated migration role separate from least-privilege API runtime role. Apply only after confirming exact ref, reviewing migration, validating backup/restore and checking current migration/schema state. Supabase-managed `auth`, `storage`, `realtime` schemas must not be altered. Remote direct API DB sessions still require backend tenant authorization; end-user RLS is not automatic.

## Auth URLs and login

Current Auth site URL is `http://localhost:3000`; allowlist is empty. Local Vite runs at `http://localhost:5173`, and code's password recovery callback is `/reset-password`. Confirm callback origins and paths with the project owner, then add only exact approved URLs. No wildcard or invented production domain is included here. No live invitation, login, password reset, refresh, logout, TOTP or JWT test was performed. Keep signup disabled.

## Tokyo vs Europe for Istanbul factories

Europe may provide shorter physical network paths from Istanbul, but no latency was measured. Compare candidates using actual factory ISP/VPN routes and p50/p95 round-trip times for API, DB connection and MQTT, not geographic assumption alone. Obtain data residency/legal guidance, outage/DR/cost analysis and owner approval before creating a separate project or migrating. No region change was made.

## Realtime and Storage

The application uses FastAPI WebSocket; Supabase Realtime health metadata currently reports `db_connected=false` and `replication_connected=false`, although top-level service health is healthy. It is not currently an ERP runtime dependency; do not change the working WebSocket merely because of platform metadata. Storage has not been configured/tested for ERP documents; no bucket or file workflow is claimed.

## Local Compose

`docker-compose.yml` describes a local Postgres/Mosquitto/API/worker/simulator/frontend arrangement, with demo broker/credentials. Docker was unavailable in this environment, so the file was not run. Do not expose anonymous broker or demo config to plant/customer networks.
