# Cloud deployment and local-to-Supabase development

No VPS or paid service is required for Phase 2.2 local development. The intended hybrid arrangement is local simulator/Gateway/SQLite/FastAPI/Vite with remote Supabase PostgreSQL/Auth. It has not yet been connected end-to-end.

## Current blocker

A read-only SQLAlchemy preflight was run with the correct project reference/URL but stopped before a connection because `DATABASE_URL` was unset. No local cloud settings file/credentials exist. Supabase Auth update response set local Site URL/allowlist; subsequent management API read failed 502, so verify in Dashboard. No telemetry or test users were created.

## New local scripts

Use `.env.cloud.example` as a template for ignored `.env.cloud.local`. Set exact project ref, URL, issuer/audience, host copied from Supabase Connect, CA-verified runtime DSN and public frontend key. Keep the fixture DSN/service role/test passwords separate and never expose them to Vite. Run idempotent fixture and Auth setup, then `start-cloud-demo.ps1` (Windows) or `bash start-cloud-demo.sh` (macOS/Linux). The supervisor starts simulator, API, frontend and HTTP Gateway only after database preflight; it does not start MQTT.

These are prepared scripts, not cloud-tested deployment. Avoid a superuser API runtime. A separate continuous FastAPI service, worker, MQTT broker, hosting/reverse proxy and secret management will be needed for production; no such deployment was made.

## GitHub manual cloud check

`.github/workflows/phase22-cloud-preflight.yml` is manual and read-only. It runs only when the dispatch input and `ERPSON_CLOUD_TEST_ENABLED` repository variable are enabled and environment secrets contain the exact expected DB host plus restricted TLS DSN. Without those it reports skipped/blocked and creates no data.

## Region

Existing database is Tokyo `ap-northeast-1`. No Istanbul RTT or Europe comparison was measured. No project/region change was made; obtain actual factory p50/p95 latency and data residency review before reconsidering.
