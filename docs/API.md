# API özet sözleşmesi

OpenAPI UI: `/docs`.

## Health

`GET /health` → `{"status":"ok","database":"connected"}`; endpoint runs a `SELECT 1` probe and returns HTTP 503 when DB is unreachable.

## Telemetry ingestion

`POST /api/telemetry/ingest` requires `X-Gateway-Token`. Body schema includes `schema_version=1`, `message_id` UUID, `tenant_id`, `factory_id`, `gateway_id`, `machine_id`, timezone-aware UTC source `timestamp`, optional `gateway_received_at`, source (`simulation|opcua|unknown`), `values` object, quality (`GOOD|UNCERTAIN|BAD`). Identity must exist in configured `AUTHORIZED_GATEWAYS` with matching token. Success: `accepted`, `duplicate`, `message_id`. Duplicate UUID is idempotent and returns accepted duplicate response.

MQTT topic `v1/{tenant_id}/{factory_id}/{gateway_id}/telemetry`; worker enforces allowlist and identity equality. It publishes same app response to `/ingestion-ack` only after DB persist/duplicate detection succeeds. Malformed/unauthorized records are logged and not ACKed.

## User reads

`Authorization: Bearer <demo token>` required: `GET /api/machines`, `/api/telemetry/history?machine_id=...&limit=...`, `/api/alarms`. Demo users are scoped to `demo-tenant`; unconfigured identities get 401. This is a demo authorization model, not production user/session handling.

## WebSocket

`/api/ws/telemetry?token=<demo bearer>` transmits `{"type":"telemetry","data":...}` for newly committed records. REST history/latest read is the reconnect snapshot. WebSocket clients are scoped to the tenant in their demo token; messages for other tenants are not broadcast to them. The demo token model is not production identity/session management.

## Simulator control (simulator API port 8001)

`GET /api/simulator/machines`, `POST /api/simulator/machines/{id}/scenario`, `POST /api/simulator/machines/{id}/events`. These endpoints live on isolated simulator service, are not remote machine commands, and must not be exposed in production. `SIM_CONTROL_ENABLED=false` is intended to disable the OPC UA simulator lifecycle; deploy simulator service only in demo/test.
