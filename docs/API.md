# API özeti (Phase 2)

Base: FastAPI, `backend/app/main.py`. Swagger yerelde `/docs`. Uçlar demo/yerel test içindir; production access token ancak Supabase config ve DB provisioning tamamlanınca kullanılabilir.

## Kimlik doğrulama
- Kullanıcı REST: `Authorization: Bearer <Supabase access token>`; yerel/demo modda `.env.example` demo bearer token'ları.
- Gateway REST: `X-Gateway-Token: <gateway secret>`; token hash'i gateway registry ile eşleşmelidir (local demo allowlist).
- WebSocket: `/api/ws/telemetry?token=<access token>`; URL query token erişim loglarında sızabilir, prod reverse proxy logging scrub/short-lived session token kararı gerekir. Tercihen secure cookie/subprotocol tasarımı.

## Uçlar
- `GET /health` — DB bağlantı `SELECT 1`.
- `POST /api/telemetry/ingest` — gateway payload doğrulama ve durable insert/duplicate ACK.
- `GET /api/tenants` — yalnız erişilebilir tenant'lar; `POST` yalnız platform admin.
- `GET /api/factories` — tenant/factory scope; `POST` factory management izni.
- `GET /api/machines` — erişilebilir tenant/factory'lerin son telemetry snapshot'ı.
- `POST /api/machines` — machine management + factory access.
- `GET /api/telemetry/history?machine_id=...&limit=300` — machine access; limit 1–5000, yetkisiz/nonexistent machine aynı 404.
- `GET /api/alarms` — erişilen fabrika alarmları.
- `POST /api/alarms/{alarm_id}/acknowledge` — role permission ile yazılım ACK + audit; PLC reset etmez.
- `WS /api/ws/telemetry?token=...` — yetkili tenant/fabrika live updates.

## Telemetry v1 payload
`schema_version:1`, UUID `message_id`, `tenant_id`, `factory_id`, `gateway_id`, `machine_id`, timezone-aware `timestamp`, optional `gateway_received_at`, `source` (`simulation|opcua|unknown`), `quality` (`GOOD|UNCERTAIN|BAD`), JSON object `values`. Extra root keys yasaktır. Uygulama-level `accepted/message_id/duplicate` ACK DB kalıcılığını belirtir.

## MQTT
Broker topic şeması `v1/{tenant}/{factory}/{gateway}/telemetry`, ACK `.../ingestion-ack`, QoS 1. Broker ACL demo Compose'da anonymous; bu bir production örneği değildir. MQTT path'i şu an gerçek E2E doğrulanmadı.

Bu API listesi üretim readiness iddiası değildir. Yetki modeline yeni uç eklendiğinde tenant/factory testleri ekleyin.

## Phase 2.2 live test durumu

Cloud HTTP transport için `backend/scripts/cloud_preflight.py` ve güvenli local supervisor eklendi. FastAPI→Supabase SQLAlchemy bağlantısı **henüz kurulmadı**: runtime `DATABASE_URL` yoktu ve preflight ağ erişiminden önce durdu. Bu yüzden gateway token, receipt/telemetry/snapshot insert veya authenticated dashboard akışı canlı olarak doğrulanmadı. Local build/unit tests bir E2E kanıtı değildir. Canlı devam için exact project Connect host/CA ve non-superuser runtime DSN'yi `.env.cloud.local` içine güvenle sağlayıp önce preflight çalıştırın.
