# Mimari — Phase 2 kapsamı

## Veri ve uygulama akışı

1. PLC ile gateway arasındaki tek veri toplama yönü OPC UA read'dir. Node ID'ler konfigüre edilir; gerçek PLC adresleri/etiketleri veya tarifler varsayılmaz.
2. Gateway ölçümleri yerel SQLite WAL/full-sync kuyruğuna yazar. HTTP veya MQTT QoS 1 ile iletir; kuyruktan yalnız uygulama ACK'si (backend DB commit sonrası) geldiğinde siler. Aynı message ID yeniden gelirse receipt/unique key ile idempotent kabul edilir.
3. API `DATABASE_URL` üzerinden SQLite/PostgreSQL kullanır. SQLAlchemy modelleri `backend/app/models.py`, canonical history Alembic `backend/alembic` altındadır. Pushed initial revision `fbaabff3dbfd` has a minimal `uq_tags_tenant_id` repair found by a rolled-back live PostgreSQL attempt; tenant-integrity/receipt-binding changes are in follow-up `91485b87d171` after `769f6b8ac412`. Inspect every deployed DB because the pushed revision changed. Existing legacy telemetry is not automatically imported into the current tenant-scoped table. Compose `migrate` service runs `alembic upgrade head`.
4. MQTT worker `v1/{tenant}/{factory}/{gateway}/telemetry` abone olur; strict allowlist/topic/payload identity checks and transaction persistence run before signed HMAC `.../ingestion-ack`. Exact duplicate receipts get signed duplicate ACKs; mismatched or unverified legacy receipt IDs are not ACKed. Gateway validates ACK topic, tenant/factory/gateway, message ID, accepted flag and signature against its pending SQLite queue before deletion. This is unit-tested only; real broker/TLS/ACL/DB E2E remains unverified.
5. API canlı WebSocket'i yalnız ilgili tenant/fabrika kapsamındaki doğrulanmış kullanıcıya yayınlar; MQTT ACK listener, DB'de mevcut kayıtla eşleşen ACK'leri yayınlar.
6. React dashboard yerel/demo modda demo token kullanır; cloud modda Supabase session (publishable key) ile giriş, MFA challenge ve bearer token sağlar.

## Güvenlik sınırları
- Tenant, rol ve fabrika erişim kararları backend `UserContext` üzerinden; frontend filtrelemesi güvenlik sınırı değildir.
- Supabase JWT yalnız ES256/RS256, JWKS `kid`, issuer, audience, expiry/iat/sub doğrulaması sonrası kabul edilir. Uygulama profili, aktif tenant üyeliği ve fabrika erişimi DB'den yüklenir. JWT'nin imzası tek başına müşteri yetkisi değildir.
- PostgreSQL direct connection does not automatically enforce end-user RLS. Revision `769f6b8ac412` is applied to the intended Supabase project; all app tables have RLS and 12 SELECT policies. A simulated authenticated-role SQL isolation test passed and rolled back; real signed JWT/PostgREST behavior remains untested. Backend authorization remains mandatory.
- Gateway credential veritabanında SHA-256 hash olarak tutulur; HTTP token rotation/secret manager setup remains operational work. MQTT production requires TLS, credentials, strict broker topic ACL, allowlisting and per-gateway ACK secrets.
- PLC output/write/control API bulunmaz. Alarm ACK yalnız yazılım kaydıdır, fiziksel alarmı resetlemez.
- Simülatör senaryo kontrolü sadece local/demo ortamına ait olmalıdır; gerçek PLC'ye yönlendirilmemeli ve üretim ağına/İnternet'e açılmamalıdır.

## Veri modeli özeti
29 çekirdek tablo; tenant, profile, role/permission/membership/factory access, factory/production line, gateway, PLC device, machine, tag/tag mapping, telemetry/receipt/latest snapshot, status history, alarm rule/event/ack, enerji, production order/batch, maintenance order/record, notification, audit, gateway health. Birçok ilişki composite tenant/factory FK ile çapraz tenant/fabrika referansını engeller. Cascade davranışı bağımlı operasyon/telemetri kayıtlarında veri saklama gereksinimine göre tekrar gözden geçirilmelidir; production retention/backups henüz tasarlanmadı.

## Çalıştırma topolojileri
- Yerel demo: SQLite API + Vite + OPC UA simulator; `start-demo.sh`/`start-demo.ps1` korunur.
- Compose demo: Postgres, Mosquitto demo, API, ingestion worker, simulator, frontend. Demo parola/token ve anonim broker üretime uygun değildir. Migration servisi API öncesinde başlar.
- Cloud: `APP_ENV=production`, Supabase URL/JWT issuer/audience, PostgreSQL `DATABASE_URL`, broker TLS/ACL and managed secret injection are required. Intended project ref `dycumykhciwzplyiqftz` is in Tokyo. Auth self-signup was disabled remotely after ref confirmation; core/RLS/integrity migrations are applied, with no persistent test rows, user invite, or secret. Site URL is still localhost and redirect allowlist empty.

## Açık mimari riskleri
Gerçek PostgreSQL/Compose/RLS/Auth invite integration has not been run. Backend invite/accept and privileged AAL2 code exists but is not live-tested; a first platform-admin provisioning procedure and actual deployed invite redirect remain open. MQTT worker broker TLS/topic ACL behavior is unmeasured. Simulator isolation, retention, backups, capacity and deployment controls require separate proof.
