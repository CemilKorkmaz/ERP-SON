# Mimari — Phase 2 kapsamı

## Veri ve uygulama akışı

1. PLC ile gateway arasındaki tek veri toplama yönü OPC UA read'dir. Node ID'ler konfigüre edilir; gerçek PLC adresleri/etiketleri veya tarifler varsayılmaz.
2. Gateway ölçümleri yerel SQLite WAL/full-sync kuyruğuna yazar. HTTP veya MQTT QoS 1 ile iletir; kuyruktan yalnız uygulama ACK'si (backend DB commit sonrası) geldiğinde siler. Aynı message ID yeniden gelirse receipt/unique key ile idempotent kabul edilir.
3. API `DATABASE_URL` üzerinden SQLite/PostgreSQL kullanır. SQLAlchemy modelleri `backend/app/models.py`, migration `backend/alembic` altındadır. Phase 1 SQLite `telemetry` tablosu varsa ilk migration onu kayıp olmadan `legacy_telemetry_archive` adıyla saklar; eski satırlar yeni tenant-composite FK'li canlı tablonun içine otomatik taşınmaz ve ayrı veri eşleme kararı gerektirir. Compose `migrate` servisi `alembic upgrade head` çalıştırır.
4. MQTT worker `v1/{tenant}/{factory}/{gateway}/telemetry` abone olur; geçerli ve kalıcı DB commit sonrası `.../ingestion-ack` yayınlar. QoS 1 tekrarları beklenir; message ID tekrarı duplicate ACK ile onaylanır. Gerçek broker/DB E2E doğrulaması henüz yoktur.
5. API canlı WebSocket'i yalnız ilgili tenant/fabrika kapsamındaki doğrulanmış kullanıcıya yayınlar; MQTT ACK listener, DB'de mevcut kayıtla eşleşen ACK'leri yayınlar.
6. React dashboard yerel/demo modda demo token kullanır; cloud modda Supabase session (publishable key) ile giriş, MFA challenge ve bearer token sağlar.

## Güvenlik sınırları
- Tenant, rol ve fabrika erişim kararları backend `UserContext` üzerinden; frontend filtrelemesi güvenlik sınırı değildir.
- Supabase JWT yalnız ES256/RS256, JWKS `kid`, issuer, audience, expiry/iat/sub doğrulaması sonrası kabul edilir. Uygulama profili, aktif tenant üyeliği ve fabrika erişimi DB'den yüklenir. JWT'nin imzası tek başına müşteri yetkisi değildir.
- PostgreSQL bağlantısı otomatik olarak RLS zorlamaz. Bu tasarımda API backend authorization gereklidir; Supabase hosted PostgreSQL'de RLS politikaları ayrıca tasarlanıp test edilmelidir.
- Gateway credential veritabanında SHA-256 hash olarak tutulur; HTTP ingestion token sabit süreli değildir ve operasyonel rotasyon/secret manager kurulumu gerekir. MQTT broker topic ACL/TLS ve gateway başına kimlik doğrulama üretimde zorunludur.
- PLC output/write/control API bulunmaz. Alarm ACK yalnız yazılım kaydıdır, fiziksel alarmı resetlemez.
- Simülatör senaryo kontrolü sadece local/demo ortamına ait olmalıdır; gerçek PLC'ye yönlendirilmemeli ve üretim ağına/İnternet'e açılmamalıdır.

## Veri modeli özeti
29 çekirdek tablo; tenant, profile, role/permission/membership/factory access, factory/production line, gateway, PLC device, machine, tag/tag mapping, telemetry/receipt/latest snapshot, status history, alarm rule/event/ack, enerji, production order/batch, maintenance order/record, notification, audit, gateway health. Birçok ilişki composite tenant/factory FK ile çapraz tenant/fabrika referansını engeller. Cascade davranışı bağımlı operasyon/telemetri kayıtlarında veri saklama gereksinimine göre tekrar gözden geçirilmelidir; production retention/backups henüz tasarlanmadı.

## Çalıştırma topolojileri
- Yerel demo: SQLite API + Vite + OPC UA simulator; `start-demo.sh`/`start-demo.ps1` korunur.
- Compose demo: Postgres, Mosquitto demo, API, ingestion worker, simulator, frontend. Demo parola/token ve anonim broker üretime uygun değildir. Migration servisi API öncesinde başlar.
- Bulut: `APP_ENV=production`, Supabase URL/JWT issuer/audience, PostgreSQL `DATABASE_URL`, broker TLS/ACL ve yönetilen secret injection gerekir. Kullanıcı ERP-SON Supabase projesinin amacını doğruladı; ancak proje bu kod dalına bağlanmadı ve schema/Auth/secret değişikliği yapılmadı.

## Açık mimari riskleri
Gerçek PostgreSQL/Compose entegrasyonu çalıştırılmadı; MQTT worker şu anda topic/gateway allowlist ile konfigüre edilir ve broker ACL'ye güvenir. Cloud tenant kullanıcı provision/invite/admin API'si tamamlanmamıştır. Simülatör API'si ve gerçek üretim ortamı izolasyonunu deploy config seviyesinde ayrıca kanıtlamak gerekir.
