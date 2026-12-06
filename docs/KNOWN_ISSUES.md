# Bilinen sorunlar ve doğrulanmamış alanlar

Güncelleme: 2026-12-05.

## Güvenlik / erişim
- ERP için ayrılmış yeni Supabase `ERP-SON` projesi kullanıcı tarafından teyit edildi (ref `dycumykhciwzplyiqftz`). Proje servisleri üst seviyede healthy; ancak `public` tabloları/migration geçmişi boş ve bu çalışma sırasında hiçbir migration, Auth, RLS, secret veya veri değişikliği yapılmadı.
- Cloud Auth UI ve backend JWT doğrulayıcı kodlandı; gerçek Supabase login/JWKS/token yenileme test edilmedi. Yeni projede self-signup açık (`disable_signup:false`), email auto-confirm kapalı, TOTP enroll/verify açık; MFA zorunluluğu kanıtlanmadı. Site URL localhost:3000, redirect allowlist boş. Cloud kullanımı için schema migration, `profiles`/tenant membership/factory_access provision, callback URL, invite-only Auth ayarı ve MFA policy kararı gerekir.
- Backend kullanıcı yetkileri var; platform admin provisioning, kullanıcı daveti/üyelik yönetim API'si henüz yoktur. SQL Console ile elle rol atamasını desteklenen bir kurulum adımı gibi kabul etmeyin.
- PostgreSQL bağlantısı RLS anlamına gelmez. Backend authorization zorunludur; Supabase istemci erişimi veya PostgREST doğrudan kullanımına RLS policy gerekir. RLS yazılıp gerçek projede test edilmedi.
- Gateway token HTTP başlığında aktarılır; TLS/rotasyon/secret manager kurulumu ve üretim credential lifecycle'ı yapılmadı. DB'de hash tutulur.
- Compose Mosquitto broker, `mosquitto-demo.conf` ile anonim/demo çalışır. İnternete veya fabrika/üretim ağına açmayın. Gerçek MQTT user/password, TLS ve gateway başına topic ACL kurulup E2E testi yapılmadı.
- Yerel demo `APP_ENV=local/demo/test` token'ları statiktir; üretim kimlik bilgisi değildir.

## Veri/özellik
- 29 tablo ve temel API iş akışları var; ERP/MES stok/kalite/sipariş/iş emri modülleri uçtan uca tamamlanmadı.
- Alarm olayları yalnız seçili boolean `alarm_active`, `fault` ve `*_alarm` alanlarının kenarlarından üretilir. Genel konfigüre alarm rule evaluator, severity policy ve olay korelasyonu yoktur.
- DB tutma/retention, partitioning, backup/PITR, audit log immutable saklama ve yük/performans hedefleri tanımlanmadı.
- Telemetry `ondelete=CASCADE` veri silme etkileri ve üretim saklama mevzuatı gözden geçirilmeli; canlı veri üzerinde migration denemesi yok.
- `MachineLatestValue` son snapshot'ı idempotent tekilleştirilir; eşzamanlı alarm state yarışları için gerçek PostgreSQL concurrency/load test yok.
- SQLite yerel demo, Postgres offline SQL migration üretimi doğrulandı; canlı Postgres upgrade/downgrade yok.

## Operasyon / dağıtım
- Bu ortamda Docker CLI bulunmadığından Compose config/up test edilmedi. Dockerfile ve migration service henüz build edilmedi.
- Faz 2 sonrasında MQTT → worker → gerçek Postgres commit → gateway application ACK zinciri E2E koşulmadı. Phase 1 HTTP store-and-forward ACK testi MQTT kanıtı değildir.
- Frontend build başarılı ama JS 576.36 kB minified chunk uyarısı var; code splitting yapılmalı.
- Windows installer/EXE veya saha servisi oluşturulmadı. Windows CI/runner/build/çalıştırma kanıtı yok.
- Siemens/başka fiziksel PLC ile bağlantı ve read-only güvenlik testi yapılmadı; yalnız simülatör var.
- Yeni Supabase projesinin Realtime üst düzey health durumu healthy raporlandı ancak metadata `db_connected:false` ve `replication_connected:false` diyor; Realtime feature validation öncesi açıklığa kavuşturulmalı.
