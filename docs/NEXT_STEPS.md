# Önerilen sonraki işler

Sıralama güvenlik ve gerçek minimum çalışan ürünü önceliklendirir.

## P0 — Onay ve güvenli bulut altyapısı
1. ERP-SON Supabase projesinin ERP için ayrıldığı kullanıcı tarafından doğrulandı. Ref `dycumykhciwzplyiqftz`; health üst seviyede healthy, fakat Realtime bağlantı metadata'sı false. Dashboard'daki GitHub link durumu connector ile teyit edilemiyor.
2. `public` schema/migration history boş; repository Alembic revizyonunu gözden geçirip kullanıcı onayıyla bu dedicated test projesine uygula. Bu işlem 29 uygulama tablosu yaratır; canlı/prod uygulama veya kullanıcı verisi yaratma hedeflenmiyor.
3. Auth self-signup açık (`disable_signup:false`), email auto-confirm kapalı, TOTP enroll/verify açık; redirect allowlist boş ve site URL localhost:3000. Invite-only ve MFA policy ayarlarını karar/onay sonrası yap; `APP_ENV`, URL/issuer/audience ve redirect URL'leri ayarla.
4. Gizli anahtarlar server secret manager/CI secret olarak girilsin; broker TLS ve gateway ACL ayarlansın. Publishable key dışında frontend'e sır konmasın.
5. Migration öncesi izole DB doğrulaması tamamlandı; gerçek projeye migration'dan sonra backup/restore ve RLS testleri planlanmalı.
5. Güvenli admin provisioning/invite akışı ekle: Supabase user id → profile → tenant membership/role → factory access transaction/audit; tenant yöneticisinin kendi yetkisini yükseltmesi engellensin.
6. RLS policy'leri ve API authorization birlikte test edilsin; service-role anahtarını browser'a koymayın. Postgres bağlantısı tek başına RLS sağlamaz.

## P1 — Mesajlaşma ve saha güveni
1. Compose'u Docker bulunan CI/izole ortamda build/up et; API/worker için migration dependency ve healthcheck doğrula.
2. Mosquitto demo yerine TLS, broker users, per-gateway topic ACL ve secret rotation yapılandır; anonymous listener'ı kapat.
3. Gateway MQTT end-to-end: simüle OPC UA → yerel queue → QoS1 → worker DB commit → application ACK → queue delete. Broker/DB outage, duplicate, invalid topic/token, reconnect ve reboot senaryoları ekle.
4. Gerçek PostgreSQL üzerinde birden çok tenant/FK ihlal, migration, concurrent duplicate ve transaction rollback testlerini yap.
5. Ölçüm timestamp/quality/schema limitleri, boyut/rate limit, retention/partition/backup ve health/readiness politikaları belirle.
6. Gerçek PLC pilotu yalnız read-only, ağ segmentasyonu, configurable Node ID, risk değerlendirmesi ve tesis onayıyla; hiçbir write/control.

## P2 — Ürün kapsamı ve dağıtım
1. Profil/tenant/factory seçim UI'si, yetki kontrollü kullanıcı ve fabrika yönetimi, sayfalama/filtreleme ve API hata durumlarını tamamla.
2. Alarm rule evaluator, alarm severity, acknowledgement/audit UX ve yeniden açılma politikası için domain kararı/test yaz.
3. MES, üretim emri, bakım, enerji ve raporları ancak her biri çalışan API, migration, auth test ve kullanıcı akışıyla sırayla ekle.
4. Dashboard bundle code splitting; access token refresh/401 handling; responsive/E2E test.
5. Windows build'i Windows runner'da üret; EXE build kanıtını çalıştırma/smoke testinden ayrı raporla. Gateway konfigürasyonu ve sırlarını EXE içine gömme.

## Çıkış kriterleri
- Tüm testler/CI geçer ve yeni kanıt bu dokümana eklenir.
- MQTT durable ACK ve gerçek Postgres davranışı gösterilmeden telemetry cloud E2E tamamlandı denmez.
- Proje scope onayı ve izole test DB kanıtı olmadan Supabase değişikliği yapılmaz.
- Fiziksel PLC write fonksiyonu, public broker veya gerçek Windows/PLC başarı iddiası yoktur.
