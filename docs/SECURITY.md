# Güvenlik ve deployment sınırları

## Mevcut uygulama kontrolleri
- Supabase access token imzası JWKS üzerinden `ES256`/`RS256`, `kid`, issuer, audience, expiry/iat ve subject ile doğrulanır. HS256 kabul edilmez.
- Aktif kullanıcı profili/tenant üyeliği/tenant aktifliği/fabrika erişimi PostgreSQL/SQLite uygulama tablolarından alınır. JWT custom claim'leriyle tenant yetkisi belirlenmez.
- API machine/history/alarm/factory liste ve ACK uçlarında tenant/factory filtresi uygular; başka tenant machine history gizli 404 döndürür. WebSocket publish aynı erişim context'ini kullanır.
- Gateway credential hash olarak saklanır; HTTP ingestion `X-Gateway-Token` constant-time compare ile kontrol edilir. Yerel demo credential'ları sabit örnektir, gerçek güvenlik değildir.
- Telemetry `message_id` receipt ile idempotenttir; duplicate kalıcı kayıt yapmadan ACK edilebilir. Queue yalnız uygulama kabul ACK'sinden sonra silinir.
- API'de fiziksel PLC write/control ucu yoktur. Alarm onayı yalnız DB kaydıdır ve `machine_alarm_reset:false` döner.

## Üretimde zorunlu operasyonlar
1. `APP_ENV=production` kullanın; demo token ve demo seed'i kapalı tutun.
2. Sunucu sırlarını secret manager'dan verin: Postgres/DATABASE_URL, Supabase server URL/JWT issuer, gateway credentials, MQTT broker credentials. Repository/EXE/frontend/docs içine koymayın.
3. HTTPS, MQTT TLS, broker anonymous access kapalı, gateway başına broker user ve dar topic ACL uygulayın. Demo Mosquitto conf üretim için uygun değildir.
4. Supabase signup kapalı/invite-only ve MFA enforcement kararını dedicated ERP projesinde verin. Şu anda proje scope'u onaysız; Auth setting değiştirilmedi.
5. Tenant membership, role ve factory access yönetimini güvenli, audit edilen admin akışıyla provision edin. Cloud JWT geçerli olsa bile profile/membership bulunmazsa API reddeder.
6. PostgreSQL direct connection RLS'yi kendiliğinden enforce etmez. Backend authorization korunmalı; Supabase Data API/PostgREST/anon client erişimi kullanılacaksa RLS policy'leri ayrıca yazılıp saldırı testine tabi tutulmalı.
7. Migration öncesi yedek, restore provası, retention, audit saklama ve rollback planı oluşturun. Canlı DB migration testi yoktur.
8. Gateway PLC Node ID'leri sahaya özgü ve kullanıcı tarafından onaylı olmalı; read-only firewall/ACL ve ağ segmentasyonu kurun. PLC'yi internete açmayın.
9. Simulator endpoints yalnız izole local/dev/demo ortamında. Üretim ingress/port mapping'den çıkarın ve üretim PLC'ye yönlendirmeyin.

## Açık test boşlukları
Yeni Supabase projesinin metadata/schema/Auth ayarları salt-okunur sorgulandı; `public` ERP tablosu yok. Gerçek token/login, RLS, broker ACL/TLS, production secret rotation, brute-force/rate limiting, DB backup/restore, MQTT/Postgres E2E, real PLC read-only validation yapılmadı. Yerel 17 test bu kontrollerin yerine geçmez.
