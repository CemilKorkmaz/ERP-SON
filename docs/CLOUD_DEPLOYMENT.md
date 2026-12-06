# Bulut dağıtımı — hazırlık / doğrulanmamış

Bu depo cloud-ready production deployment iddiasında değildir. Kullanıcı yeni ve ERP'ye ayrılmış `ERP-SON` Supabase projesini doğruladı (ref `dycumykhciwzplyiqftz`, region `ap-northeast-1`, PostgreSQL 17.12). Bu projede yapılan son kontroller salt-okunurdu: servis health, Auth config, migration listesi ve public/auth tablo isimleri sorgulandı. Uzak schema/Auth/secret/data değişikliği yapılmadı. GitHub repository bağlantısının Supabase Dashboard tarafındaki durumunu mevcut connector aracıyla doğrulayamıyorum.

## Gerekli sunucu ortamı
- `APP_ENV=production`
- `DATABASE_URL=postgresql+psycopg://...` (secret manager, TLS policy/egress).
- `SUPABASE_URL` veya `SUPABASE_JWT_ISSUER=https://<project>.supabase.co/auth/v1`; `SUPABASE_JWT_AUDIENCE=authenticated`.
- `MQTT_HOST`, TLS-enabled broker, private `MQTT_USERNAME/PASSWORD`, CA path, broker per-gateway topic ACL.
- Gateway token credentials secure provisioning/rotation; production secret değerleri `.env`/Git'e commit edilmez.

Frontend build sırasında yalnız `VITE_APP_ENV=cloud`, `VITE_SUPABASE_URL`, `VITE_SUPABASE_PUBLISHABLE_KEY` verilir. Secret/service-role/database key frontend bundle'a kesinlikle verilmez.

## DB migration
Önce izole boş test database ve backup/restore ile deneyin:
```bash
export DATABASE_URL='postgresql+psycopg://...'
alembic upgrade head
alembic current
```
Compose demo'da `migrate` one-shot servis `alembic upgrade head` çalıştırır. Bu komut canlı database'de bu çalışmada çalıştırılmadı; Docker Compose da Docker CLI yokluğundan doğrulanmadı. Production migration için approval, maintenance window, schema diff review, backup, rollback/recovery runbook şart.

## Son salt-okunur proje kontrolü
- Proje `ACTIVE_HEALTHY`; Auth, DB, Pooler, Realtime, REST ve Storage üst seviye health healthy raporladı.
- Realtime metadata içinde `db_connected:false` ve `replication_connected:false` görüldü; Realtime gerçek kullanım öncesi ayrıca incelenmeli.
- PostgreSQL `public` şemasında uygulama tablosu yok; Supabase migration history boş; DB branches listesi boş.
- Auth'ta `disable_signup:false` (self-signup açık), `mailer_autoconfirm:false` (auto-confirm kapalı), email auth açık. TOTP enroll/verify desteği açık; bu tek başına kullanıcı bazlı MFA zorunluluğunu kanıtlamaz. Site URL localhost:3000 ve redirect allowlist boş görünüyor; gerçek UI callback URL'leri kurulmalı.

## Supabase tarafı: bekleyen iş
Auth user `auth.users.id` ile `profiles.id` provision edilmeli; ardından tenant membership, role, factory access. Yönetim/invite API'si henüz yok. Invite-only signup, email verification, MFA policy, JWT audience/issuer gerçek project ayarlarında onayla. RLS gerekli ise direct/PostgREST erişimleri için ayrı SQL policy yazıp positive/negative tenant testleri yap. Backend authorization'ı kaldırma: direct PostgreSQL bağlantısı RLS'yi otomatik etkinleştirmez.

## Demo Compose uyarısı
`docker-compose.yml`, local demo parola varsayılanı ve anonymous Mosquitto demo config kullanır; yalnız developer loopback ağı. İnternete, plant network'e veya customer tenant'larına sunmayın. Compose health/security/scale/load test yok; Docker CLI bulunmayan ortamda çalıştırılmadı.
