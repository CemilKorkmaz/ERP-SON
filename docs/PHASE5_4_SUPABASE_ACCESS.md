# Phase 5.4 — Aday müşteri erişimi ve ilk yönetici

Bu araç sadece Faz 5.3'te hazırlanmış yeni müşteri adayına uygulanır.
Orijinal test projesi ve aktif ortam ref'i engellenir. Aktif .env, deployment,
Gateway EXE ve credential dosyaları değişmez. **Gerçek Supabase kabulü ve
deployment aktivasyonu bu fazda yapılmaz.** Repo kökünde mevcut Python
ortamı ve Faz 5.2 şifreli profilini kullanın.

## 1. Runtime PostgreSQL yetkileri

    python -m backend.scripts.supabase_access factory-a grants
    python -m backend.scripts.supabase_access factory-a grants --apply

Önce PLAN GRANTS <ref>, sonra GRANTS <ref> onayları istenir. Profil parolası
ve aynı aday projenin geçici postgres URL'si gizli istemde alınır.
Runtime rolü önceden oluşturulmuş, login olan ve BYPASSRLS, superuser,
CREATEDB, CREATEROLE, replication, başka role üyelik veya public schema
CREATE yetkisi olmayan erp_runtime olmalıdır. Rol/parola yaratılmaz veya
değiştirilmez. Adayın veritabanı boş ERP şeması olmalı.

- 29 tablo + Alembic revision için SELECT, 13 mevcut backend yazma tablosu
  için INSERT, 3 tablonun yalnız gerekli sütunları için UPDATE, telemetri
  sequence için USAGE. DELETE/TRUNCATE, grant option ve diğer DDL yetkisi
  verilmez.
- Mevcut authenticated RLS politikaları korunur ve anon/authenticated
  yetkileri kontrol edilir. Runtime'a özel 45 işlem politikası eklenir;
  profil INSERT'i platform yönetici yaratamaz, davetli üyelik sadece active
  durumuna geçebilir. Runtime yalnız güvenilir FastAPI sunucusudur;
  doğrudan kullanıcıya veya Gateway EXE'ye verilmez. RLS'deki runtime SELECT
  erişimi proje genelindedir, API tenant/fabrika yetkilerini kontrol etmeye
  devam eder (müşteri başına ayrı proje).
- Etkin tablo, sütun ve sequence yetkileri (PUBLIC/inheritance dahil)
  ve policy seti doğrulanır. Aşırı mevcut yetkiler veya kısmi policy seti
  otomatik düzeltilmez; araç reddeder. Tek transaction, advisory lock ile
  atomik kurulum. Tekrar çalıştırmada exact yetki seti doğrulanır,
  no_changes döner. Faz 5.3 artık bu tanınan runtime policy setini de kabul
  eder, hiçbir migration tekrar uygulanmaz.

## 2. İlk yöneticiye davet

    python -m backend.scripts.supabase_access factory-a invite
    python -m backend.scripts.supabase_access factory-a invite --apply

Plan Auth yazımı yapmaz. INVITE <ref> <email> onayıyla sadece belirtilen
adrese Supabase Auth daveti gönderilir ve Auth UUID raporlanır.
Henüz ERP yönetici erişimi verilmez. E-posta teslimi, SMTP ve redirect
konfigürasyonu yeni Supabase projesinde ayrıca doğrulanmalıdır. Davet
dış Auth işlemi olduğundan DB transaction'ı ile atomik değildir;
invite_status=unknown veya hata halinde Supabase Dashboard'da kontrol edin,
otomatik tekrar gönderim/silme yoktur. Mevcut doğrulanmış Auth hesabına
davet göndermeden doğrudan sonraki adıma geçilebilir.

## 3. E-postası doğrulanmış hesabı ilk ERP yöneticisi yapma

    python -m backend.scripts.supabase_access factory-a bootstrap
    python -m backend.scripts.supabase_access factory-a bootstrap --apply

Davet alan kişi e-posta doğrulamasını tamamladıktan sonra Auth UUID, aynı
e-posta, yönetici adı, şirket adı/slug ve fabrika adı girilir. BOOTSTRAP <ref>
<email> onayı gerekir. UUID/email aynı adaya ait Auth Admin API yanıtıyla
doğrulanır; doğrulanmamış, anonim, silinmiş, yasaklı veya farklı kullanıcı
reddedilir. İlk platform admin profili, ilk şirket ve Europe/Istanbul
varsayılan saat dilimli fabrika, mevcut API'nin tanıdığı 8 tenant role
kodu ve audit kaydı tek transaction içinde oluşturulur.
Mevcut tenant/profile/telemetri dahil herhangi ERP verisi varsa yeniden
bootstrap reddedilir; kullanıcı yükseltme aracı değildir. Commit belirsizse
dashboard üzerinden kontrol edin; kör retry/downgrade yoktur.

Platform admin yalnız bu müşteri projesi içindeki üst yöneticidir.
Mevcut API ayrı kullanıcı davetleri için tenant/fabrika kapsamı ve rol
kuralları uygular; yönetim uçları AAL2 ister. Üretime geçmeden ilk yönetici
için MFA/TOTP kaydı, parola belirleme, AAL2 oturumu ve tenant kapsamı gerçek
cihazla doğrulanmalıdır; bu araç MFA kaydı veya SMTP ayarı yapmaz.
İlk tenant ve fabrika dışında makine, PLC, Gateway token veya sahte
telemetri oluşturulmaz. Permission/role_permissions tabloları API'nin
şu anki kod tabanlı yetki haritası nedeniyle doldurulmaz. Sonraki
müşteri/tenant yönetimi ve kurulum profili aktivasyonu ayrıdır.

## Test

    python -m pytest backend/tests/test_supabase_access.py -q

Sentetik hedef/kimlik kontrolleri, mock Auth GET/POST, yalnız kesin CI
PostgreSQL 17 disposable DB içerisinde gerçek grant/policy, RLS erişimi,
yasaklı güncelleme/silme/anon okuma, yeniden kurulum, fazla yetki reddi ve
rollback. Canlı proje üzerinde e-posta, gerçek Auth veya DB yazımı yoktur.
