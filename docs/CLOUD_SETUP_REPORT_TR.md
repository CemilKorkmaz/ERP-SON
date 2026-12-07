# ERP-SON Supabase gerçek bağlantı kurulumu — Sonuç raporu

**Tarih:** 2026-12-05 UTC  
**Branch:** `arena/4f3d5417-erp-son`  
**Kapsam:** Yalnızca Supabase PostgreSQL/Auth yerel kurulum hazırlığı; yeni ERP özellikleri geliştirilmedi.

## Sonuç

Kurulum sihirbazı ve Windows/macOS başlatıcıları hazırlandı. **Bu oturumda Session Pooler bağlantısı açılmadı ve PostgreSQL rolleri oluşturulmadı.** Pooler hostname, port, kullanıcı/parola, CA dosyası ve API anahtarları bu makineye verilmedi; hiçbir gizli değeri sohbetten istemedim. Böylece parola/anahtar gerektiren işlem yapılmadı.

Supabase connector üzerinden yalnızca okuma yapıldı. Proje listesi `ERP-SON` ref `dycumykhciwzplyiqftz` olduğunu doğruladı. `pg_roles` sorgusunda `erp_runtime` ve `erp_fixture` **bulunmadı** (`row_count=0`). Başka proje üzerinde sorgu veya değişiklik yapılmadı.

### Mevcut DB güvenlik durumu (salt okunur katalog)

- PostgreSQL `17.12.0.002`; önceki migration head `91485b87d171`.
- `public` altında 29 uygulama tablosu var; her birinde RLS etkin ve sahibi `postgres`.
- Uygulama tablolarında `FORCE ROW LEVEL SECURITY` açık değil.
- Mevcut 12 RLS politikası `authenticated` kullanıcıları hedefliyor. `erp_runtime`/`erp_fixture` rolleri mevcut olmadığından bu rollere özel politika da yok.
- Mevcut Auth/PostgREST politikaları değiştirilmedi. Role/GRANT/policy DDL'si çalıştırılmadı.

## Hazırlanan güvenli kurulum

### Interaktif sihirbaz

- `setup-cloud.sh` (macOS) ve `setup-cloud.ps1` (Windows) `backend/scripts/setup_cloud.py` sihirbazını başlatır.
- Kullanıcıdan Dashboard’daki **Session Pooler** hostname/port/database/user, CA sertifika yolu ve project ref onayı alınır. Host ve pooler username ref eki kontrol edilir; `sslmode=verify-full` ve indirilen CA zorunludur.
- DB admin parolası, yeni `erp_runtime`/`erp_fixture` parolaları ve API Secret Key `getpass` ile gizli alınır. Admin parolası `.env.cloud.local` dosyasına yazılmaz. Runtime ve fixture parolaları farklı ve en az 24 karakter olmalıdır.
- Sihirbaz, sadece iki adı geçen rolü `LOGIN`, `NOSUPERUSER`, `NOCREATEDB`, `NOCREATEROLE`, `NOREPLICATION`, `NOBYPASSRLS`, `NOINHERIT` ile oluşturur; bağlantı limiti runtime için 20, fixture için 3'tür.
- Runtime'a uygulama tablolarında DML ve `alembic_version` okuma yetkisi verilir. Fixture'a tüm app tablolarında yalnız şema keşfi için `SELECT`; `INSERT/UPDATE` ise sadece sabit Phase 2.2 tenant/factory/machine/gateway/tag/profile fixture tablolarında verilir. Fixture rolüne `DELETE`, `TRUNCATE`, `CREATE`, rol yönetimi veya `BYPASSRLS` verilmez.
- RLS etkin bırakılır. `erp_fixture` politikaları sadece `phase22-int-tenant-a`, `phase22-int-tenant-b` ve beş sabit sentetik profile e-posta adresini kapsar. Telemetry/receipt tablolarında fixture rolüne DML veya satır politikası verilmez; doğrudan SQL fixture yazımı Gateway telemetry olarak sunulmaz.
- `erp_runtime` için uygulama tablolarına `erp_runtime_trusted_backend` hizmet politikası eklenir. Bu rol son kullanıcı rolü değildir: doğrudan SQL bağlantısına Supabase JWT claim'leri otomatik eklenmediği için bu güvenilir servis rolü app tablolarını okuyup yazabilir; **tenant/factory yetkilendirmesi yine FastAPI tarafından uygulanmalıdır**. Runtime DSN sadece API process'ine verilir; frontend'e aktarılmaz. `BYPASSRLS` kapalı kalır ve `authenticated` kullanıcıların mevcut RLS politikaları değiştirilmez.
- Mevcut `.env.cloud.local` varsa sihirbaz onu **silmez veya üzerine yazmaz**; önce güvenli bir yedek alıp dosyayı kullanıcı kendi yönettiği yerde taşımalıdır. Sihirbaz başarıyla rol işlemlerini yaptıktan sonra `.env.cloud.local` dosyasını oluşturur ve POSIX'te `0600`, Windows'ta kullanıcı ACL'si uygular.
- Dosya yazıldıktan sonra `backend/scripts/cloud_preflight.py` otomatik çalışır. Başarısız preflight'ta servis başlatılmaz.

### Önemli RLS sınırı

Bu tasarımda `erp_runtime` veritabanı rolü güvenilir backend servis kimliğidir; tek başına kullanıcı bazlı RLS sağlamaz. API'nin gerçek kullanıcı izolasyonu doğrulanmış JWT ve mevcut backend tenant/factory kontrollerine dayanır. Supabase Data API'de `authenticated` rolü için var olan kullanıcı-claim RLS kuralları ayrı kalır. Bu nedenle runtime DSN kesinlikle Vite/browser'a konmamalı; runtime parolası sızarsa ilgili API rolü tüm uygulama tablolarına erişebileceği için parola güvenli tutulmalıdır.

## Secret Key desteği kontrolü

Kodda eski `SUPABASE_SERVICE_ROLE_KEY` iki yerde kullanılıyordu: sunucu tarafı davet endpoint'i ve sentetik Auth provisioning script'i. Yeni `backend/app/supabase_keys.py` ile artık:

1. `SUPABASE_SECRET_KEY` (`sb_secret_...`) varsa önceliklidir.
2. Yalnızca geriye dönük uyumluluk için `SUPABASE_SERVICE_ROLE_KEY` fallback olarak kalır.
3. `scripts/cloud_demo.py` bu anahtarları yalnız FastAPI process'ine aktarır; `VITE_*` anahtarı olarak hiçbir zaman kullanmaz.
4. `.env.cloud.example` yeni Secret Key değişkenini gösterir; gerçek değer eklenmemiştir.

Supabase API-key envanterinde yeni formatta publishable ve Secret Key kayıtları olduğu, ayrıca legacy `service_role` anahtarı bulunduğu görüldü. Değerler rapora/koda kopyalanmadı ve kullanılmadı. **Connector'ın salt-okunur anahtar listelemesi legacy `service_role` değerini yanıt içinde hassas biçimde döndürdü.** Anahtar burada tekrarlanmamıştır; yanıtın erişim kapsamı uygun değilse Dashboard üzerinden rotasyon/revokasyon değerlendirin. Bu oturumda anahtar oluşturulmadı, güncellenmedi veya silinmedi.

## Gerçek çalışma durumu ve doğrulama

- `setup_cloud.py` bu sandbox'ta **çalıştırılmadı**; dolayısıyla bağlantı, rol DDL'si, GRANT, policy oluşturma, `.env.cloud.local` yazma ve otomatik preflight sonucu yoktur.
- Önceki yerel denemede `DATABASE_URL` unset olduğu için cloud preflight bağlantıdan önce çıkmıştı. Şu anda kullanıcının indirdiği dosya/Pooler adresi bu workspace'te yok.
- Proje üzerinde hiçbir DB değişikliği yapılmadı.
- Son yerel doğrulama: `pytest -q` **31 passed, 1 skipped** (remote preflight opt-in skip, 4.20s); `compileall`, `git diff --check` ve frontend TypeScript/Vite build başarılı. Vite 500 kB üstü JS chunk uyarısı verdi.
- Sihirbaz/Secret Key uygulaması commit `d6048f7822f0e9a38d498b6cf31deac2e3463db5` olarak push edildi; exact SHA için GitHub CI run `47764599258` başarılı. Bu CI DDL'yi Supabase'e uygulamaz; yalnız kurulum kodu, pytest ve frontend build'i doğrular.
- Windows/macOS sihirbazları gerçek işletim sistemlerinde çalıştırılmadı. Pooler, RLS DDL ve otomatik preflight remote olarak uygulanıp çalıştırılmadı.

## Çalıştırma adımları

Ön koşul: Python 3.11+; bağımlılıklar kurulu olsun. `.env.cloud.local` dosyasını **önceden oluşturmayın**; sihirbaz kendisi güvenli şekilde yazar. Supabase connector/Dashboard'da işlemden hemen önce project ref'in `dycumykhciwzplyiqftz` olduğunu yeniden doğrulayın.

### macOS

Önce authorized project ref'i Supabase connector `list_projects` çıktısında yeniden doğrulayın. Sonra repo kökünde:

```bash
cd /path/to/ERP-SON
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r backend/requirements.txt
bash setup-cloud.sh
```

Sihirbazda Session Pooler hostname/port/database/user, CA sertifika dosya yolu, DB admin parolası, yeni rol parolaları, publishable key ve yeni `sb_secret_...` değeri yerel terminalde girilir. Parolalar/Secret Key gizli prompt'tadır. Sihirbaz `.env.cloud.local` dosyasını kendisi üretip `cloud_preflight.py`'yi otomatik çalıştırır. **Yalnız `Preflight passed` başarılıysa DB bağlantı kurulumu tamamlandı sayılır.**

### Windows PowerShell

Önce aynı şekilde project ref'i yeniden doğrulayın. Repo kökünde:

```powershell
Set-Location C:\path\to\ERP-SON
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend\requirements.txt
.\setup-cloud.ps1
```

Aynı wizard adımlarını takip edin. Terminalde `Preflight passed` gelmeden Gateway/API/UI başlatmayın. Bu istek kapsamında fixture seed, Auth-user provisioning veya cloud demo başlatma çalıştırılmaz; bunlar sonraki ayrı doğrulama kapılarıdır.

## Raporlanan test/CI ve sonraki adım

`pytest -q`: **31 passed, 1 skipped**; skipped test remote PostgreSQL preflight (opt-in; bu ortamda DSN yok). `compileall`, `git diff --check`, frontend TypeScript/Vite build başarılı; Vite >500 kB chunk advisory verdi. CI run `47764599258` exact commit `d6048f7822f0e9a38d498b6cf31deac2e3463db5` için geçti.

Sonraki adım kullanıcı bilgisayarında `setup-cloud.sh` veya `setup-cloud.ps1` çalıştırmak; Session Pooler bağlantısı, CA, parola ve API Secret Key değerlerini sadece sihirbazın yerel prompt'larına girmek ve `Preflight passed` sonucunu görmek. Bu rapor hazırlık ve salt-okunur katalog bulgularını kaydeder; gerçek cloud bağlantısı başarılı olmuş gibi yorumlanmamalıdır.
