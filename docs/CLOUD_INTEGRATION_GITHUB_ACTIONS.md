# GitHub Actions ile güvenli Supabase entegrasyon testleri

## Kapsam ve güvenlik sınırı

Yeni `.github/workflows/cloud-integration.yml` yalnızca `workflow_dispatch` ile, korumalı `supabase-integration-test` environment'ında çalışır. Normal push ve pull request workflow'ları bu environment'ı kullanmaz ve Supabase secret'larını almaz. Bulut hedefi sabit `dycumykhciwzplyiqftz` project ref'idir; kod başka projeye karşı çalışmayı reddeder.

Bulut işi önce TLS doğrulaması, `erp_runtime` rolü, migration revision ve uygulama şeması için read-only preflight yapar. Bulut yazma seçeneği ayrıca 600 saniyelik doğrudan HTTP/API telemetri benchmark'ıdır; yalnız `phase22-int-tenant-a` içindeki ayrı `phase231-ci-factory-a` / `phase231-ci-gateway-a` ve üç yeni CI machine ID'sine gider. Bunlar bir defa owner'ın açıkça çalıştırdığı `backend/scripts/seed_phase231_ci_fixture.py` ile hazırlanır; mevcut Phase 2.2 Mac factory/gateway/machine kayıtları ve Mac Gateway SQLite kuyruğu kullanılmaz veya değiştirilmez. CI gateway heartbeat'i son 120 saniyede görülürse benchmark yazmadan durur.

Bu iş, **OPC UA → Gateway → SQLite → Supabase uçtan uca performans testi değildir**. Doğrudan API benchmark'ı o yolun yerine geçmez; Supabase üzerinde 3,500-history+live fairness, Gateway SQLite restart/connection-interruption queue drain ve gerçek MQTT broker/application ACK henüz çalıştırılmaz. Workflow'un secret kullanmayan yerel regression işi disposable PostgreSQL'de backlog/fairness testlerini, OPC UA simülatörünü, Gateway SQLite restart/ACK ve MQTT ACK logic testlerini çalıştırır; bunlar gerçek bulut/broker sonuçları değildir.

Playwright seçeneği gerçek Supabase Auth ile Chromium'da sentetik tenant A hesabını açıp ERP ekranının çizildiğini sınar; bu bir render p50/p95 ölçümü değildir. A/B Auth smoke seçeneği gerçek Supabase password-grant/JWT ve tenant izolasyonunu `/api/tenants` üzerinden sınar. Auth kullanıcıları önceden var olmalıdır; workflow kullanıcı oluşturmaz, güncellemez veya silmez.

Rapor JSON/Markdown olarak 14 gün saklanan Actions Artifact'e yüklenir. Yalnız allowlist'teki metrikler yazılır; DSN, CA içeriği, parola, key, JWT, ham servis logu veya ekran görüntüsü Artifact'e konmaz. Herhangi bir bulut testi başarısızsa `failed_tests` ve cleanup sonucu raporlanır. Gateway queue sayıları bu HTTP testinde `null`/ölçülmedi olarak kalır.

> Mevcut proje gerçek ERP Supabase projesidir; ayrı bir ücretsiz/ücretli test projesi oluşturulmadı. En güçlü izolasyon ayrı test projesidir. Mevcut projede kullanmak, GitHub runner'a runtime DB erişimi açar ve yalnızca review edilmiş kod + zorunlu environment reviewer onayıyla yapılmalıdır. Bu doküman veya workflow ücretli servis/proje oluşturmaz.

## Son read-only kurulum kontrolü (cloud run değildir)

Supabase connector ile bu projede salt-okunur katalog kontrolü yapıldı: proje `dycumykhciwzplyiqftz` / `ap-northeast-1`, DB/REST/Auth sağlıklı, PostgreSQL 17, Alembic head `91485b87d171`. Seed'in kullandığı yedi public tablonun şeması mevcut; hepsinde RLS etkin, sahibi `postgres`; `erp_fixture_phase22_scope` mevcut ve `phase22-int-tenant-a` ile tenant B değerlerini kapsıyor. `erp_fixture` ve `erp_runtime` katalog rolleri non-superuser ve non-BYPASSRLS. Seed kodu yalnız sabit CI-A satırlarını hedefler; mevcut satır/credential uyuşmazlığında durur. **Seed çalıştırılmadı**; owner yine de additive etkiyi gözden geçirip bir defa kendisi çalıştırmalıdır.

`erp_cloud_ci_cleanup` rolü henüz mevcut değil; workflow'daki 600 saniyelik cloud benchmark için owner'ın ayrı/least-privilege olarak kurması ve effective grants/RLS'yi kontrol etmesi gerekir. Connector'ın read-only SQL oturumu `postgres`/BYPASSRLS olarak çalıştı; bu, GitHub runner'ın `erp_runtime` veya cleanup DSN'iyle bağlantı doğrulaması değildir. GitHub environment/reviewer/branch restrictions ve Actions values API erişim engeli nedeniyle **doğrulanamadı**; var/yok varsaymayın. Bu kontroller Supabase test workflow dispatch'i, seed, Auth login veya benchmark değildir.

## GitHub Actions Environment ayarı

Repository → **Settings → Environments → New environment**:

1. Adı tam olarak `supabase-integration-test` olsun.
2. Required reviewers'a workflow'u tetikleyen kişiden ayrı, güvenilir bir repository yöneticisi ekleyin; **Prevent self-review** ve admin bypass'ı kapatma seçeneklerini açın (arayüzde mevcutsa). Tek kişilik repository'de tek reviewer kendini onaylayamaz; ikinci yetkili reviewer ayarlanmadan cloud job'ı kullanılabilir kabul etmeyin.
3. Deployment branches/tags'i **Selected branches** yapıp sadece `arena/4f3d5417-erp-son` ve testler main'e alındıktan sonra gerekiyorsa `main` seçin. Workflow da yalnız bu ref'lerde dispatch kabul eder.
4. Aşağıdaki test secret'larını ve environment variable'larını bu environment'a girin. Bunları repo-level secrets'a taşımayın.
5. Ayrıca Repository → Settings → Secrets and variables → Actions → **Variables** altında `ERPSON_CLOUD_TEST_ENABLED=true` ekleyin. Bu değişken kapı anahtarıdır; `true` olmadan cloud job atlanır. Testi kapatmak için değişkeni silin veya `false` yapın.

Environment reviewer/branch koruması YAML dosyasından kurulamaz; GitHub ayarlarında zorunlu olarak siz etkinleştirmelisiniz. Environment ilk kez var olmadan workflow'u dispatch etmeyin; GitHub environment'ı otomatik açarsa varsayılanı approval'sız olabilir.

## Kesin GitHub secret/variable listesi

`ERPSON_CLOUD_TEST_ENABLED` hariç değişkenleri `supabase-integration-test` environment scope'unda tanımlayın. E-posta adresleri de PII olabileceğinden environment secret olarak tutulur. Boş bırakılan opsiyonel testlerin checkbox'ını seçmeyin.

| Secret / Variable | Nereden alınır | Amaç | Zorunluluk | `.env.cloud.local` karşılığı | Minimum yetki / not |
|---|---|---|---|---|---|
| **Variable** `ERPSON_CLOUD_TEST_ENABLED` | Repository Settings → Variables; manuel aç/kapat | Bulut job için bağımsız kapı (`true`) | Bulut işi için zorunlu | `ERPSON_CLOUD_TEST_ENABLE=1` | Secret değildir. `true` yapılmadan cloud job atlanır. |
| **Variable** `ERPSON_EXPECTED_DB_HOST` | Supabase Dashboard → Project → Database/Connect; kullandığınız direct/pooler host'unu aynen alın | DSN host'unun beklenen proje host'u ile eşleşmesini zorunlu kılar | Zorunlu | `ERPSON_EXPECTED_DB_HOST` | Port değil sadece hostname. Yanlış projeyi engeller. |
| **Variable** `ERPSON_SUPABASE_CA_B64` | Güvendiğiniz Supabase CA PEM dosyasını kendi Mac'inizde base64'e çevirip GitHub'a girin; sertifika gizli anahtar değildir | Runner'da kısa ömürlü `0600` CA dosyası yaratır; DSN'lere `sslmode=verify-full` ekler | Zorunlu | `sslrootcert` dosya yolu / mevcut SSL CA | Maksimum 64 KiB decode boyutu. Özel key değil, CA certificate bundle. Sohbete yapıştırmayın. |
| **Secret** `ERPSON_CLOUD_RUNTIME_DATABASE_URL` | Aynı Supabase projesinin DB connect bilgisi; yalnız `erp_runtime` DB login'i, PostgreSQL DSN kabul edilir (workflow psycopg v3 sürücüsünü, CA ve SSL ayarını kendi ekler) | FastAPI runtime ve read-only preflight | Zorunlu | `DATABASE_URL` | Yalnız dedicated `erp_runtime` rolü. PostgreSQL `postgres` admin, `service_role`, Supabase Secret Key veya `BYPASSRLS` rolü kullanmayın. Runtime rolü mevcut tasarımda backend için trusted service rolüdür; bu nedenle code review + reviewer gate şarttır. |
| **Secret**, yalnız benchmark seçilirse `ERPSON_CLOUD_CLEANUP_DATABASE_URL` | Supabase DB; yalnız yeni/dedicated `erp_cloud_ci_cleanup` login rolü | Fixture ön kontrolü ve yalnız run'ın ürettiği ID'leri silmek, snapshot'i koşullu geri almak | Benchmark için zorunlu, diğer modlarda gereksiz | `ERPSON_FIXTURE_DATABASE_URL` (ancak mevcut `erp_fixture` rolü yerine daha dar CI rolü) | `SELECT` sadece 8 sabit sentetik tablo/scope; `DELETE` sadece `telemetry`, `telemetry_ingestion_receipts`; `INSERT/UPDATE/DELETE` sadece `machine_latest_values`. `SUPERUSER`, `BYPASSRLS`, tablo sahipliği, role üyeliği veya başka efektif SELECT/DML yok. Script hepsini test etmeden hiçbir benchmark mesajı göndermez. Aşağıdaki rol kurulumunu ve RLS politikalarını inceleyin. |
| **Secret**, yalnız benchmark seçilirse `ERPSON_CLOUD_TEST_GATEWAY_TOKEN` | Dedicated `phase231-ci-gateway-a` kaydına karşılık gelen CI-only gateway credential. Bir defa seed sırasında kullandığınız password-manager değerini kendiniz girin; sohbete koymayın | API'nin gerçek gateway token kontrolü | Benchmark için zorunlu, diğer modlarda gereksiz | `ERPSON_CLOUD_TEST_GATEWAY_TOKEN` | En az 32 karakterli random token, sentetik gateway hash'iyle eşleşmeli. Workflow gateway kaydını değiştirmez. PLC/Gateway cihaz hesabı değildir. |
| **Variable**, Auth/Playwright için `ERPSON_CLOUD_TEST_PUBLISHABLE_KEY` | Supabase Project API Keys / Publishable key | Gerçek Auth sign-in isteğinin `apikey` header'ı; Playwright frontend build'i | Auth veya Playwright seçeneğinde zorunlu; diğer modlarda gereksiz | `VITE_SUPABASE_PUBLISHABLE_KEY` | Publishable/anon key; Secret Key veya service-role değildir. Frontend'e açıkça uygundur. |
| **Secret**, Auth/Playwright için `ERPSON_CLOUD_TEST_A_EMAIL` | Önceden provision edilmiş sentetik tenant A test kullanıcısı | Auth ve UI smoke | Auth/Playwright seçeneğinde zorunlu | Sabit kullanıcı (ör. mevcut `phase22-tenant-a-admin@erp-son.example.com`) | Kullanıcı zaten var olmalı, aktif tenant A üyeliği olmalı; workflow kullanıcı yaratmaz/değiştirmez. |
| **Secret**, Auth/Playwright için `ERPSON_CLOUD_TEST_A_PASSWORD` | Aynı sentetik tenant A hesabı için sizin parola yöneticiniz / mevcut yerel test ayarınız | Auth ve UI sign-in | Auth/Playwright seçeneğinde zorunlu | `PHASE22_TENANT_A_ADMIN_PASSWORD` | Sohbete girmeyin; GH environment secret'a ekleyin. |
| **Secret**, A/B tenant izolasyonu seçilirse `ERPSON_CLOUD_TEST_B_EMAIL` | Önceden provision edilmiş sentetik tenant B hesabı | A/B gerçek JWT tenant scope kontrolü | `run_auth_tenant_smoke` seçeneğinde zorunlu | Sabit kullanıcı (ör. mevcut `phase22-tenant-b-admin@erp-son.example.com`) | Sadece B sentetik tenant üyesi, A'ya erişimi olmamalı. |
| **Secret**, A/B tenant izolasyonu seçilirse `ERPSON_CLOUD_TEST_B_PASSWORD` | Aynı sentetik tenant B hesabı için sizin parola yöneticiniz / mevcut yerel test ayarınız | A/B gerçek JWT sign-in | `run_auth_tenant_smoke` seçeneğinde zorunlu | `PHASE22_TENANT_B_ADMIN_PASSWORD` | Auth smoke accounts create/update/delete yapmaz. |

Auth/Playwright test hesabı önceden var olan sentetik kullanıcı olmalı; workflow hiçbir hesaba MFA kodu istemez, MFA faktörü etkin hesap browser smoke için uygun değildir. Dedicated synthetic account kullanın ve parola yenileme/disable işlemini workflow'a vermeyin.

**İstenmeyen secrets:** `SUPABASE_SECRET_KEY`, `SUPABASE_SERVICE_ROLE_KEY`, PostgreSQL admin DSN, admin password, `SUPABASE_AUTH_INVITE_REDIRECT_URL`, local machine paths, SQLite dosyası, CA private key, `ERPSON_ALLOW_FIXTURE_WRITES`, `.env.cloud.local` bütünü. Bunların hiçbiri workflow'a verilmez.

### SSL CA değerini kendiniz hazırlama

Mac Terminal'de **kendi sahip olduğunuz CA PEM dosyasını** base64 metnine dönüştürüp `ERPSON_SUPABASE_CA_B64` environment variable'ına girin. Örnek macOS komutu (dosya yolunu sadece kendi Terminal'inizde, sizin bildiğiniz gerçek konumla değiştirin):

```sh
base64 -i /your/local/path/supabase-ca.pem | tr -d '\n'
```

Bu çıktı public CA sertifika verisidir; yine de dosya yolunu/çıktıyı sohbete göndermeyin. Workflow geçici CA dosyasını run sonunda siler. DSN'deki mevcut mutlak CA path'i GitHub'a kopyalamayın; workflow path'i runner'a göre yeniden kurar.

### Cleanup login / RLS sözleşmesi

Mac benchmark'ındaki mevcut `erp_fixture` rolü daha fazla tabloya yazma yetkisine sahip olabileceği ve DELETE yetkisi yoksa bu otomasyon için uygun değildir. Kullanıcı onayı ve DB yöneticisinin kendi güvenli Supabase SQL oturumunda, mevcut rolleri değiştirmeden yeni, ayrı `erp_cloud_ci_cleanup` login rolü oluşturun. Aşağıdaki SQL yalnız şablondur; password placeholder'ını güçlü, benzersiz bir değerle **yalnız Supabase SQL Editor'da** değiştirin. Bu rolün DSN'sini Actions secret'ına siz girin. Hiçbir SQL otomatik çalıştırılmaz.

```sql
-- Önce mevcut rol/policy/grant durumunu inceleyin; çakışma varsa durun, DROP/ALTER ile geçmeyin.
CREATE ROLE erp_cloud_ci_cleanup LOGIN PASSWORD '<generate-and-enter-here>'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 2;
GRANT CONNECT ON DATABASE postgres TO erp_cloud_ci_cleanup;
GRANT USAGE ON SCHEMA public TO erp_cloud_ci_cleanup;
GRANT SELECT ON TABLE public.tenants, public.factories, public.gateways, public.machines,
  public.gateway_health, public.telemetry, public.telemetry_ingestion_receipts,
  public.machine_latest_values TO erp_cloud_ci_cleanup;
GRANT DELETE ON TABLE public.telemetry, public.telemetry_ingestion_receipts TO erp_cloud_ci_cleanup;
GRANT INSERT, UPDATE, DELETE ON TABLE public.machine_latest_values TO erp_cloud_ci_cleanup;

-- RLS zaten enabled olmalı. Tabloların sahibini değiştirmeyin; role membership vermeyin.
-- Policy adları mevcutsa durup inceleyin; DROP/REPLACE etmeyin.
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.tenants FOR ALL TO erp_cloud_ci_cleanup
  USING (id = 'phase22-int-tenant-a') WITH CHECK (id = 'phase22-int-tenant-a');
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.factories FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND id = 'phase231-ci-factory-a')
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND id = 'phase231-ci-factory-a');
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.gateways FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND id = 'phase231-ci-gateway-a')
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND id = 'phase231-ci-gateway-a');
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.machines FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a'
    AND id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'))
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a'
    AND id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'));
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.gateway_health FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND gateway_id = 'phase231-ci-gateway-a')
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND gateway_id = 'phase231-ci-gateway-a');
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.telemetry FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a'
    AND machine_id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'))
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a'
    AND machine_id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'));
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.telemetry_ingestion_receipts FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a')
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND factory_id = 'phase231-ci-factory-a' AND gateway_id = 'phase231-ci-gateway-a');
CREATE POLICY erp_cloud_ci_cleanup_scope ON public.machine_latest_values FOR ALL TO erp_cloud_ci_cleanup
  USING (tenant_id = 'phase22-int-tenant-a' AND machine_id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'))
  WITH CHECK (tenant_id = 'phase22-int-tenant-a' AND machine_id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01','phase231-ci-furnace-homo-01'));
```

Before entering the cleanup DSN into GitHub, independently review effective grants and policies. At workflow startup the Python guard checks: exact DB role; not owner/superuser/BYPASSRLS; no inherited DB roles; RLS enabled and exactly one role-specific applicable policy per each of the eight fixed tables; fixed tenant/factory/gateway/machine IDs in both `USING` and `WITH CHECK`; no broad `OR`/`true`; and the exact effective SELECT/DML privilege set. Any mismatch stops before synthetic API write. PostgreSQL default database name/port/username format may differ for Session Pooler; use the project's exact connection details and ensure the driver username resolves to `erp_cloud_ci_cleanup` (pooler suffix is permitted).

This cleanup login is not a seed/auth provisioning role. Existing test Auth users and the base Phase 2.2 tenant must already exist. Do not run `setup_cloud.py`, fixture seed, or Auth provisioner in Actions.

### One-time CI fixture (owner-run, additive)

Before selecting the cloud benchmark, create the dedicated CI factory/gateway/machines once on your own Mac using the existing local fixture credentials. This is not an Actions step and does not touch the Phase 2.2 Mac gateway/config/SQLite. The seed refuses project/role/TLS/schema mismatches, refuses to alter any existing row or token hash, writes only the fixed new factory/gateway/PLC/machine/tag IDs under the existing synthetic tenant A, and creates no Auth users or telemetry. The new factory is visible to existing synthetic tenant A users; review that additive UI effect before proceeding.

Generate a new random CI-only gateway token and keep it in your password manager. In Terminal enter it without echo, then run:

```sh
read -s -p 'CI-only gateway token: ' ERPSON_CLOUD_TEST_GATEWAY_TOKEN; echo
export ERPSON_CLOUD_TEST_GATEWAY_TOKEN
export ERPSON_ALLOW_FIXTURE_WRITES=YES
python backend/scripts/seed_phase231_ci_fixture.py
unset ERPSON_CLOUD_TEST_GATEWAY_TOKEN
```

The script uses existing `.env.cloud.local` for project ref, expected host, TLS-verified `ERPSON_FIXTURE_DATABASE_URL`, and `ERPSON_FIXTURE_DB_ROLE=erp_fixture`; it will not print that file or the token. Do not reuse the Phase 2.2 gateway's token. After successful one-time seeding, enter this dedicated token as the Actions secret `ERPSON_CLOUD_TEST_GATEWAY_TOKEN` yourself. The workflow never seeds or changes gateway credentials.

## Kullanım

1. Workflow ve Python/Node değişikliklerini önce review edin; bu aktif branch'te cloud workflow dosyası default `main`'e henüz girmediyse GitHub bazı ayarlarda `workflow_dispatch`'ı UI'da göstermeyebilir. Önce mevcut branch'in review/merge prosedürünüzü tamamlayın; workflow'u `main`'den önce Supabase erişimine açmayın.
2. Environment reviewer/branch restriction ve yukarıdaki variables/secrets'i siz ekleyin. Secret değerlerini bana iletmeyin.
3. **Actions → Authorized Supabase integration tests → Run workflow**. Branch olarak `arena/4f3d5417-erp-son` (ya da review/merge sonrası `main`) seçin.
4. Sadece read-only preflight/local regression için bütün checkbox'ları kapalı bırakın. Auth tenant smoke; Playwright; 600-second HTTP benchmark checkbox'larını ayrı ayrı, gerçekten gerekli ve fixture heartbeat'i sessizken seçin. Cloud job environment reviewer onayından sonra başlar.
5. Run Summary / Artifact içindeki JSON ve Markdown'ı indirin. Runner'ın cloud logları Artifact'e eklenmez. Cleanup `false` ise Phase kabul etmeyin; generated report/run ID ile ayrı, kontrollü cleanup incelemesi gerekir.

Actions Environment'ın approval'ı her bulut çağrısı için kullanıcı onayı sağlar. Bu özellik GitHub tarafından korunan kod/deployment kararı içindir, Supabase'e yeni hizmet/ücret eklemez.
