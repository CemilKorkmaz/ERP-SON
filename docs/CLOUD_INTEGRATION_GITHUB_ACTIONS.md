# GitHub Actions ile güvenli Supabase entegrasyon testleri

## Kapsam ve güvenlik sınırı

Yeni `.github/workflows/cloud-integration.yml` yalnızca `workflow_dispatch` ile, korumalı `supabase-integration-test` environment'ında çalışır. Normal push ve pull request workflow'ları bu environment'ı kullanmaz ve Supabase secret'larını almaz. Bulut hedefi sabit `dycumykhciwzplyiqftz` project ref'idir; kod başka projeye karşı çalışmayı reddeder.

Bulut işi önce TLS doğrulaması, dedicated `erp_cloud_ci_runtime` rolü, migration revision, pg_catalog üzerinden tam şema nesnesi varlığı, role-specific erişim profili, RLS, efektif table grants ve gerekli sequence izinleri için read-only preflight yapar. Şema nesnesi varlığı ile rolün tablo görünürlüğü ayrı denetlenir; sınırlı CI rolüne erişmediği tüm uygulama tabloları için grant verilmez. `erp_runtime` legacy profili tüm app-table SELECT erişimini denetler; `erp_cloud_ci_runtime` ise yalnız fixed CI table/RLS/grant allowlist'ini doğrular. İki ayrı, varsayılanı kapalı write selection vardır: 600 saniyelik doğrudan HTTP/API benchmark'ı ve kısa OPC UA simulator → Gateway → runner-temp SQLite → FastAPI → Supabase E2E. İkisi de yalnız `phase22-int-tenant-a` içindeki ayrı `phase231-ci-factory-a` / `phase231-ci-gateway-a` ve üç yeni CI machine ID'sine gider. Bunlar bir defa owner'ın açıkça çalıştırdığı `backend/scripts/seed_phase231_ci_fixture.py` ile hazırlanır; mevcut Phase 2.2 Mac factory/gateway/machine kayıtları ve Mac Gateway SQLite kuyruğu kullanılmaz veya değiştirilmez. CI gateway heartbeat'i son 120 saniyede görülürse benchmark yazmadan durur.

Doğrudan API benchmark'ı OPC UA/Gateway yolunun yerine geçmez. Ayrı, checkbox ile açıkça seçilen kısa synthetic E2E eklendi; bu üretim PLC veya 600 saniye performans testi değildir. Supabase üzerinde 3,500-history+live fairness, Gateway SQLite restart/connection-interruption queue drain ve gerçek MQTT broker/application ACK bu E2E'de çalıştırılmaz. Workflow'un secret kullanmayan yerel regression işi disposable PostgreSQL'de backlog/fairness testlerini, OPC UA simülatörünü, Gateway SQLite restart/ACK ve MQTT ACK logic testlerini çalıştırır; bunlar gerçek bulut/broker sonuçları değildir.

Playwright seçeneği gerçek Supabase Auth ile Chromium'da sentetik tenant A hesabını açıp ERP ekranının çizildiğini sınar; bu bir render p50/p95 ölçümü değildir. Playwright smoke dosyası `frontend/scripts/cloud_playwright_smoke.mjs` altındadır ve frontend `node_modules` bağlamında çalışır. Import, Chromium başlatma, navigation, form/login ve dashboard adımları sabit hata kategorileriyle raporlanır; exception/URL/credential metni rapora aktarılmaz. Normal push/PR CI işi Supabase Secret'larına erişmeden Ubuntu'da Chromium'u kurar; local sahte Auth/UI fixture'ında başarılı/başarısız raporu, non-zero exit ve eksik Playwright import raporlamasını doğrular. Bu regression başarılı olsa bile gerçek Supabase browser smoke yalnız owner `run_playwright_browser_smoke` input'ını seçtiğinde ve protected Environment approval sonrası çalışır. A/B Auth smoke seçeneği gerçek Supabase password-grant/JWT ve tenant izolasyonunu `/api/tenants` üzerinden sınar. Auth kullanıcıları önceden var olmalıdır; workflow kullanıcı oluşturmaz, güncellemez veya silmez.

Rapor JSON/Markdown olarak 14 gün saklanan Actions Artifact'e yüklenir. Yalnız allowlist'teki metrikler yazılır; DSN, CA içeriği, parola, key, JWT, ham servis logu veya ekran görüntüsü Artifact'e konmaz. Herhangi bir bulut testi başarısızsa `failed_tests` ve cleanup sonucu raporlanır. Gateway queue sayıları doğrudan HTTP benchmark'ında `null` kalır; yalnız E2E'nin yeni runner-temp SQLite kuyruğu ölçülür.

> Mevcut proje gerçek ERP Supabase projesidir; ayrı bir ücretsiz/ücretli test projesi oluşturulmadı. En güçlü izolasyon ayrı test projesidir. Mevcut projede kullanmak, GitHub runner'a runtime DB erişimi açar ve yalnızca review edilmiş kod + zorunlu environment reviewer onayıyla yapılmalıdır. Bu doküman veya workflow ücretli servis/proje oluşturmaz.

## Son read-only kurulum kontrolü (cloud run değildir)

Supabase connector ile bu projede salt-okunur katalog kontrolü yapıldı: proje `dycumykhciwzplyiqftz` / `ap-northeast-1`, DB/REST/Auth sağlıklı, PostgreSQL 17, Alembic head `91485b87d171`. Seed'in kullandığı yedi public tablonun şeması mevcut; hepsinde RLS etkin, sahibi `postgres`; `erp_fixture_phase22_scope` mevcut ve tenant A/B sentetik değerlerini kapsıyor. `erp_fixture` ve `erp_runtime` katalog rolleri non-superuser ve non-BYPASSRLS. `erp_runtime` için mevcut `erp_runtime_trusted_backend` policy ve geniş app-table CRUD grant'leri nedeniyle bu role GitHub'tan erişim vermek CI runner'a Phase 2.2 Mac test factory/telemetry'ni de SQL düzeyinde okuma/yazma olanağı verir. Yeni `erp_cloud_ci_runtime` sabit policy'leri bu riski azaltmak için hazırlandı; Supabase'e henüz oluşturulmadı veya bağlanarak test edilmedi. Seed kodu yalnız sabit CI-A IDs'i hedefler; mevcut row/credential mismatch'te durur. **Seed çalıştırılmadı**; owner additive etkiyi gözden geçirip sonra çalıştırmalıdır.

`erp_cloud_ci_runtime` ve `erp_cloud_ci_cleanup` rolleri son katalog kontrolünde mevcut değildi; setup wizard bunları ayrı explicit step'te oluşturabilir. Connector'ın read-only SQL oturumu `postgres`/BYPASSRLS olarak çalıştı; bu, GitHub runner'ın herhangi bir rol DSN'iyle bağlantı doğrulaması değildir. GitHub environment/reviewer/branch restrictions ve Actions values API erişim engeli nedeniyle **doğrulanamadı**; var/yok varsaymayın. Bu kontroller Supabase test workflow dispatch'i, seed, Auth login veya benchmark değildir.

## GitHub Actions Environment ayarı

Repository → **Settings → Environments → New environment**:

1. Adı tam olarak `supabase-integration-test` olsun.
2. Required reviewers'a workflow'u tetikleyen kişiden ayrı, güvenilir bir repository yöneticisi ekleyin; **Prevent self-review** ve admin bypass'ı kapatma seçeneklerini açın (arayüzde mevcutsa). Tek kişilik repository'de tek reviewer kendini onaylayamaz; ikinci yetkili reviewer ayarlanmadan cloud job'ı kullanılabilir kabul etmeyin.
3. Deployment branches/tags'i **Selected branches** yapıp sadece `arena/4f3d5417-erp-son` ve testler main'e alındıktan sonra gerekiyorsa `main` seçin. Workflow da yalnız bu ref'lerde dispatch kabul eder.
4. Aşağıdaki test Secret'larını ve `ERPSON_CLOUD_TEST_ENABLED` dışındaki Variables değerlerini bu environment'a girin. Secret'ları repository-level'a taşımayın; yalnız dispatch kapı değişkeni repository-level'dır.
5. `ERPSON_CLOUD_TEST_ENABLED=true` değerini Repository → Settings → Secrets and variables → Actions → **Variables** (repository-level) altında tanımlayın. Bu workflow `vars.ERPSON_CLOUD_TEST_ENABLED` değerini cloud job'ın `jobs.<job_id>.if` koşulunda okuyor; GitHub job `if` değerlendirmesinde environment-level vars henüz kullanılabilir olmadığından bu anahtar environment scope'unda çalışmaz. Korumalı environment'ta aynı adlı değişkeni çoğaltmayın. `true` olmadan cloud job atlanır; kapatmak için repository variable'ı silin veya `false` yapın.
6. E2E write adımı ayrıca Environment variable `ERPSON_CLOUD_OPCUA_E2E_ENABLED=true` ister. İlk read-only preflight aşamasında bunu eklemeyin/`false` bırakın; yalnız CI runtime, fixture ve cleanup role doğrulandıktan sonra E2E kullanırken açın.

Environment reviewer/branch koruması YAML dosyasından kurulamaz; GitHub ayarlarında zorunlu olarak siz etkinleştirmelisiniz. Environment ilk kez var olmadan workflow'u dispatch etmeyin; GitHub environment'ı otomatik açarsa varsayılanı approval'sız olabilir.

## Kesin GitHub secret/variable listesi

`ERPSON_CLOUD_TEST_ENABLED` hariç değişkenleri `supabase-integration-test` environment scope'unda tanımlayın. E-posta adresleri de PII olabileceğinden environment secret olarak tutulur. Boş bırakılan opsiyonel testlerin checkbox'ını seçmeyin.

| Secret / Variable | Nereden alınır | Amaç | Zorunluluk | `.env.cloud.local` karşılığı | Minimum yetki / not |
|---|---|---|---|---|---|
| **Variable** `ERPSON_CLOUD_TEST_ENABLED` | Repository Settings → Variables; manuel aç/kapat | Bulut job için bağımsız kapı (`true`) | Bulut işi için zorunlu | `ERPSON_CLOUD_TEST_ENABLE=1` | Secret değildir. `true` yapılmadan cloud job atlanır. |
| **Variable** `ERPSON_EXPECTED_DB_HOST` | Supabase Dashboard → Project → Database/Connect; kullandığınız direct/pooler host'unu aynen alın | DSN host'unun beklenen proje host'u ile eşleşmesini zorunlu kılar | Zorunlu | `ERPSON_EXPECTED_DB_HOST` | Port değil sadece hostname. Yanlış projeyi engeller. |
| **Variable** `ERPSON_SUPABASE_CA_B64` | Güvendiğiniz Supabase CA PEM dosyasını kendi Mac'inizde base64'e çevirip GitHub'a girin; sertifika gizli anahtar değildir | Runner'da kısa ömürlü `0600` CA dosyası yaratır; DSN'lere `sslmode=verify-full` ekler | Zorunlu | `sslrootcert` dosya yolu / mevcut SSL CA | Maksimum 64 KiB decode boyutu. Özel key değil, CA certificate bundle. Sohbete yapıştırmayın. |
| **Secret** `ERPSON_CLOUD_RUNTIME_DATABASE_URL` | Sihirbazın ürettiği dedicated `erp_cloud_ci_runtime` login'li DB DSN | FastAPI runtime ve read-only preflight | Zorunlu | `DATABASE_URL` | GitHub'a mevcut geniş `erp_runtime` DSN'ini koymayın. CI rolü yalnız A/B sentetik membership/profiles ve CI factory/gateway/machines/data erişimine scope'ludur; verified TLS zorunlu. PostgreSQL `postgres` admin, `service_role`, Supabase Secret Key veya `BYPASSRLS` kullanmayın. |
| **Secret**, yalnız benchmark/E2E seçilirse `ERPSON_CLOUD_CLEANUP_DATABASE_URL` | Sihirbazın ürettiği `erp_cloud_ci_cleanup` DSN | Fixed fixture preflight; run-generated telemetry/receipt/heartbeat cleanup; conditional latest snapshot compensation | Benchmark/E2E için zorunlu, read-only preflight için kullanılmaz | `ERPSON_FIXTURE_DATABASE_URL` | `SELECT` yalnız 8 fixed CI tables; `DELETE` telemetry, receipts, gateway_health and latest snapshot; latest snapshot `INSERT/UPDATE` yalnız CI machine scope. RLS predicates grant'lardan daha dar. No role inheritance/owner/BYPASSRLS. |
| **Variable**, yalnız E2E seçilirse `ERPSON_CLOUD_OPCUA_E2E_ENABLED` | Environment-scoped variable, owner-controlled opt-in | Independent second gate for the real-path E2E | Only when `run_opcua_gateway_supabase_e2e` is selected | None | Default absent/false; not needed for first read-only preflight. |
| **Secret**, yalnız benchmark/E2E seçilirse `ERPSON_CLOUD_TEST_GATEWAY_TOKEN` | Sihirbazın yerel private file'a ürettiği CI-only token; additive seed aynı token hash'ini `phase231-ci-gateway-a` kaydına yazar | API'nin gerçek gateway token kontrolü | Benchmark/E2E için zorunlu, read-only preflight için gereksiz | `ERPSON_CLOUD_TEST_GATEWAY_TOKEN` | 48-byte `secrets` token; en az 32 karakter. Password manager/private file'dan stdin ile GH secret'a aktarılır. Phase 2.2 Gateway token'ından ayrıdır. |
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

### CI runtime / cleanup rolü ve sihirbaz

Mevcut `erp_runtime` backend rolü uygulama tablolarında geniş `SELECT/INSERT/UPDATE/DELETE` yetkileri ve trusted backend RLS policy kullanır. Bu yüzden aynı Supabase projesindeki mevcut Phase 2.2 Mac factory/telemetry kayıtlarına SQL seviyesinde erişebilir; GitHub CI için uygun dar kimlik değildir. GitHub `ERPSON_CLOUD_RUNTIME_DATABASE_URL` secret'ı **yeni `erp_cloud_ci_runtime` login'ine** ait olmalı. Bu rol API'nin küçük E2E/tenant-smoke gereksinimlerini karşılar, fakat `factories`, `gateways`, `machines`, telemetry/snapshot/heartbeat satırlarını yalnız `phase231-ci-factory-a`, `phase231-ci-gateway-a` ve üç `phase231-ci-*` machine ile sınırlar. Auth kontrolü için yalnız A/B sentetik tenant üyeliği ve iki sabit sentetik profile e-postasını okuyabilir. Hiçbir DML yetkisi yoktur, `telemetry`/receipt/latest snapshot/heartbeat için gereken CI write yetkileri hariç; `erp_runtime` veya Phase 2.2 Mac kayıtlarına grant/policy eklemez.

`erp_cloud_ci_cleanup` ayrı login'dir: yalnız sabit CI fixture satırlarını okuyabilir; yalnız run-ID ile seçilen telemetry/receipt satırlarını ve E2E'nin kendi GatewayHealth ID'lerini silebilir; `machine_latest_values` için yalnız CI machine scope içinde koşullu restore/delete/insert/update yapabilir. `SUPERUSER`, `BYPASSRLS`, owner olma, role membership, schema/table create veya `erp_fixture`'a erişim verilmez. Cleanup kodu kendi oluşturduğu message/heartbeat ID'lerini kaydeder; Mac factory/gateway ID'lerini predicate ve fixture profilinde reddeder. Rollerin policy/grant değerleri `backend/scripts/cloud_ci_roles.py` içindeki sabitlerden üretilir ve cloud preflight efektif yetki/policy sapmasında write öncesi fail-closed olur.

Mac'te `./setup-cloud-ci.sh` varsayılan olarak **yalnız read-only `cloud_preflight.py`** çalıştırır. Sihirbaz hiçbir zaman implicit olarak rol oluşturmaz veya seed yapmaz. Gelecek provisioning aşamaları:

```sh
# 1) Yalnız yerel, owner-only (0700/0600) CI token/DSN/parolaları üretir; DB bağlantısı/yazımı yok.
./setup-cloud-ci.sh --prepare-secrets

# 2) İlk-stage için yalnız CI runtime rolünü hazırlayın; hidden prompt ile DB owner/CREATEROLE DSN ister.
#    Cleanup role bu aşamada OLUŞMAZ. RLS, grants ve table-owner guard'ları fail-closed'dur.
./setup-cloud-ci.sh --apply-runtime-role
./setup-cloud-ci.sh --verify-runtime

# Yalnız --verify-runtime sequence stage'inde USAGE eksiği bildirirse,
# mevcut rolü değiştirmeden yalnız telemetry_id_seq USAGE repair'ini inceleyin:
./setup-cloud-ci.sh --repair-runtime-sequence
./setup-cloud-ci.sh --verify-runtime

# 3) İlk cloud dispatch yalnız read-only preflight olmalı. Sonra ayrı owner approval ile:
#    cleanup rolünü kurun/doğrulayın ve additive CI fixture seed edin.
./setup-cloud-ci.sh --apply-cleanup-role
./setup-cloud-ci.sh --seed-fixture
./setup-cloud-ci.sh --verify-cleanup
```

Önceden `--apply-cleanup-role` ve `--seed-fixture` başarıyla çalıştırılmışsa bu düzeltmeden sonra hiçbir `--prepare-secrets`, `--apply-*` veya `--seed-fixture` adımını tekrarlamayın; mevcut rolleri, parolaları, token'ı ve fixture satırlarını koruyun. PR main'e merge edildikten sonra mevcut checkout dizinine geçip `git fetch origin main && git merge --ff-only origin/main` ile güncelleyin; ZIP indirmek veya clone'u yeniden kurmak gerekmez. Ardından yalnız `./setup-cloud-ci.sh --verify-cleanup` çalıştırın. Bu komut salt-okunur doğrulamadır; rol/permission/fixture verisi yazmaz.

`--verify-cleanup` sonucu JSON'da `stage`, `category`, `read_only_transaction` ve `writes_performed:false` alanlarını verir. Güvenli kategoriler TLS/connection, role attributes, effective grants, RLS policy name/predicate, fixture missing, gateway token mismatch, machine ownership ve recent heartbeat hatalarını birbirinden ayırır; ham exception/DSN/hash gösterilmez. Provisioner ve verifier aynı `ROLE_POLICY_NAMES` kataloğunu kullanır; önceden oluşturulmuş `cleanup_scope` adı korunur, policy drop/recreate/rename yapılmaz.

Sihirbazın varsayılanı ve ilk workflow çalıştırması yalnız read-only preflight'tir. Runtime rolü cleanup rolünden bağımsızdır; `--apply-runtime-role` yalnız `erp_cloud_ci_runtime` oluşturur. Cleanup role, fixture seed, Auth smoke, E2E ve benchmark ilk read-only run sonrasına ve ayrı owner approval'a bırakılmıştır. `--verify-runtime` başarısız olursa güvenli JSON `stage` ve `category` gösterir; ham exception/DSN basılmaz. `--repair-runtime-sequence` yalnız `public.telemetry_id_seq` üzerinde `USAGE` grant'ini idempotent ekler; mevcut role/şifreyi değiştirmez, başka sequence/table grant vermez ve hiçbir grant'i revoke etmez. Kullanıcı tarafından bildirilen mevcut Mac/Supabase kurulumu için `--prepare-secrets` veya `--apply-runtime-role` tekrar çalıştırmayın; zaten hazırlanmış local Secret dosyalarını ve runtime rolünü koruyun. Apply-role deadlock için transaction rollback sonrası en çok iki sınırlı retry yapar; persistent deadlock'ta competing local ERP/Gateway process'lerini durdurup daha sonra tekrar deneyin. Hiçbir işlem DROP/ALTER ya da mevcut rol/şifre rotasyonu yapmaz; policy çakışmasında durur. Bu implementasyon oturumunda `--prepare-secrets`, herhangi bir `--apply-*`, `--seed-fixture`, Supabase connection/DDL, cloud dispatch, Auth smoke, E2E veya benchmark çalıştırılmamıştır. Admin DSN yalnız gizli yerel prompt'tadır; komut satırına, shell history'ye veya log'a yazılmaz. CI rol parolaları için yerelde SCRAM verifier üretilir; rol DDL'ine plaintext password konmaz. CI rol parolaları ve Gateway token'ı kriptografik RNG ile üretilir; secret değerleri `~/.config/erp-son/cloud-ci/` altındaki yerel özel dosyalara yazılır, ekrana basılmaz ve repo'ya girmez. Bu dizini kullanıcı güvenli biçimde saklamalıdır; GitHub secret upload'dan sonra dahi kendi parola yöneticisi yedeğini tutmalıdır.

`setup-cloud-ci.sh --prepare-secrets` sonrası GitHub CLI kullanarak değerleri **secret stdin** ile yükleyin; komutlar içeriği terminal history'ye koymaz ve yalnız GitHub'ın success mesajını verir:

```sh
gh secret set ERPSON_CLOUD_RUNTIME_DATABASE_URL --env supabase-integration-test \
  < "$HOME/.config/erp-son/cloud-ci/ERPSON_CLOUD_RUNTIME_DATABASE_URL"
gh secret set ERPSON_CLOUD_TEST_GATEWAY_TOKEN --env supabase-integration-test \
  < "$HOME/.config/erp-son/cloud-ci/ERPSON_CLOUD_TEST_GATEWAY_TOKEN"
gh secret set ERPSON_CLOUD_CLEANUP_DATABASE_URL --env supabase-integration-test \
  < "$HOME/.config/erp-son/cloud-ci/ERPSON_CLOUD_CLEANUP_DATABASE_URL"
```

`gh secret set` için GitHub CLI login yetkisi ve Environment secret yazma izni gerekir. İlk read-only dispatch'ten önce yalnız `ERPSON_CLOUD_RUNTIME_DATABASE_URL` Secret'ını ve host/CA/enable Variables değerlerini ekleyin; cleanup DSN/token'ı eklemeyin veya kullanmayın. `--apply-cleanup-role`, `--verify-cleanup`, `--seed-fixture` ve GitHub'a cleanup Secret upload'ı ilk başarılı preflight'tan sonra, ayrı owner approval ile yapın. `run_600s_http_benchmark` ve yeni `run_opcua_gateway_supabase_e2e` varsayılanı `false` kalır. E2E seçeneği ayrıca `ERPSON_CLOUD_OPCUA_E2E_ENABLED=true` ister ve CI fixture + runtime + cleanup rolü hazır olmadan başlamaz.

### OPC UA → Gateway → SQLite → FastAPI → Supabase E2E

Yeni isteğe bağlı GitHub Actions adımı sentetik `asyncua` server'dan yalnız CI machine ID'lerini okur; ayrı Gateway child process'i yalnız `RUNNER_TEMP` altındaki yeni SQLite dosyasına yazar, FastAPI'ye gerçek HTTP ACK alır ve Supabase'deki CI fixture'a `source=opcua` kayıtları gönderir. Run-generated telemetry/receipt ID'leri ve GatewayHealth UUID'leri kaydedilir; yalnız bu ID'ler cleanup rolüyle silinir, latest snapshot yalnız hâlâ test message ID'sini gösteriyorsa geri alınır. Rapor allowlist'tir; ham ID, config, credentials ve process logları eklenmez. Bu kısa akış PLC bağlantısı/komutu içermez; gerçek PLC read-only kalır.

Bu smoke **600 saniyelik kapasite testi değildir** ve Gateway restart/bağlantı kesintisi, history fairness, MQTT broker/application ACK veya browser render latency kanıtlamaz. Checkbox kapalıyken hiçbir OPC UA/Gateway process veya Supabase write başlamaz. İlk onaylı cloud çalıştırmasını yalnız tüm checkboxes kapalı/read-only preflight ile yapın; E2E/benchmark daha sonra ayrı onayla seçilir.

### One-time CI fixture (owner-run, additive)

Before selecting the cloud benchmark, create the dedicated CI factory/gateway/machines once on your own Mac using the existing local fixture credentials. This is not an Actions step and does not touch the Phase 2.2 Mac gateway/config/SQLite. The seed refuses project/role/TLS/schema mismatches, refuses to alter any existing row or token hash, writes only the fixed new factory/gateway/PLC/machine/tag IDs under the existing synthetic tenant A, and creates no Auth users or telemetry. The new factory is visible to existing synthetic tenant A users; review that additive UI effect before proceeding.

Bu fixture adımı **ilk read-only preflight'ın parçası değildir**. Sonraki, ayrıca onayladığınız provisioning aşamasında `--prepare-secrets` token'ı private local file'a üretir; `--apply-runtime-role` ilk read-only erişim için ayrı çalışır, `--apply-cleanup-role` yalnız sonraki owner approval ile cleanup identity kurar; `--seed-fixture` token'ı dosyadan alıp yalnız fixed CI factory/gateway/PLC/machine/tag kayıtlarını ekler. Script mevcut `.env.cloud.local` içinden proje ref'i, host, TLS-verified restricted `erp_fixture` DSN'i kullanır; dosya/token ekrana basılmaz. Eski Phase 2.2 Mac token/config/SQLite hiçbir zaman kullanılmaz veya değişmez. Sihirbaz mevcut CI ID'leriyle çakışırsa stop eder; kayıt silmez veya credential rotate etmez. Workflow bu işlemleri asla yapmaz.

## Kullanım

1. `.github/workflows/cloud-integration.yml` şu anda default `main` branch'indedir ve `workflow_dispatch` trigger tanımlı; branch'in ayrıca merge edilmesini beklemeden GitHub UI workflow seçeneğini sunabilir.
2. Environment reviewer/branch restriction ve host/CA/runtime DSN değerlerini ekleyin. Secret değerlerini bana iletmeyin. İlk read-only run için **yalnız CI-specific runtime DSN** gerekir; cleanup role/token ve CI fixture daha sonra hazırlanır.
3. **Actions → Authorized Supabase integration tests → Run workflow** seçip branch olarak `main` kullanın (isterseniz aynı workflow mevcut feature branch'ten de dispatch edilir).
4. İlk run için `run_auth_tenant_smoke`, `run_playwright_browser_smoke`, `run_600s_http_benchmark` ve `run_opcua_gateway_supabase_e2e` seçeneklerinin tümünü kapalı bırakın. Bu mod yalnız local disposable PostgreSQL regression + read-only Supabase preflight yapar.
5. Sonraki provisioning sonrası E2E için Environment variable `ERPSON_CLOUD_OPCUA_E2E_ENABLED=true` ekleyin; ayrı run'da yalnız E2E checkbox'ını seçebilirsiniz. 600-second benchmark checkbox'ı bağımsız seçimdir ve 10 dakika sürer.
6. Run Summary / Artifact JSON ve Markdown'ı indirin. Runner cloud logları Artifact'e eklenmez. E2E veya benchmark'ta cleanup `false` ise yeni run başlatmayın; rapordaki run bilgisiyle yalnız fixed fixture cleanup'ını ayrıca inceleyin.

Actions Environment'ın approval'ı her bulut çağrısı için kullanıcı onayı sağlar. Bu özellik GitHub tarafından korunan kod/deployment kararı içindir, Supabase'e yeni hizmet/ücret eklemez.
