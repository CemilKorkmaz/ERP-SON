# Phase 2.3.1 — canlı kuyruk ve batch ingestion teknik raporu

**Durum: geliştirme/test sürüyor; faz kabul edilmedi.** Aktif branch: `arena/4f3d5417-erp-son`. CI/cloud automation code checkpoint `623491892e9a3f0c1b2199b221de2658a727cf78` exact-SHA CI run `47814368144` passed (PostgreSQL tests + frontend build). Manual Supabase workflow added, but GitHub environment/secrets configuration is unverified and the workflow has not been run. Benchmark cleanup role verifies fixed CI fixture grants/RLS before any write. Eski kullanıcı ölçümleri aşağıdaki CI/yerel sonuçlardan ayrıdır.

## Kullanıcı başlangıç ölçümü

Kullanıcının beyan ettiği Mac mini M2/Supabase testinde 2 sn poll, batch 50, concurrency 2 ile 1015 sn içinde kuyruk net 956 mesaj büyümüş (~56,5/dk); 12:51:46 civarında 3423 pending, kaynak yaşı 964 sn olmuş ve Supabase sorgusunda 919 telemetri satırı görülmüş. Bu çalışma alanında tekrarlanmadı; 60 sn poll senaryosuyla eşdeğer kabul edilmemelidir.

## Değişen bileşenler ve önemli davranışlar

- `backend/app/main.py` / `persist_batch_sync()`: aynı gateway/tenant/factory kapsamındaki batch doğrulanıyor; receipt, machine, snapshot ve active alarm okumaları toplulaştırılıyor; telemetry ve receipt yazımları iki executemany çağrısına indiriliyor; PostgreSQL snapshot `ON CONFLICT ... DO UPDATE ... WHERE excluded.timestamp > table.timestamp` ile atomik; advisory lock snapshot/alarm lifecycle eşzamanlılığını sıralıyor. Commit başarısızsa accepted ACK üretilmiyor. Ölçüm context'i statement execute, executemany, transaction ve API persistence sürelerini döndürüyor.
- `gateway/core.py`: durable SQLite queue, live/history lane'leri, atomik `BEGIN IMMEDIATE` claim ve lease owner ile ACK, transient retry'de kaydı tutma, restart lease recovery, bağımsız lane sender/heartbeat/reporter. Kalıcı hata blocked/error kuyruğunda saklanıyor; eski mesaj ID/timestamp korunuyor. HTTP sender persistent client ve ayrı timeout'lar kullanıyor. WebSocket fanout bounded, commit sonrası best-effort.
- WebSocket fanout ayrıca farklı embedded/TestClient event loop'larında loop'a bağlı asyncio queue'yu yeniden oluşturacak şekilde düzeltildi; bu davranış CI'da bulunan gerçek bir test hatasını giderdi.
- `frontend/src/main.tsx`: live kartlar timestamp kontrolüyle olaydan güncelleniyor; seçili history event'leri ID ile 750 ms birleştiriliyor; alarm alanı değişince 500 ms debounce, gateway health 30 sn, alarm fallback poll 60 sn. Reconnect API snapshot/history yüklemesini başlatıyor. Önce/sonra REST çağrı sayısı ölçülmedi.
- `tests/integration/test_phase231_postgres_batch.py`: yalnız testte oluşturulan rastgele PostgreSQL schema'sı; PostgreSQL 17 CI servisi. Eski ORM N+1 örüntüsüyle batch yazım, 25/50/100 SQL profili, exact duplicate/conflicting ID, concurrency/stale snapshot/alarm, DB tabanlı gateway auth, commit/rollback sonrası ACK, 3500 backlog ile canlı lane ve 50/150/250 ms statement gecikmesi testleri. Teardown yalnız o rastgele schema'yı kaldırır.
- `scripts/phase231_mac_benchmark.py` ve `scripts/run_phase231_mac_benchmark.sh`: kullanıcı Mac'inde tek komutla çalışan, yalnız mevcut `phase22-int-tenant-a` sentetik fixture'ını kabul eden 10 dk API yükü + burst aracı. Kimlik doğrulama, CA/TLS, fixture ownership ve son gateway heartbeat preflight'i var. `gateway-data/phase22-cloud-gateway.sqlite3` dosyasını açmaz; benchmark HTTP API'ye doğrudan yazar. Yalnız ürettiği random ID'lere ait receipt/telemetry'yi temizler ve snapshot'ı sadece hâlâ kendi mesajını gösteriyorsa geri yükler. Cleanup başarısızsa nonzero exit ve raporda durum. Araç bu oturumda **çalıştırılmadı**; kullanıcı Mac'inde doğrulanmalıdır.
- `scripts/benchmark_telemetry_batch.py` önceki genel araçtır; kendi başına sentetik kayıtları temizlemez. Gerçek cloud yazımı için bu genel aracı kullanmayın; yeni `run_phase231_mac_benchmark.sh` wrapper'ını kullanın.

## PostgreSQL CI profilleri — ölçülmüş

GitHub Actions job'u PostgreSQL 17 service container'ı, `ERPSON_PG_TEST_ENABLE=1` ve test-only geçici schema ile koştu. Mevcut çalışma alanında `psql`, `postgres`, Docker ve Podman yoktu; dolayısıyla bu sonuçlar **yerel PostgreSQL değil, CI PostgreSQL 17** sonuçlarıdır. GitHub log profilleri test kodunun `::notice` çıktısından alındı.

### Eski ORM örüntüsü ve yeni bulk yol

Aynı PostgreSQL CI koşusunda eski N+1 benzetimi, aynı mesajlar ve rollback ile karşılaştırıldı. `SQL call` SQLAlchemy/driver cursor-execute çağrısıdır; network round-trip sayısı değildir.

| Batch | Eski SQL call | Yeni SQL call | Yeni executemany | Eski DB execute ms | Yeni DB execute ms | Yeni transaction ms | Yeni wall ms |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 25 | 227 | 9 | 2 | 63.69 | 9.18 | 15.29 | 16.22 |
| 50 | 450 | 9 | 2 | 111.64 | 12.49 | 18.64 | 20.16 |
| 100 | 900 | 9 | 2 | 228.21 | 20.04 | 27.42 | 30.34 |

Bu CI servisindeki tek run'ın mikro saniye/ms değerleri runner/PG yerel profiline aittir; Supabase/Tokyo RTT veya üretim kapasitesi değildir. Gerçek DB network round-trip sayısı ölçülmedi. Eski örüntü testte her mesaj için ORM select/flush/insert simüle etti; eski/yeni transaction toplamı tamamen eşdeğer benchmark değildir (eski sütun driver execute toplamı, yeni `wall` sütunu baştan sona batch fonksiyonu).

### Yapay DB statement gecikmesi

Ayrı CI PostgreSQL testinde SQLAlchemy cursor execute başına `sleep()` enjekte edildi; bu **gerçek ağ gecikmesi değildir**.

| Yapay statement gecikmesi | SQL call | DB execute toplamı | Fonksiyon toplamı |
|---:|---:|---:|---:|
| 50 ms | 7 | 356.68 ms | 361.92 ms |
| 150 ms | 7 | 1058.14 ms | 1063.39 ms |
| 250 ms | 7 | 1757.30 ms | 1762.50 ms |

### 3500 history + eşzamanlı live — CI PostgreSQL

`StoreAndForward` içine 3500 geçmiş sentetik mesaj ve 3 live mesaj kondu; `HttpDelivery` lane'leri aynı PostgreSQL-backed FastAPI batch endpoint'e yönlendirildi. History boşalırken live lane ayrı sender ile gönderildi.

- History: 3500/3500 ACK; live: 3/3 ACK.
- History kalan 0, live kalan 0, error queue 0; unique ID set'i telemetry ve receipt kümeleriyle eşitti; duplicate/retry/reject 0.
- Son exact-SHA normal CI drain toplamı 2.022 sn; history ACK hızı 1730.65 msg/s.
- Live SQLite enqueue→API ACK gözlemi: 26.02 ms. Bu tek gözlemdir, p95 değildir; browser render/network latency değildir.
- Bu, runner içinde FastAPI TestClient ve geçici PG schema'sıdır; Mac/Supabase gerçek RTT'si değildir.

### 10 dakika normal yük + kapasite burst — CI PostgreSQL manuel yük çalıştırması

Manuel `workflow_dispatch` input `run_ten_minute_load=true` ile 600 sn boyunca 3 virtual machine, 2 sn interval kullanıldı; ardından ayrı kapasite burst'i gönderildi.

- Normal yük: 900 üretildi / 900 accepted; 1.500 msg/s, 600.0 sn.
- Normal batch API ACK gecikmesi: p50 11.67 ms, p95 13.05 ms, max 65.66 ms.
- Ayrı burst: 600/600, 0.326 sn, 1839.41 msg/s.
- Testte generated, Telemetry ve receipt ID kümeleri eşitti; missing/duplicate/retry/reject 0.
- Kapsam: GitHub runner içinde FastAPI TestClient + disposable PostgreSQL. Ağ, Gateway OPC UA collector, gerçek browser/websocket render ve Mac donanımı dahil değildir. 1.5 msg/s normal yük testi ≥10 msg/s sustained gateway kabulünü tek başına kanıtlamaz; burst de üretim ağında ölçülmedi.

## Test, CI ve commit durumu

- Yerel son tam suite: **47 passed, 9 skipped, 1 warning**. PostgreSQL/cloud opt-in testleri gerektiğinde skip edildi. Python compile, shell/Node/YAML checks, `git diff --check` başarılı. `npm run build` başarılı; JS chunk >500 kB uyarısı var.
- Cloud workflow/docs checkpoint `623491892e9a3f0c1b2199b221de2658a727cf78` / exact-SHA CI run `47814368144`: PostgreSQL 17 tests, `npm ci` ve frontend build **success**. Bu standart CI run'ı Supabase bağlantısı veya cloud workflow dispatch değildir.
- Run `47814368144` benchmark profilleri: 25/50/100 bulk eski DB execute 63.69/111.64/228.21 ms, yeni 9.18/12.49/20.04 ms; statement delay testleri 361.92/1063.39/1762.50 ms total; history/live test 3500+3 ACK, toplam 2.022 sn, live gözlem 26.02 ms. Bunlar disposable PostgreSQL CI/TestClient profilleridir, cloud/Mac ölçümü değildir.
- Manual `run_ten_minute_load=true` / run `47806038466` SHA `22a2484698bd7f6eaa6ca607ae2bbe54760f159a`: 11 dakikalık job **success** ve 10 dakika sonuçları. Backend/Gateway code was unchanged by later Mac-script/docs-only commits.
- CI eski başarısız ara denemede WebSocket queue loop ownership test hatası bulundu ve düzeltildi; 3500 profile'dan önce eşzamanlı snapshot sample'ları testte eski timestamp seçmişti, test timestamps düzeltildi. Son exact-SHA run başarılı.
- GitHub Actions runner ayrıca Node.js 20 deprecation annotation bildirdi (actions/checkout@v4, setup-node@v4, setup-python@v5 mevcut run'da Node 24'e zorlandı); bu uyarı test başarısızlığı değildir ve action runtime uyumluluğu sonraki bakımda gözden geçirilmeli.
- Son teknik rapor / read-only audit dokümantasyonu commit `3f64a263d9322767d1eba4dd2abb921cf9f334ee` ile push edildi; standard PostgreSQL 17 + frontend CI run `47814819006` **success**. Bu run cloud workflow dispatch değildir.

## Güncel read-only Supabase schema/RLS incelemesi

Supabase connector ile doğru proje ref'i/region ve DB/REST/Auth sağlık durumu read-only doğrulandı; PostgreSQL 17 ve `public.alembic_version=91485b87d171` gözlendi. Yalnız `tenants`, `factories`, `gateways`, `plc_devices`, `machines`, `tags`, `tag_mappings` şema kolonları/nullable bilgileri okundu; seed scriptinin kullandığı alanlar mevcut şemayla uyuşuyor. Hiçbir SQL write, migration, seed, Auth değişikliği veya telemetri isteği yapılmadı.

- `erp_fixture` ve `erp_runtime` mevcut; katalogda ikisi de login, non-superuser, non-BYPASSRLS, no-create-role/DB, NOINHERIT. `erp_fixture` için target 7 tablonun tamamında RLS etkin ve sahibi `postgres`; `erp_fixture_phase22_scope` policy mevcut ve A ile B sentetik tenant ID'lerini sınırlar. `erp_fixture` target fixture tablolarında SELECT/INSERT/UPDATE almış; DELETE yok. Bu, one-time seed'in kodda sabit CI-A IDs dışına yazmaması ve mevcut row/token mismatch'te rollback etmesiyle uyumlu, ancak rol policy'si A+B kapsamlıdır.
- `erp_cloud_ci_cleanup` rolü şu an yok (read-only role catalog sorgusu); telemetry/receipt/latest-value tablolarda yalnız `erp_runtime` ve `authenticated` policy'leri görüldü. Bu nedenle GitHub benchmark cleanup role/secret henüz hazır değil. Dokümandaki dar cleanup role SQL şablonu yalnız owner tarafından ayrı onayla uygulanabilir; burada çalıştırılmadı.
- Connector DB sorgularındaki `current_user` `postgres` ve `BYPASSRLS=true` idi. Bu connector oturumu uygulamanın `erp_runtime` DSN'i değildir; gerçek runtime TLS/role preflight, effective grants via `erp_cloud_ci_cleanup`, PostgREST/Auth veya fixture seed doğrulanmış sayılmaz. `erp_runtime` privileges/policies katalogda backend trust policy olarak mevcut, fakat runner'ın runtime connection'ı denenmedi.
- Repository environment, required reviewer, branch protection/deployment rules, Actions variables/secrets GitHub API'de okunamadı (403); bunların varlığı/yokluğu bilinmiyor. Exact-SHA normal CI `47814368144` passed; bu Supabase workflow dispatch değildir.

## Kabul edilmeyen / henüz doğrulanmayan ölçümler

- Gerçek Supabase (project `dycumykhciwzplyiqftz`) yük/performance testi yapılmadı. `.env.cloud.local`, CA, gateway user config ve gerçek SQLite queue bu oturumda okunmadı/kopyalanmadı/değiştirilmedi; Supabase'e herhangi bir request/write yapılmadı.
- Gerçek Mac/Supabase 10 dakika/3500 backlog, gerçek gateway kuyruk eğimi, OPC UA poll/read süreleri ve gateway→browser live p50/p95/max yok. 5 sn live p95 kabulü doğrulanmadı.
- Frontend REST istek adetlerinin eski/yeni karşılaştırması ve gerçek browser reconnect/fanout testleri yok.
- `scripts/run_phase231_mac_benchmark.sh` canlı Mac'te henüz denenmedi. Araç yalnız API ACK/DB ve fixture sentetik yazımını ölçer; gateway SQLite queue alanlarını bilerek `null` bırakır (`touched=false`) ve UI render süresi ölçmez.
- Gateway için gerçek kullanıcı makinesinden log örneği alınmadı. Kod JSON `gateway_metrics` raporunu stdout'a unbuffered yazacak biçimde ayarlandı; kullanıcı log `tail -f` gözlemi henüz yok.

## Tek komutlu Mac testi ve koruma kuralları

Önkoşul: Mac'te mevcut `.env.cloud.local`, SSL CA ve daha önce kurulmuş `phase22-int-tenant-a` gateway config/fixtures olmalı; hiçbir setup wizard çalıştırılmaz. Cloud demo/API hazır olmalı, synthetic gateway heartbeat'i son 120 sn içinde olmamalı (çakışmayı önlemek için). Script mevcut ignored ayarları kendi makinesinde yükler, exact project/TLS read-only preflight yapar, yalnız üç sabit sentetik test makinesine yazar ve random run ID'leriyle scoped cleanup uygular. Gateway SQLite dosyasını açmaz veya değiştirmez.

Tek komut: `./scripts/run_phase231_mac_benchmark.sh`

Rapor varsayılan olarak `.demo-logs/phase231-report-<run-id>.json` konumuna yazılır. Başarılı çıkışta `cleanup_succeeded=true` ve `message_id_integrity=true` aranmalı. Hata/interrupt durumunda cleanup denetlenmeli; işlem zorla öldürülürse (`kill -9`/güç kaybı) otomatik cleanup garanti edilemez. Çıktıdaki API ACK gecikmesi ERP ekranı render p95'i değildir.

## Güvenlik / teslim sınırları

`.env.cloud.local`, SSL CA, `gateway/config.phase22-cloud.json`, `gateway-data/phase22-cloud-gateway.sqlite3` repository commit'lerine dahil edilmedi. Gerçek cloud'da migration/schema, tenant/user/PLC verisi, Auth kullanıcıları veya roller değiştirilmedi; servis/proje oluşturulmadı. PLC read-only. Gerçek Supabase acceptance ancak kullanıcının Mac benchmark raporu ve gerçek Gateway/browser ölçümleri geldikten sonra değerlendirilebilir.
