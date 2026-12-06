# ERP-SON — Phase 2.1 Teknik Teslim Raporu

**Rapor tarihi:** 2026-12-05 (UTC; Supabase connector'ın güncel read-only kontrolü bu devam oturumunda yapıldı)
**Repository:** `https://github.com/CemilKorkmaz/ERP-SON`
**Branch:** `arena/4f3d5417-erp-son`
**Başlangıç/base:** `e697852c3fb40c68457af3b9245e8c114c30e407` (`main`)
**Raporun kapsamı:** Depoda mevcut Phase 2.1 değişiklikleri, canlı Supabase'deki gözlenebilir durum, bu oturumda yeniden çalıştırılan kontroller ve tamamlanmamış Phase 2.1 kabul kriterleri. Kod, unit test, veritabanı metadatası ve gerçek saha E2E birbirinden ayrı değerlendirilmiştir.

## Sonuç — kısa ve açık cevap

Phase 2.1'in **bir bölümü uygulandı ve doğrulandı**, fakat Phase 2 tamamlanmadı ve ürün gerçek fabrikaya kurulmaya hazır değildir. Mevcut feature branch'te kaynak kodu, migrations ve testler Git checkpoint'leri olarak push edilmiştir. ERP-SON Supabase projesinde üç migration uygulanmış; bu rapor oturumunda proje kimliği yeniden kontrol edilmiş, PostgreSQL 17.12 / Alembic `91485b87d171`, 29 uygulama tablosu, 50 FK, 73 public index, 29 RLS-enabled tablo ve 12 policy read-only SQL ile yeniden gözlenmiştir. İki sentetik tenant'lı SQL rol/claim RLS deneyi daha önce transaction içinde geçmiş ve rollback edilmiştir. Bu bulgular gerçek imzalı JWT, PostgREST veya uygulama API oturumu değildir.

Bu oturumda yerel regression suite yeniden çalıştırıldı: **21 passed, 1 warning**. Fresh SQLite Alembic upgrade/parity ve Python compile geçti. Frontend build geçti, ancak 576.36 kB minified JS chunk uyarısı devam ediyor. Gerçek Supabase Auth login/invite/JWKS, simülatörden Supabase'e telemetri, gerçek MQTT broker/TLS/ACL/ACK, offline ölçümleri, Windows GUI/service/installer ve gerçek PLC testleri yapılmadı. Supabase üzerinde telemetry/tenant kayıt sayısı sıfırdır; bu nedenle doğrulanmış gerçek akış örneği yoktur.

## A. Güncel proje özeti

Phase 2.1, önceki gateway → API → DB dikey diliminin güvenilirlik ve tenant sınırlarını güçlendirdi:

- Alembic geçmişine PostgreSQL RLS/grant revision `769f6b8ac412` ve tenant/FK/receipt integrity revision `91485b87d171` eklendi. Başlangıç revision'ına `tags(tenant_id,id)` için eksik unique constraint onarımı eklendi. İlk canlı migration teşebbüsü bu eksiklik yüzünden rollback oldu; düzeltilmiş migrations sonra uygulandı.
- Telemetry kayıtları, ingestion receipt, latest snapshot ve yazılım alarm geçişleri tek transaction içinde persist ediliyor. Receipt hash, message ID'yi payload/tenant/factory/gateway kimliğiyle bağlıyor; eski timestamp'in daha yeni snapshot'ı ezmesi engelleniyor.
- MQTT worker'da topic/gateway kimliği doğrulaması ve commit sonrası HMAC imzalı application ACK kodlandı. Gateway, yalnız bekleyen queue ID'si ve imza/kimlik doğrulaması uyuşan ACK'den sonra SQLite kuyruğunu siliyor. Gerçek broker testi yok; davranış unit test düzeyinde.
- Supabase Auth invite/accept, imzalı asimetrik JWT/JWKS doğrulama ve cloud privileged provisioning için AAL2 kontrolü kaynakta mevcut. Canlı Supabase Auth kullanıcısı veya JWT ile doğrulanmadı.
- RLS/grants ve Auth public signup kapatma canlı proje üzerinde uygulandı. Aşağıda sınırlı doğrulama kapsamı açıklanmıştır.

## B. Güncel mimari ve çalışan/planlanan akış

### Kodda tanımlı dikey akış

`OPC UA PLC veya simulator (read-only) → Gateway → SQLite WAL/FULL durable queue → HTTP commit-ACK veya MQTT QoS 1 → FastAPI/ingestion worker → SQLAlchemy/Alembic DB → REST/WebSocket → React dashboard`.

- Gateway `gateway/core.py` OPC UA node'larını poll eder, message id ve source timestamp taşır, SQLite queue'ya yazar. `HttpDelivery` ve `MqttDelivery` kodu mevcuttur.
- `backend/app/main.py::persist_sync` identity/tenant/factory/gateway/machine ilişkilerini doğrular; telemetry, receipt, latest snapshot ve alarm lifecycle güncellemesini transaction içinde yapar.
- `backend/worker.py` MQTT ingress/ACK kodunu içerir. Unit testler persistence/ACK kararlarını doğrular; broker transport ve transaction sonrasında gerçek packet akışı test edilmedi.
- Frontend relative `/api/...` ve WebSocket çağrıları kullanır; Vite dev proxy `/api`yi `127.0.0.1:8000`, `/simulator`yi `127.0.0.1:8001` backend'lerine yönlendirir.
- `start-demo.sh` / `start-demo.ps1` HTTP aktarımı, SQLite DB ve simulator ile yerel demo başlatmayı hedefler. Dashboard açıkça simülasyon verisi etiketi gösterir.

### Gerçekten çalıştırıldığı gösterilenler

- Unit suite, SQLite migrations/parity ve frontend production build bu çalışma ortamında çalıştırıldı.
- Supabase connector üzerinden read-only query ile uzak PostgreSQL katalog/schema durumu gözlendi; remote Alembic revision ve migration history doğrulandı.
- Daha önce uzak DB'de transaction içi synthetic RLS rol/claim deneyi çalıştırıldı ve rollback edildi.

### Henüz gerçek uçtan uca çalıştırılmayanlar

- Bu oturumda OPC UA Simulator → Gateway → FastAPI → **Supabase** DB zinciri çalıştırılmadı; uzak DB'de telemetry/receipt/latest satırı yok.
- Frontend'in gerçek Supabase DB verisini gösterdiği kanıtlanmadı. Vite proxy local backend'e yöneliktir; Vite cloud env, backend/cloud hosting tek başına deploy edilmiş değildir. Dashboard'da demo tenant, makine isimleri ve simulation banner sabit UI içerikleridir.
- MQTT broker, TLS sertifikası, ACL, worker, Supabase DB ve gerçek application ACK birlikte test edilmedi.
- Supabase Realtime kullanılmıyor; uygulama WebSocket'i FastAPI'dir. Supabase servis health `healthy` olsa da metadata `db_connected=false`, `replication_connected=false` verdi. Bu metadata uygulama bağlantısı kanıtı değildir.

## C. Supabase değişiklik ve şema raporu

### Proje kimliği ve bağlantı biçimi

- Proje adı/ref: `ERP-SON` / `dycumykhciwzplyiqftz`.
- Region: `ap-northeast-1` (Tokyo); durum `ACTIVE_HEALTHY`.
- PostgreSQL: `17.12`.
- Bu oturumda önce `list_projects` ile ref kontrol edildi; ardından `get_project`, migration listesi, Auth config, health ve read-only SQL yalnız bu ref'e yöneltildi. Başka projeye işlem yapılmadı.
- Migration'lar Supabase connector migration çalıştırıcısı ile uygulandı; read-only doğrulama connector SQL ile yapıldı. Uygulama FastAPI'si için gerçek DSN ile doğrudan/session-pooler bağlantısı kurulup test edilmedi. DB şifresi alınmadı veya raporlanmadı.

### Uygulanan migration ve tablolar

Supabase migration history:
1. `20261206091512` — `phase2_core_schema_repaired`
2. `20261206091532` — `phase2_rls_grants`
3. `20261206091549` — `phase2_1_integrity_receipt_binding`

Remote `public.alembic_version`: **`91485b87d171`**.

29 app tables: `alarm_acknowledgements`, `alarm_events`, `alarm_rules`, `audit_logs`, `energy_readings`, `factories`, `factory_access`, `gateway_health`, `gateways`, `machine_latest_values`, `machine_status_history`, `machines`, `maintenance_orders`, `maintenance_records`, `notifications`, `permissions`, `plc_devices`, `production_batches`, `production_lines`, `production_orders`, `profiles`, `role_permissions`, `roles`, `tag_mappings`, `tags`, `telemetry`, `telemetry_ingestion_receipts`, `tenant_memberships`, `tenants`. Buna ek olarak `alembic_version` migration tablosu bulunur: public base table toplamı 30.

Read-only katalog sonucu: 50 foreign keys; `pg_indexes` içinde 73 public index; 29/29 app table'da RLS etkin; 12 policy; `authenticated` için 12 SELECT grant; `anon` için 0 public table grant. Receipt `payload_hash` `NOT NULL varchar(64)`. Tablolarda tenant/telemetry satır sayısı sıfır (estimated telemetry rows = 0); test fixture kalmamış.

### Auth ayarları ve eksik canlı testler

Bu oturumda güncel Auth metadata read-only okundu:
- `disable_signup=true`; e-posta auth açık; e-posta auto-confirm kapalı; anonim users kapalı.
- TOTP enroll/verify açık; bu ayar bütün admin hesaplarda MFA tamamlandığı veya enforcement ispatı değildir.
- JWT expiry 3600 s; refresh token rotation metadata `true`, reuse interval 10 s.
- Site URL `http://localhost:3000`; redirect allowlist boş.
- Frontend kodundaki gerçek reset callback `/reset-password`; yerel Vite adresi `http://localhost:5173`. Bu callback/URL Supabase allowlist'te yapılandırılmış değildir. Redirect URI eklenmedi; production domain uydurulmadı.
- Signing algoritması bu connector metadata'sından belirlenemedi. Gerçek project JWKS endpoint'i, signing key ve access token bu oturumda test edilmedi.
- Gerçek invite/e-posta teslimi, password login/reset/refresh/logout, TOTP enrollment/challenge, AAL2 API, revocation ve user/profile/membership provisioning test edilmedi. Uzak test kullanıcısı yok.

### Tokyo–Avrupa değerlendirmesi

Istanbul fabrikaları için Avrupa lokasyonu fiziksel mesafe nedeniyle daha düşük RTT sağlayabilir; bu bir varsayım, ölçüm değildir. Tokyo projesinden fabrikaya p50/p95 RTT/API latency ölçülmedi; regülasyon/data residency ve maliyet analizi yapılmadı. Mevcut projeyi değiştirmedim; başka proje oluşturulması veya region değişimi önerilmeden önce owner onayı, mevzuat değerlendirmesi, saha ağından performans ölçümü, yedekleme/taşıma planı gereklidir. Ayrıntı `docs/CLOUD_DEPLOYMENT.md`.

## D. Gerçek telemetri kanıtı

Bu oturumda örnek telemetry akışı **yoktur**. Supabase'de telemetry, receipt ve latest snapshot tablolarının ölçülen satır tahmini sıfırdır. Dolayısıyla aşağıdakileri birbiriyle bağlayan doğrulanmış message ID/temperature/ACK örneği sunmak uydurma olur:

| İzleme halkası | Bu rapor için sonuç |
|---|---|
| OPC UA source value / quality / source timestamp | Uzak akışta kaydedilmedi |
| Gateway message ID ve SQLite queue receipt | Uzak akışta kaydedilmedi |
| MQTT veya HTTP aktarım | Bu oturumda başlatılmadı |
| PostgreSQL ingestion receipt / telemetry / snapshot | Uzak tablolar boş; örnek yok |
| ERP dashboard değeri | Gerçek uzak DB kaydıyla eşleştirilmedi |
| Gateway'e dönen application ACK | Broker/API E2E yok |

Kodun tanımladığı akışın test edilebilirliği, bir veri yolculuğu kanıtı değildir. Yerel demo değerleri sanal olarak etiketlenmelidir; gerçek üretim/fabrika verisi gibi sunulmamalıdır.

## E. Önemli kaynak kodu ve modüller

- `backend/app/models.py`: 29 uygulama SQLAlchemy modeli; tenant/factory bağlantıları.
- `backend/alembic/versions/fbaabff3dbfd_initial_core_schema.py`: initial schema ve `uq_tags_tenant_id` onarımı.
- `backend/alembic/versions/769f6b8ac412_supabase_rls_and_api_grants.py`: PostgreSQL RLS helpers/policies/grants.
- `backend/alembic/versions/91485b87d171_phase2_1_integrity.py`: tenant integrity, composite FKs/index, receipt payload hash.
- `infrastructure/supabase/migrations/`: Alembic ile uyumlu generated PostgreSQL snapshots; canonical migration kaynağı Alembic'tir.
- `backend/app/main.py`: `persist_sync`, REST API, alarm lifecycle, invite/accept, API/WebSocket endpoints.
- `backend/app/auth.py`: `SupabaseJWKS`, `UserContext`, `_cloud_context`, `current_user`, `websocket_user`; asimetrik signature ve claim kontrolleri.
- `backend/worker.py`: MQTT worker ve commit sonrası signed ACK üretimi.
- `gateway/core.py`: `StoreAndForward`, `MqttDelivery`, `HttpDelivery`, `poll_opcua`, `run_http_gateway`.
- `frontend/src/main.tsx`, `frontend/src/supabase.ts`, `frontend/src/LoginScreen.tsx`: dashboard, Supabase client, login/reset/MFA UI. UI akışları gerçek Supabase ile doğrulanmamıştır.
- `tests/`: `test_mqtt_ack.py`, `test_mqtt_worker.py`, `test_phase2_auth_and_scoping.py`, `test_migrations.py`, `test_telemetry_api.py`, `test_gateway_simulator.py`.

## F. Test sonuçları — ortam ve sınırlarıyla

| Test / komut | Beklenen | Gerçek sonuç | Durum / sınır |
|---|---|---|---|
| `.venv/bin/pytest -q` | Regression suite geçsin | **21 passed, 1 warning, 4.53 s** | PASS; local tests/stubs/SQLite, Supabase Auth/JWT veya gerçek MQTT E2E değil. Warning: Starlette `anyio.abc.BlockingPortal` deprecated alias. |
| `python -m compileall -q backend gateway tests` | Syntax/compile geçsin | Hata yok | PASS; kaynakların çalıştığını kanıtlamaz. |
| Temporary SQLite `alembic upgrade head`, sonra `alembic check` | Tüm revisions uygulanıp model drift olmasın | Upgrade `fbaabff3dbfd → 769f6b8ac412 → 91485b87d171`; `No new upgrade operations detected` | PASS; SQLite, PostgreSQL değil. |
| `npm run build` (`frontend/`) | TypeScript + Vite build | 2,065 modules; success; JS 576.36 kB minified / 165.52 kB gzip | PASS with chunk warning; önceki ölçümle bu oturumda karşılaştırma yok, optimizasyon yapılmadı. |
| `git diff --check` | whitespace temiz | Bu oturum başlangıcında worktree temizdi; yeni rapor docs değişiklikleri için commit öncesi yeniden çalıştırılacak | Eski commit test sonucu olarak iddia edilmiyor. |
| Gizli anahtar desen taraması + tracked env listesi | Gerçek token/DSN/private key veya `.env` commit edilmemiş olsun | İhlal eşleşmesi bulunmadı; tek tracked env dosyası `.env.example` | PASS sınırlı regex scan; secrets scanner garantisi değildir. `.env.example` demo placeholder konfigürasyonudur. |
| Alembic destructive-token scan | Drop/truncate/delete migration bulunmasın | `DROP TABLE/SCHEMA/DATABASE`, `TRUNCATE`, `DELETE FROM` eşleşmesi yok | PASS; diğer migration semantiğinin güvenlik review'sunun yerine geçmez. |
| Supabase schema/read-only audit (connector; ref önceden doğrulandı) | Doğru DB revision, tablo/RLS/grant durumu | PostgreSQL 17.12; `91485b87d171`; 29 app table; 50 FK; 73 index; 29 RLS table; 12 policy; 12 authenticated SELECT grant; 0 anon table grants | PASS: metadata/schema gözlemi; app DSN connectivity, PostgREST veya kullanıcı JWT testi değil. |
| Transactional two-tenant RLS test (önceki work log) | Authenticated-role/simulated claim ile tenant izolasyonu | Assertions geçti; transaction rollback; fixture kalmadı | PASS: DB role + simulated claim. Signed JWT/PostgREST/API session değil. |
| Live migration application (prior executed action, this turn read-only verify) | Alembic head ve migrations remote | Üç named migrations mevcut; revision `91485b87d171` | PASS: remote schema change geçmişi. Bu oturumda migration tekrar edilmedi. |
| Auth invite/login/password reset/token refresh/logout/TOTP | Gerçek Supabase Auth round trip | Çalıştırılmadı; test user yok, no real token, callback allowlist boş | NOT TESTED. |
| Real signing key/JWKS JWT negative/positive tests | Gerçek project key, invalid/expired/wrong issuer/audience/signature reddi | Çalıştırılmadı; signing algorithm/JWKS token evidence yok | NOT TESTED; local mock RSA testleri ayrı. |
| MQTT TLS/auth/ACL/QoS/ACK → Supabase E2E | Authorized broker, DB commit before ACK, dedupe | Broker binary/credentials yok; Docker CLI yok; hiçbir gerçek broker kullanılmadı | NOT TESTED. |
| HTTP OPC UA → real Supabase flow | source→gateway→receipt→telemetry→snapshot→UI | Bu oturumda çalıştırılmadı; Supabase telemetry rows 0 | NOT TESTED. |
| 10-minute outage, retry, restart, queue-drain metrics | measurable no-loss/duplicate numbers | Hiçbiri ölçülmedi | NOT TESTED; tüm sayısal değerler N/A. |
| Persisted alarm lifecycle in remote PostgreSQL | durable lifecycle/restart/concurrency | Local alarm/unit tests; remote alarms yok, PG lifecycle not exercised | NOT TESTED in live PostgreSQL. |
| Docker Compose | DB/broker/backend/worker stack runs | `docker`/`docker-compose` bulunamadı | BLOCKED by environment; compose file was not executed. |
| Windows EXE/service/installer and real PLC | actual Windows install/run and approved PLC read | Bu ortam Linux; EXE/installer/service/PLC test yok | NOT TESTED. |

## G. Offline dayanıklılık raporu

Broker/backend/DB kesintisi, 10 dakika toplama, process restart, post-commit/pre-ACK crash veya long-outage queue drain testi yapılmadı. Bu yüzden üretilen, ulaştırılan, queue'ya giren, uzak DB'deki unique/retry/lost mesaj sayısı, duplicate oranı, drain süresi ve average latency **ölçülmemiştir**. Kayıp sıfırdır iddiası yoktur. Kodda SQLite store-and-forward ve ACK checks bulunması, dayanıklılık ölçümü değildir.

## H. Güvenlik raporu

- **Supabase RLS/grants:** remote metadata'da 29/29 app tables RLS, 12 SELECT policy, 12 authenticated SELECT grant, anon table grant yok; simulated claim test passed. Real JWT/PostgREST test pending.
- **Backend tenant authorization:** kodda membership/role/factory kapsamı; direct PostgreSQL connection'a JWT RLS otomatik uygulanmaz. API auth with real users not tested.
- **JWT/JWKS:** code enforces ES256/RS256, trusted `kid`, issuer/audience/exp/iat/sub; JWKS cache 15 min and refresh on unknown kid. Tests use mock key; production project algorithm/live JWKS unverified.
- **MFA:** Supabase TOTP enrollment/verification enabled; privileged backend routes check `aal2` in cloud mode. No real TOTP enrollment or backend signed AAL2 token test; not all users shown to require MFA.
- **Auth signup:** invite-only config is live; no user invited; email redirect not configured for actual Vite or production URL.
- **WebSocket:** code reuses `user_from_token` for handshake; scope is code-tested only, not real JWT/session test.
- **MQTT TLS, ACL, gateway credential auth:** production guards/settings coded; no broker/cert/auth/ACL exercise. Cannot claim secured deployment.
- **Secret management:** pattern scan found no tracked real `.env` or key match. `.env.example` has conspicuous demo/example placeholders. No secret rotation test.
- **OPC UA/PLC:** read-only design boundary preserved. No real PLC or Siemens test. No write/reset/safety bypass endpoint intentionally added.
- **Remaining risk:** no production penetration test, rate-limit/replay-window validation, secure secret provision/rotation, TLS/ACL validation, real backup/restore, or cloud deployment.

## I. Factory Gateway / Windows

| Evidence level | Status |
|---|---|
| Gateway Core source | YES — Python core and durable SQLite queue are in repository. |
| Desktop UI source | NO — no desktop UI modules. |
| Desktop UI executed | NO |
| Windows EXE built | NO |
| Installer built | NO |
| Windows Service implemented/installed | NO |
| Windows environment tested | NO — current dev environment Linux. |
| Simulator data delivered in a local demo | Scripts/tests cover local demo, but not rerun end-to-end in this continuation. |
| Real MQTT or Supabase flow from gateway | NO |
| Real PLC | NO |

Gateway desktop work is intentionally not declared complete. User requested it after real cloud/MQTT acceptance gates; these gates are still blocked. `docs/WINDOWS_SETUP.md` and `docs/GATEWAY_SETUP.md` give only the verified core/demo setup and clearly state what's absent.

## J. GitHub teslimat bilgileri

- Repository: `https://github.com/CemilKorkmaz/ERP-SON`.
- Branch: `arena/4f3d5417-erp-son`; base `e697852c3fb40c68457af3b9245e8c114c30e407`.
- Başlıca commit'ler: `a62b36f` (Phase 2 database/auth/tenant base), `d90ae09` (Phase 2.1 code), `f703a91`, `7b9751b`, `c7de719`, `e7bc036`, `b96cd4f`, `9de82ae` (documentation/status).
- Raporun commit öncesi başlangıç kontrolünde worktree clean ve HEAD/origin `b96cd4f` idi. Doküman teslim commit'i `9de82ae` push edildi; raporun GitHub state capture'ında HEAD/origin `9de82ae`, worktree clean. `main` branch'e push/merge yok.
- CI: `47647200841` success for `7b9751b`; `47647250831` success for `c7de719`; `47647290415` success for `e7bc036`; `47647348710` success for `b96cd4f`. Son görülen `9de82ae` push için ayrı CI run henüz görünmüyordu.
- `gh pr list --head arena/4f3d5417-erp-son` son kontrolünde boş. PR, release, downloadable artifact veya deployment yok.

## K. Kullanıcı test talimatları

### Yerel demo — PowerShell

Windows PowerShell'de repo kökünde:
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\start-demo.ps1
```
İlk çalıştırma Python 3.11+ / Node 20+ bağımlılıklarını kurar ve local SQLite Alembic'i uygular. UI `http://localhost:5173`, API `http://localhost:8000/docs`, simulator `http://localhost:8001/docs`, OPC UA `opc.tcp://localhost:4840/freeopcua/server/`. Demo viewer token yalnız yerel demo içindir: `demo-viewer-token`. Durdur: yeni PowerShell'de `./stop-demo.ps1`. Windows üzerinde script bu oturumda çalıştırılmadı.

### Yerel demo — macOS / Linux

Repo kökünde:
```bash
bash start-demo.sh
```
UI/API/simulator adresleri yukarıdaki gibidir. Durdur:
```bash
bash stop-demo.sh
```
macOS üzerinde bu oturumda test edilmedi.

### Compose / yerel PostgreSQL + MQTT demo

`docker` bu execution environment'ta bulunmadığından aşağıdaki compose akışı doğrulanmamıştır. Kullanıcı kendi Docker ortamında sadece local izole demo olarak:
```bash
cp .env.example .env
# .env içindeki yalnızca demo değerlerini kullanın; gerçek secret'ları kopyalamayın.
docker compose up --build
```
Servislerin network ve migration durumunu ayrıca kontrol edin; anon broker ve yerel demo varsayılanları production/plant için uygun değildir. Durdurmak için `docker compose down` (volume silen `-v` kullanmayın).

### Gerçek Supabase/PostgreSQL demo

Şu anda tamamlanmış, çalışır bir cloud demo tarifi yoktur: Supabase tabloları hazır olsa da tenant/profile/factory/gateway seed edilmemiş, remote DB'de telemetry yok, API cloud deployment yoktur. Gerçekten çalıştırmak için ayrıca onaylı backend host, DB runtime DSN/secret manager, test tenant/user/gateway provisioning, approved Auth redirect, JWT/JWKS egress ve uygulama API deployment gerekir. **Migration role DSN'ini API runtime credential olarak kullanmayın.** Secret'ları repository, browser, chat veya shell history'ye yazmayın; platform secret manager/interactive secret entry kullanın. Public/secret credentials here omitted.

### Real MQTT demo

`docker-compose.yml` local Mosquitto demo configuration uses anonymous/nonproduction configuration, and broker ACL/TLS setup was not validated. No safe real MQTT commands are claimed. Before live test configure authenticated TLS broker, per-gateway topic ACL and secret-managed credentials, then execute worker/gateway E2E on isolated test identities with logs/receipt/ACK correlation. Do not run against plant PLC or expose its endpoint.

### Gateway desktop, EXE, Windows service

There is no desktop application/EXE/installer/service in this branch. No command can launch one. Existing demo runs Python gateway in a background process; `start-demo.ps1` is not a Windows Service installer.

### Cloud Simulation Mode

Frontend env can enable Supabase login with `VITE_APP_ENV=cloud` and the public `VITE_SUPABASE_URL`, `VITE_SUPABASE_PUBLISHABLE_KEY`, but this is not a complete cloud deployment. API endpoints proxy to local `127.0.0.1:8000` in Vite dev mode, current remote callback allowlist is empty, backend runtime has no configured cloud DSN in this environment, and no invited user/test tenant exists. Do not treat setting these variables as verified cloud simulation. Use a dedicated nonproduction environment and actual authorized callback/user configuration before testing.

## L. Phase 2 / Phase 2.1 comparison

| Özellik | Phase 2 durumu | Phase 2.1 durumu | Test kanıtı | Kalan eksiklik |
|---|---|---|---|---|
| Schema history | 29 SQLAlchemy models; initial Alembic | PostgreSQL FK repair, RLS/grants and tenant-integrity revisions applied | local SQLite upgrade/parity; remote history/head `91485b87d171` | Migration history's already-pushed initial revision changed; inspect every environment and prepare backup/recovery. |
| Tenant data integrity | API/model scoping base | Composite tenant/factory FKs, receipt identity/hash | 21 local tests, remote metadata and synthetic role test | API plus real Auth users/PostgREST not tested. |
| Auth | Demo + Supabase JWT/Auth source plumbing | invite-only signup, invite/accept, AAL2 guards | local mock JWT tests; remote config `disable_signup=true` | no live invitation/login/reset/refresh/logout/MFA/JWKS tests; callback empty. |
| RLS | Earlier project lacked app schema | all 29 app tables RLS; 12 read policies/grants | remote metadata and transaction-scoped simulated claim | real signed JWT/Data API direct access cases remain. |
| Telemetry integrity | Idempotency and snapshots in code | payload-bound receipt, commit transaction includes latest/alarm | local unit test | no real gateway-to-Supabase row. |
| MQTT ACK | MQTT worker/core source | identity-bound signed ACK after DB persistence path | local mock/unit tests | no actual broker TLS/ACL, outage, QoS replay/ACK forgery. |
| Offline | SQLite queue implementation | stricter ACK before delete | local code/test coverage only | no backend/broker/DB outage or 10-minute metrics. |
| Alarms | initial telemetry alarm UI/lifecycle | persistent transaction lifecycle logic in code | local SQLite/unit suite | remote PG/restart/concurrency/source/quality validation absent. |
| Dashboard | demo dashboard and API poll/WebSocket | auth UI and remote API code path retained | Vite build succeeds | no real cloud API data; bundle warning; demo IDs/labels hard-coded. |
| Gateway Windows | Python terminal process | no desktop/Windows implementation delivered | none | GUI/service/exe/installer not started. |
| Delivery | prior commits | branch checkpointed and pushed | `b96cd4f` equals origin at start; prior CI passes through `e7bc036` | no PR/release; latest docs commit CI still pending verification. |

## M. Eleştirel değerlendirme ve sonraki sıra

- **Şu an gerçek fabrikaya kurulabilir mi?** Hayır. Güvenilir saha kurulumu için canlı auth, gateway provisioning, gerçek broker security/ACL, outage/restore, observability/backup, Windows service, site commissioning and PLC read-only review missing.
- **Gerçekten doğrulanan:** local Python tests, SQLite migrations/model parity, frontend build (with warning), remote schema migration history/catalog, limited RLS role/claim test in transaction. Supabase signup disabled remotely.
- **Yalnız kodlanan:** live Auth/JWT/JWKS paths, AAL2 guards, MQTT TLS/ACL/commit ACK behavior over broker, WebSocket multi-tenant claims, full alarm lifecycle against remote PostgreSQL.
- **Teknik borç:** pushed initial migration revision changed after branch published; invite flow has redirect/first-admin/reconciliation dependency; no runtime DB least-privilege role verified; frontend still 576.36 kB main JS and contains demo presentation assumptions; no desktop/service architecture; simple alarm key evaluator; no retention/backup/capacity design implementation.
- **Supabase yeterli mi?** DB/Auth is a component only. Always-on FastAPI, worker, authenticated MQTT broker, frontend hosting/reverse proxy and secret manager need deployment elsewhere. Supabase alone does not host these long-running processes.
- **Gerçek PLC'ye geçebilir miyiz?** Not yet. First lab OPC UA read-only simulator test and auth/TLS/queue recovery should pass; plant network, vendor credential, node list, OPC UA cert/endpoint and safety review required. No PLC writes.
- **Next priorities:** (1) provide approved test callback + disposable test identity and controlled backend runtime DSN role; (2) deploy API/worker and test signed JWT, invite/MFA, PostgREST/RLS and revoked membership; (3) provision isolated real TLS MQTT broker with ACL and correlated synthetic gateway; (4) run HTTP then MQTT commit→receipt→snapshot→ACK end-to-end; (5) measure outages and alarm lifecycle; (6) add Windows Gateway after reliability gates, with manual Windows CI build and real Windows validation; (7) address frontend chunk and deprecation warning; (8) backup/restore, capacity, latency and deployment security review.
- **Owner input/access required:** approved exact Auth callback domain/path and sender email setup; decision on first platform admin provisioning; safe secret-manager-managed runtime DB connection for least-privilege role; approved test broker/TLS/ACL configuration or test environment; Windows runner/device and installer signing expectation; actual factory network/PLC simulator site parameters; data residency requirements and Turkey RTT target; hosting approval if cost is involved.

## Safety boundary

This change set does not add PLC write/control, burner/gas valve/physical output/reset, safety bypass, or internet PLC exposure. Preserve this boundary; ERP is monitoring only, and plant HMI/safety systems remain independent.
