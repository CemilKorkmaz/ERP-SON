# Current status notice (2026-12-05)

This file is the historical Phase 2 report. For current Phase 2.1 status and evidence, use [the Phase 2.1 technical report](PHASE2_1_TECHNICAL_REPORT.md), which supersedes status claims below. This historical document is retained for context and is not the current delivery status.

---

# Phase 2 teknik durum raporu

> Historical Phase 2 snapshot. Current Phase 2.1 code, Supabase Auth setting, applied schema/RLS state, and test evidence are documented in [`PHASE2_1_TECHNICAL_REPORT.md`](PHASE2_1_TECHNICAL_REPORT.md); this earlier report's read-only/no-migration status is superseded.

**Tarih:** 2026-12-05
**Repo/branch:** `CemilKorkmaz/ERP-SON` / `arena/4f3d5417-erp-son`
**Durum:** Phase 2 yerel kodlama ve otomatik testler ilerledi; bulut, Docker E2E ve saha kanıtı bekliyor. Bu rapor gerçek çalıştırılmış kontrolleri, repo içi implementasyon ve henüz kanıtlanmamış konuları ayırır.

## 1. Yönetici özeti

Mevcut OPC UA read-only gateway, yerel SQLite store-and-forward, FastAPI ve React dashboard korunarak cloud veritabanı/auth için repository iskeleti oluşturuldu. SQLAlchemy 29 tablolu çekirdek model, Alembic migration, tenant/factory authorization, Supabase asymmetric JWT doğrulaması, Supabase JS login/MFA arayüzü ve alarm/telemetry işlem akışı eklendi. Son yerel doğrulama **17 pytest geçti**, **frontend production build geçti**. SQLite migration upgrade/downgrade, model parity ve PostgreSQL dialect offline SQL generation başarıyla kontrol edildi.

Yeni Supabase projesi kullanıcı tarafından ERP-SON için oluşturulduğu doğrulandı: `ERP-SON`, ref `dycumykhciwzplyiqftz`, ap-northeast-1, PostgreSQL 17.12. Son salt-okunur kontrolde servisler üst seviyede healthy, fakat `public` uygulama tabloları ve migration history boş; Realtime metadata `db_connected:false` / `replication_connected:false`. Auth self-signup açık, email auto-confirm kapalı, TOTP enroll/verify etkin; redirect allowlist boş. Uzak projeye hiçbir schema/Auth/secret/data değişikliği yapılmadı. Docker CLI olmadığından Compose build/up denenemedi. MQTT gerçek broker→Postgres→application ACK uçtan uca bu fazda kanıtlanmadı. Gerçek PLC, Windows installer ve saha deployment yoktur. Supabase'in GitHub repo bağlantısını mevcut connector ile doğrulama imkanı yok; yerel Git `origin` doğru `CemilKorkmaz/ERP-SON` repo'sunu gösteriyor.

## 2. Hedef mimari ve veri akışı

```text
Konfigüre OPC UA Node ID'leri
          │ read-only polling
          ▼
Gateway ── SQLite WAL/FULL durable outbound queue
          │ HTTP (local demo) veya MQTT QoS 1
          ▼
FastAPI / MQTT ingestion worker
          │ telemetry + receipt + latest + alarm aynı transaction
          ▼
SQLite local / PostgreSQL deployment target
          │ commit sonrası application-level accepted ACK
          └──────────────► gateway queue delete
```

- PLC output/write/control endpoint'i eklenmedi. Gerçek Node ID'ler ve proses reçeteleri uydurulmaz; sahada kullanıcı/uzman tarafından konfigüre edilir.
- Gateway kuyruk satırı broker QoS publish onayında değil, backend'in kalıcılığı temsil eden application ACK'sinde silinir. MQTT QoS 1 tekrar/duplicate beklenir; `message_id` receipt ve telemetry unique constraint idempotency sağlar.
- MQTT topic düzeni: `v1/{tenant}/{factory}/{gateway}/telemetry`, ACK: `v1/{tenant}/{factory}/{gateway}/ingestion-ack`. Worker ACK'yi DB commit sonrası yayınlayacak şekilde yazılmıştır. Gateway ACK handler doğru ACK topic ve `accepted` alanını kontrol eder. Worker synchronous `persist_sync` ile DB işlemini MQTT callback thread'inde tamamlar; ASGI WebSocket event loop'unu başka thread'den çalıştırmaz. API ACK listener DB'deki kayıtla eşleşen ACK'den sonra live WebSocket yayınını yapar.
- MQTT worker production modda broker credentials, TLS CA ve açık allowlist yoksa fail-closed başlatılır. Bu, broker başına/gateway başına topic ACL'in kurulu olduğunu kendi başına kanıtlamaz; operasyonel ACL şarttır.
- WebSocket kullanıcı context'i ile filtrelenir; HTTP/API'nin verdiği canlı kayıt aynı tenant ve erişilebilir fabrika kapsamında yayınlanır.

## 3. Veritabanı / migration

`backend/app/models.py` içindeki 29 tablo; tenant/profiles/roles/permissions/membership/factory access, factory/production line, gateways/PLC devices/machines/tags/mappings, telemetry/ingestion receipt/latest snapshot/status history, alarm rules/events/acknowledgements, energy, production order/batch, maintenance order/record, notification, audit ve gateway health tablolarını kapsar.

Tenant/factory ilişkileri mümkün olduğunda composite foreign key ile birlikte uygulanır. PostgreSQL için JSONB variant, SQLite için JSON kullanılır. SQLite engine foreign key doğrulamasını etkinleştirir. `backend/app/database.py` `DATABASE_URL` tabanlıdır. Alembic revision `fbaabff3dbfd` schema upgrade/downgrade içerir; Compose'da API öncesi `migrate` service olarak çalıştırılacak şekilde ayarlandı.

Phase 1 SQLite telemetry tablosu yeni tenant composite-FK tasarımından önce oluşmuş olabilir. İlk SQLite migration eski `telemetry` tablosunu silmek yerine `legacy_telemetry_archive` olarak saklayıp boş tenant-safe tabloyu oluşturur. Eski kayıtları yeni registry ile otomatik ilişkilendirme yapılmaz; tenant/machine eşlemesi olmadan sessizce görünür kılmak güvenli değildir. Sentetik legacy DB testinde archived row korundu.

**DB kanıtı:** in-memory SQLite `create_all` 29 tablo; fresh SQLite `alembic upgrade head`, `alembic check` (“No new upgrade operations detected”), `downgrade base`; legacy-table migration preservation test; PostgreSQL dialect `upgrade head --sql` 461 satır. Bunların hiçbiri canlı PostgreSQL bağlantısı veya gerçek Supabase migration'ı değildir.

## 4. Kimlik doğrulama ve yetki

- Frontend Supabase JS sadece `VITE_SUPABASE_URL` ve publishable key tüketir. Login, password recovery/reset ve TOTP challenge UI vardır; signup formu yoktur.
- Backend `auth.py` Supabase JWKS `kid` ile RS256/ES256 doğrular; issuer, audience, `exp`, `iat`, `sub` zorunlu; HMAC symmetric token kabul edilmez.
- JWT geçerli olmak tek başına tenant erişimi vermez. Aktif Profile, TenantMembership/Role ve FactoryAccess backend DB'den yüklenir. Machine/history/alarm/factory API ve WebSocket sunucu tarafında kısıtlanır. İki demo tenant testi yatay tenant erişiminin reddini doğrular.
- Rol izin kontrolü API bağımlılıklarında uygulanır. Tenant/factory membership provisioning, admin/invite workflow, rol değişim UI/API'si henüz tamamlanmadı. Cloud kullanıcı DB'de önceden provision edilmemişse reddedilir.
- Platform admin/tenant provisioning için üretime uygun bootstrap akışı yoktur. Demo token'ları yalnız yerel kullanım içindir.
- PostgreSQL doğrudan bağlantısı RLS'yi kendiliğinden enforce etmez. Supabase Data API/PostgREST/client doğrudan erişimi planlanırsa RLS politika ve saldırı testleri ayrıca gerekir; backend authorization korunmalıdır.

## 5. Telemetry ve alarm davranışı

`POST /api/telemetry/ingest` gateway token doğrular (local demo allowlist veya production DB credential hash). Telemetry, ingestion receipt, en yeni kaynak timestamp snapshot ve alarm state güncellemeleri transaction içinde yazılır. Out-of-order eski örnek geçmişe eklenir fakat son snapshot'ı ezmez ve güncel alarmı geriye dönük yeniden açmaz. Duplicate message tekrar kaydı üretmeden kabul edilir.

Basit alarm lifecycle `alarm_active`, `fault`, `*_alarm` boolean tag kenarlarını izler; tekrarlanan aktif sample aynı aktif event'in `last_seen_at` alanını günceller. Alan false olduğunda event kapanır. `POST /api/alarms/{id}/acknowledge` kayıt ve audit oluşturur; `machine_alarm_reset:false`; fiziksel alarm veya PLC durumunu değiştirmez. Genel alarm rule evaluator, severity routing, escalation ve concurrency/load proof kapsam dışıdır.

## 6. Gateway / simülatör / ERP kapsamı

- Mevcut store-and-forward SQLite WAL + FULL sync ve ACK sonrası silme davranışı korunur. Gateway HTTP demo path credential gönderir. MQTT path QoS 1 + uygulama ACK için yapılandırılmıştır.
- Gateway OPC UA polling only; `BAD`/`UNCERTAIN` quality ile kaynak timestamp korunur. Konfigüre endpoint/Node ID dışında PLC-specific tag varsayımı yoktur.
- Demo simülatör kontrolü sanal makine içindir; production sistemine/PLC'ye açılmamalıdır. Gerçek fabrika/gateway config, firewall ve servis hardening saha için ayrıca gerekir.
- Tenant/factory/machine, telemetry/history, alarms/ACK gibi temel API'ler işlevseldir. Üretim emri, bakım, enerji, stok, kalite, ERP muhasebe/MES, planlama, rapor ekranları tam backend akışıyla sunulmaz; tabloların varlığı ürün modülü tamamlandı anlamına gelmez.

## 7. Yeniden üretilebilir yerel kurulum

Linux/macOS: `./start-demo.sh`; Windows: PowerShell `./start-demo.ps1`. Python 3.11+, Node 20+, internet üzerinden bağımlılık yüklemesi gerekir. Script Alembic migration çalıştırır, backend/simulator/frontend ve HTTP gateway başlatır. API `:8000`, simulator `:8001`, OPC UA `:4840`, Vite `:5173`. Viewer demo token `demo-viewer-token`; üretim parolası değildir. `.env.example` placeholder değerler içerir.

Test/build:
```bash
.venv/bin/pytest -q
python -m compileall -q backend gateway tests
(cd frontend && npm ci && npm run build)
DATABASE_URL=sqlite:////tmp/erp.db .venv/bin/alembic upgrade head
DATABASE_URL=postgresql+psycopg://erp:placeholder@localhost:5432/industrial_erp \
  .venv/bin/alembic upgrade head --sql > /tmp/erp-postgres.sql
```

Compose demo bir Postgres/Mosquitto/API/worker/simulator/frontend topolojisi tanımlar. Mosquitto demo config anonim/yerel kullanım içindir. Docker bulunmayan bu ortamda YAML/Compose parser, image build veya runtime test kanıtı elde edilmedi. `docker compose up` çıktısı bu raporda başarılı olarak gösterilmemiştir.

## 8. Performans, güvenilirlik ve işletim

Ölçüm throughput/latency benchmark, concurrency test, Postgres pool tuning, payload rate limit, retention/partition planı, backup/PITR restore ve disaster recovery testi yapılmadı. Performans kapasitesi için sayısal SLO yoktur. JSON bundle 576.36 kB minified, Vite >500 kB warning veriyor; 165.52 kB gzip. API liste/paging büyük tenant veri hacminde load test edilmedi; history limit 5000 ile sınırlandırılmıştır.

Operasyondan önce üretim TLS, broker ACL/gateway kimlikleri, secret manager, credential rotation/revocation, rate limits, metrics/alerts, log redaction (özellikle WebSocket query token), retention, audit saklama ve backup/restore planı gerekir.

## 9. Test özeti ve açık doğrulamalar

| Alan | Kanıt |
|---|---|
| Backend | 17 pytest PASS; bir Starlette/AnyIO deprecation warning |
| Tenant/auth | demo tenant isolation, unauthenticated/API invalid gateway rejection, mock RSA JWT issuer/audience/membership |
| Telemetry/alarm | idempotency/latest timestamp/alarm lifecycle/ACK non-reset tests |
| Gateway ACK | unit test; yanlış topic queue delete yapmaz |
| Migration | SQLite fresh/legacy archive/up/down/parity PASS; PostgreSQL offline SQL generation PASS |
| Frontend | TypeScript/Vite production build PASS; bundle-size warning |
| Compose/Docker | NOT RUN — Docker CLI yok |
| Supabase | Salt-okunur proje kontrolü PASS; deploy/migration NOT RUN | Project ref `dycumykhciwzplyiqftz`; service health/auth config/table list/migration list checked. `public` ERP tablosu ve migration geçmişi boş. Hiçbir remote mutation yok. |
| MQTT real E2E/PostgreSQL runtime | NOT VERIFIED |
| Gerçek PLC / Windows build-run / saha | NOT RUN |

## 10. Sonraki karar kapıları

1. Kullanıcı dedicated ERP Supabase projesini onaylasın veya ayrı project erişimi hazırlansın. Ücret/production impact için ayrıca onay alınsın.
2. İzole Postgres+MQTT test ortamı oluşturup migration + QoS duplicate/outage + DB commit ACK + queue deletion E2E doğrulansın.
3. Güvenli admin provisioning/RLS/MFA/invite politikaları tasarlanıp gerçek project içinde yalnız onay sonrasında test edilsin.
4. Saha PLC pilotu read-only ve onaylı Node ID/network rules ile; Windows EXE ise Windows runner'da build, sonra ayrı smoke test.
