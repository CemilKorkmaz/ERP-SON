# İlerleme raporu

Tarih: 2026-12-05. Bu rapor mevcut kaynak koduna ve gerçekten çalıştırılan testlere dayanmaktadır; ticari tamamlanmışlık iddiası değildir.

## Tamamlanan ilk dilim

- [x] Repository başlangıçta boş bir GitHub Actions workflow'u dışında boştu; uygulama iskeleti bu branch'te oluşturuldu.
- [x] Deterministik üç fırın simulator model, OPC UA server endpoint ve senaryo/arıza REST endpoint'leri.
- [x] Gateway OPC UA polling, source/time/quality payload, persistent SQLite queue, MQTT QoS1 publisher + app-level ack, HTTP demo transport.
- [x] FastAPI telemetry write/read/history/alarms/health, message-ID dedupe, role token ile tenant kapsamlı read API; WebSocket telemetry.
- [x] Vite/React responsive Türkçe dashboard; sim data label, alarm/quality/staleness için temel gösterimler.
- [x] Docker Compose PostgreSQL/Mosquitto/API/ingestion/simulator/frontend; Windows ve macOS demo scriptleri.
- [x] API idempotency, gateway identity binding, auth/scope testleri.

## Geliştirilmekte / eksik

- [ ] Alembic migration — SQLAlchemy create_all şu an şema hazırlıyor.
- [ ] Üretim kimlik sağlayıcısı, parola hash/MFA/session, tam RBAC/access management ve tenant RLS.
- [ ] OPC UA sertifika/policy validation, node browse/subscription, site-specific tag mapping validation.
- [ ] Gateway retry/backoff stratejisi, disk capacity/retention, service/UI/installer/Windows EXE.
- [ ] Tam MQTT broker ACL ve TLS prod config + certificate lifecycle.
- [ ] Üretim alarm lifecycle/acknowledgement, alarm rules/hysteresis, historian aggregation/retention.
- [ ] MES/ERP (orders, batches, recipes, energy, maintenance, inventory, shifts, OEE, reports) henüz yok.
- [ ] Dashboard login, çoklu fabrika ekranı, kapsamlı grafik tarih aralığı, export/i18n/theme/PWA.
- [ ] Backup/restore automation, audit logs, rate limiting, high availability/load testing.

## Bilinen sınırlar / teknik borç

- Demo token'ları ve local MQTT anonymous config sadece lokal izolasyonlu kullanım içindir; kimlik altyapısı üretime uygun değildir.
- `Telemetry` tablosu anahtar ve indeksleri tanımlıdır; migration, referential integrity/schema modelleme ve PostgreSQL entegrasyon testi yoktur.
- Alarm listesi gelen son telemetrideki `alarm_active`/`fault` sinyalinden hesaplanır; ayrı alarm kaydı ve acknowledgement üretmez.
- Gateway OPC UA sampling polling kullanır, OPC UA subscription ve sertifika politikasını yapılandırmaz; parse/quality dönüşümü temel düzeydedir.
- Gateway cloud queue retry sınırsız olabilir; max disk/7 günlük kapasite garantisi, disk alarmı, mesaj batching ve offline drain load testi yoktur.
- Simülatör endpoint'leri operasyon kontrolü değildir; ısıl sayılar demo varsayımlarıdır, gerçek reçete/ölçüm değildir.
- `start-demo` scriptleri ilk defa paket kurulumu için internet erişimi gerektirir; paket download Windows/macOS ortamında ayrıca doğrulanmadı.

## Test durumu

Test sonuçları `docs/TEST_RESULTS.md` içindedir. Yalnızca gerçekten çalıştırılan testler başarılı/başarısız olarak işaretlenir. Gerçek PLC, Windows EXE, MQTT broker E2E, Docker/Postgres, prod TLS ve yük testi henüz bu ortamda doğrulanmadı.

## Harici gereksinimler / gerçek donanım

Saha pilotu için uygun S7-1200 CPU/firmware/OPC UA lisansı ve tag haritası; yetkili otomasyon mühendisi; sertifika trust; OT segmentasyon/firewall/DMZ incelemesi; gerçek ölçüm/sayaç doğrulaması gerekir. Gerçek PLC'ye yazma desteklenmez. Gateway service installer için Windows build ve hedef makinede test gerekir.
