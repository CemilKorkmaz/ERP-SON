# ForgeOS — Endüstriyel izleme ve ERP temeli

Bu depo, ERP/MES/SCADA/IIoT ürününün **ilk, çalıştırılabilir dikey dilimidir**. Şu anki kapsam gerçek OPC UA simülatörü → salt-okunur gateway → kalıcı kuyruk → API/veritabanı → web canlı görünümü hattıdır. Alarmlar telemetri işaretlerinden türetilen temel görünüm düzeyindedir. Proje üretim sahasında kullanılmaya veya güvenlik sertifikalı olmaya hazır değildir.

## Şu anda çalışan modüller

- Üç sanal fırının deterministik, zamana bağlı sıcaklık/enerji/gaz modeli ve OPC UA sunucusu.
- OPC UA node'larını yapılandırılabilir biçimde okuyan gateway; SQLite WAL + FULL sync ile dayanıklı store-and-forward.
- MQTT QoS 1 publish/uygulama ACK akışı (`backend/worker.py`); broker ACK'i yerine veritabanı commit'i sonrası ACK ile kuyruk silinir. Yerel hızlı demo, aynı dayanıklı gateway kuyruğunu kullanarak HTTP commit-ACK aktarımı yapar.
- FastAPI, SQLite varsayılanı / PostgreSQL URL desteği, tekrar mesajda idempotency, demo tenant kapsamlı read API, WebSocket telemetry yayını.
- Türkçe responsive operasyon dashboard'u; değerler simülasyon etiketiyle, zaman damgası ve stale/quality kontrolüyle gösterilir.
- Docker Compose, Windows/macOS demo başlatma talimatları ve testler.

## Hızlı başlangıç

Ön koşullar: Python 3.11+, Node.js 20+. Kurulum adımları `docs/WINDOWS_SETUP.md` ve `docs/MACOS_SETUP.md` içinde.

```bash
# macOS/Linux
bash start-demo.sh
```

```powershell
# Windows PowerShell
.\start-demo.ps1
```

Web: <http://localhost:5173> · Backend OpenAPI: <http://localhost:8000/docs> · Simülatör kontrol/API: <http://localhost:8001/docs> · OPC UA: `opc.tcp://localhost:4840/freeopcua/server/`

Yerel demo token'ı: `demo-viewer-token` (yalnızca izole demo). Durdurmak için macOS/Linux `bash stop-demo.sh`, Windows PowerShell'de `./stop-demo.ps1`. Demo veritabanı `industrial_erp.db`, gateway kuyruğu `gateway-data/gateway.sqlite3` dosyalarında tutulur.

## MQTT/PostgreSQL Compose profili

`.env.example` kopyalanıp yalnızca yerel demo için kullanılabilir. Gerçek sırları commit etmeyin.

```bash
cp .env.example .env
# Compose MQTT/PostgreSQL/FastAPI/Simulator/Web arayüzünü başlatır:
docker compose up --build
```

Compose PostgreSQL, demo Mosquitto, FastAPI, ingestion worker, simulator ve frontend servislerini tanımlar; `migrate` one-shot servisi Alembic `upgrade head` çalıştırır. Bu Compose profili bu oturumda çalıştırılmadı (Docker CLI mevcut değildi). Mosquitto anonymous yapılandırması yalnız loopback'e map edilmiş izole demo içindir. MQTT Gateway'i local profilde açmak için `gateway/config.example.json` dosyasını `transport=mqtt`, `mqtt_host=127.0.0.1` ile kullanıp Gateway'i host'ta başlatın. Yerel script profili broker gerektirmeyen HTTP aktarımını kullanır. Canlı sistemde TLS, broker kullanıcı/sertifika kimliği ve tenant topic ACL zorunludur.

## Demo kullanıcıları ve güvenlik sınırı

Demo erişim belirteçleri README'yi kolaylaştırmak için gösterilmiştir; gerçek parola/kimlik doğrulama yerine geçmez. Bu branch'in hedef Supabase projesinde invite-only Auth ve PostgreSQL RLS/grants migration'ları uygulanmıştır; gerçek imzalı JWT/PostgREST/API akışı henüz kanıtlanmamıştır. Üretim kurulumu öncesi canlı Auth/MFA/JWT, tenant/fabrika yetki testleri, secret vault, TLS, broker ACL, rate limit, audit ve backup/restore doğrulanmalıdır. Fiziksel PLC yazma endpoint'i yoktur. Simulator kontrol endpoint'leri yalnızca test içindir; üretimde `SIM_CONTROL_ENABLED=false` ile kapatılmalıdır. PLC doğrudan internete açılmaz.

## Mimari ve dokümantasyon

- [Mimari](docs/ARCHITECTURE.md) · [Gelişim planı](docs/ROADMAP.md) · [İlerleme ve sınırlamalar](docs/PROGRESS.md)
- [Test sonuçları](docs/TEST_RESULTS.md) · [PLC saha entegrasyonu](docs/PLC_INTEGRATION.md) · [Güvenlik](docs/SECURITY.md)
- [Windows](docs/WINDOWS_SETUP.md) · [macOS](docs/MACOS_SETUP.md) · [Bulut dağıtımı](docs/CLOUD_DEPLOYMENT.md) · [Kullanım kılavuzu](docs/USER_GUIDE.md)
- [API sözleşmesi](docs/API.md) · [Demo tag eşleştirmesi](plc/tag-mappings/simulator.json)

## Doğrulanmamış/henüz sağlanmayanlar

Bu çalışma ortamında Windows EXE, gerçek PLC/Siemens S7 haberleşmesi, gerçek fabrika ağı, e-posta/push, kapsamlı MES/ERP/finans/bakım/stok, rol yönetimi arayüzü, DB migration, yedekleme ve yük testleri doğrulanmamıştır. Detaylı durum ve saha öncesi kontrol listesi `docs/PROGRESS.md` içindedir. Test edilmeyen özellik başarılıymış gibi sunulmaz.
