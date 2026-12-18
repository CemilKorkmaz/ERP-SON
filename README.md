# ForgeOS — Endüstriyel izleme ve ERP temeli

Bu depo, endüstriyel izleme için ForgeOS ERP'nin **pilot sürüm adayıdır**. Salt-okunur OPC UA → dayanıklı Gateway kuyruğu → FastAPI/PostgreSQL (Supabase) → web canlı görünümü hattı, müşteri izolasyonu ve Windows üretim servis kurulumu için geliştirilmiştir. Tam kapsamlı MES/ERP, PLC kontrol ürünü veya güvenlik sertifikalı üretim sistemi değildir.

**[Pilot paket ve kurulum başlangıç kılavuzu](docs/PILOT_RELEASE_START_TR.md)** — aynı commit kaynak arşivi, Windows Setup.exe ve SHA-256 manifesti, başarılı Windows Actions çalışmasının pilot artifact'inde hazırlanır. Aynı main commit için backend CI ve saha kabulü ayrıca doğrulanmalıdır. Gerçek fabrika/üretim onayı henüz yoktur.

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

Demo erişim belirteçleri README'yi kolaylaştırmak için gösterilmiştir; gerçek parola/kimlik doğrulama yerine geçmez. Faz 5 araçları yeni müşteri profili, RLS/grants ve doğrulanmış ilk admin için korumalı hazırlık sağlar. Mevcut test projesi korunur; gerçek müşteri login, SMTP/MFA ve saha kabulü ayrıca doğrulanır. Üretim kurulumu öncesi canlı Auth/MFA/JWT, tenant/fabrika yetki testleri, secret vault, TLS, broker ACL, rate limit, audit ve backup/restore doğrulanmalıdır. Fiziksel PLC yazma endpoint'i yoktur. Simulator kontrol endpoint'leri yalnızca test içindir; üretimde `SIM_CONTROL_ENABLED=false` ile kapatılmalıdır. PLC doğrudan internete açılmaz.

## Mimari ve dokümantasyon

- [Mimari](docs/ARCHITECTURE.md) · [Gelişim planı](docs/ROADMAP.md) · [İlerleme ve sınırlamalar](docs/PROGRESS.md)
- [Test sonuçları](docs/TEST_RESULTS.md) · [PLC saha entegrasyonu](docs/PLC_INTEGRATION.md) · [Güvenlik](docs/SECURITY.md)
- [Windows](docs/WINDOWS_SETUP.md) · [macOS](docs/MACOS_SETUP.md) · [Bulut dağıtımı](docs/CLOUD_DEPLOYMENT.md) · [Kullanım kılavuzu](docs/USER_GUIDE.md)
- [API sözleşmesi](docs/API.md) · [Demo tag eşleştirmesi](plc/tag-mappings/simulator.json)

## Doğrulanmamış/henüz sağlanmayanlar

Windows EXE/Setup.exe ve PostgreSQL regresyonları CI'da disposable PLC/sunucu ve veritabanı ile test edilir. Gerçek fiziksel PLC, müşteri Supabase/Auth/MFA, gerçek Windows/Linux reboot, imzalı installer, saha güvenliği ve yedek geri yükleme henüz kabul edilmiş değildir. Ayrıntılı son kontrol listesi [pilot kılavuzunda](docs/PILOT_RELEASE_START_TR.md); önceki teknik raporlar tarihsel kanıttır.
