# Test sonuçları

Tarih: 2026-12-05. Başarı yalnızca aşağıda gerçekten çalıştırılan senaryolar içindir.

## Otomatik testler — PASS

| Test | Sonuç | Kapsam |
|---|---|---|
| API health / Gateway HTTP ingestion | PASS | Gerçek FastAPI TestClient ve SQLite transaction |
| Message-ID idempotency | PASS | Aynı telemetry iki kere POST edildi, unique row tek kaldı |
| Gateway identity allowlist | PASS | Aynı token ile farklı tenant identity 401 aldı |
| User auth ve tenant scoped read | PASS | Bearer olmadan 401, demo tenant telemetry scoped response |
| Naive (timezone'sız) telemetry timestamp | PASS | API 422 reddi |
| WebSocket live telemetry | PASS | Ingest commit sonrası TestClient WebSocket'te event alındı |
| SQLite Gateway queue restart / app ACK | PASS | Store kapatılıp açıldı, kayıtta kaldı; yalnızca ack ile silindi |
| Simulator thermal model → Gateway OPC UA poll | PASS | Test gerçek asyncua Server başlattı; Gateway node read edip kaynak/kalite/timestamp ile SQLite'a yazdı |
| Python compileall | PASS | backend/gateway/simulator/tests |
| Frontend TypeScript production build | PASS | `npm run build` başarılı; Vite chunk-size uyarısı var |
| JSON config doğrulama | PASS | Gateway ve PLC simulator mapping JSON |

Son test komutları: `.venv/bin/pytest -q` (8 passed), `npm run build` (başarılı), `.venv/bin/python -m compileall -q backend gateway simulator tests`. GitHub Actions CI run `47505527438` Linux/Python 3.11/Node 22 üzerinde pytest, `npm ci` ve production build adımlarını PASS tamamladı. Runner, actions Node 20 runtime deprecation uyarısı verdi; test başarısını etkilemedi.

## Bu oturumda canlı manuel uçtan uca test — PASS (HTTP demo transport)

- Simulator OPC UA Server (port 4840), FastAPI, Gateway OPC UA poller + kalıcı SQLite, Vite frontend proxy birlikte başlatıldı.
- UI endpoint HTTP 200 döndü; `/api/machines` üç sim makinesini gösterdi; `/api/telemetry/history` gerçek DB kayıtları, `timestamp`, `gateway_received_at`, `received_at` ile döndü.
- Simulator API'den test yüksek-sıcaklık alarmı tetiklendi; Gateway okudu, backend kaydetti ve alarm endpoint'i gösterdi. `sensor_failure` senaryosunda `BAD` kalite alanı OPC UA node'undan Gateway ve API machine snapshot'ına taşındı.
- Gateway queue backend erişilebilirken uygulama ACK sonrası sıfırlandı.
- Backend durdurulduğunda Gateway sampling/queue sürdü; 3 saniyede 9 telemetri satırı SQLite'ta bekledi. Backend yeniden başlayınca kayıtlar otomatik aktarıldı ve kuyruk sıfıra indi.

Bu gözlem kısa lokal senaryodur; uzun süreli dayanıklılık veya disk doluluğu testi değildir.

## Henüz doğrulanmadı / test edilemedi

| Senaryo | Durum | Neden |
|---|---|---|
| MQTT broker → MQTT worker → DB ACK → Gateway queue E2E | NOT TESTED | Bu ortamda Mosquitto/Docker broker yok. Kod/Compose yolu mevcut; gerçek broker ile smoke test gerekli. |
| PostgreSQL Compose integration ve restore | NOT TESTED | Docker runtime yok; yerel SQLite ile test edildi. |
| Gerçek Siemens S7-1200/TIA OPC UA | NOT TESTED | CPU, lisans, sertifika ve saha PLC yok; kodun OPC UA security/trust ayarları da henüz yok. |
| Windows PowerShell start/EXE/Windows service | NOT TESTED | Windows build/runner bu oturumda çalıştırılmadı. |
| macOS Apple Silicon | NOT TESTED | macOS cihaz yok. |
| Tenantlar arası kapsamlı saldırı/RLS/RBAC | NOT TESTED | Production identity ve tenant registry/RLS henüz yok; yalnızca configured demo-tenant read, gateway allowlist ve WebSocket tenant scoping test edildi. |
| OPC UA drop/reconnect; bir PLC giderken diğer PLC | NOT TESTED | Poller reconnect path var, dedicated multi-PLC isolation test yok. |
| 3/10/50 makine, yüzlerce kullanıcı, yüksek frekans, uzun süre | NOT TESTED | Performans/soak benchmark yapılmadı. |
| Browser görsel regression / gerçek mobil cihaz | NOT TESTED | Otomatik browser/test farm yok; responsive CSS build edildi ama cihazlarda ölçülmedi. |
| MQTT QoS1 duplicate + worker commit ack | NOT TESTED | Gerçek broker olmadığından protocol-level integration yapılmadı; HTTP idempotency/queue ack test edildi. |

MQTT broker bulunmaması ve gerçek donanım eksikliği başarı gibi raporlanmamıştır.
