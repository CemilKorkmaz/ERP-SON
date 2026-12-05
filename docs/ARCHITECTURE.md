# Mimari ve ilk dikey dilim

```text
Sanal/gerçek OPC UA server (read-only)
       ↓ OPC UA polling (tag listesi config)
Factory Gateway ── SQLite WAL/FULL queue ── MQTT QoS1 → MQTT broker
      │                                               ↓
      └── HTTP demo taşıması (commit ACK)        ingestion worker
                                                      ↓ DB commit
                                      PostgreSQL (Compose) / SQLite (demo)
                                                      ↓
                                    REST snapshot + WebSocket live stream
                                                      ↓
                                          React/Vite ERP paneli
```

## Modül sınırları

- `simulator/server.py`: deterministik thermal model; `simulator/app.py` OPC UA'yı ve sadece test içi kontrol REST API'sini aynı process lifecycle içinde yönetir.
- `gateway/core.py`: asenkron OPC UA poller, durable SQLite outbound queue ve MQTT QoS1/HTTP aktarımı. Gateway UI/service installer bu ilk dilimde yoktur.
- `backend/app/main.py`: FastAPI API, telemetry SQLAlchemy modeli, schema validation, gateway allowlist, message-id unique constraint/idempotent insert, WebSocket yayınları.
- `backend/worker.py`: MQTT telemetry subscriber; topic/payload eşleşmesi ve konfigüre allowlist kontrolünden sonra DB commit; ancak ardından ingestion ACK. API sürecindeki ack subscriber, commit ACK'i kendi tenant-scoped WebSocket istemcilerine yayar.
- `frontend/`: React + TypeScript operasyon paneli; REST son değerleri yeniler, WebSocket güncellemeyi tetikler; simülasyon verileri açıkça etiketlenir.

SQLite yerel demo için. Compose PostgreSQL 16 kullanır; TimescaleDB henüz etkinleştirilmemiştir. UTC kabul edilir, tarayıcı zaman dilimi formatlaması lokal locale'e dayanır; fabrika timezone ayar modeli henüz yoktur.

## Güven sınırları

Gerçek PLC salt okunur olmalıdır. Bu projede OPC UA username/password/sertifika parametreleri konfigürasyonda uygulanmış hale gelmedi; asyncua bağlantısı demo anonymous endpoint'e gider. Gerçek cihazla kullanılmadan OPC UA güvenlik politikası/certificate trust, server role ve TIA yapılandırması eklenecek ve sahada doğrulanacaktır. Demo broker anonymous'tur fakat host loopback'e bağlanmıştır. İnternet-facing deployment için bu compose dosyası değiştirilmeden kullanılmamalıdır.

## Veri akışı ve teslim garantisi

Gateway mesajı önce SQLite'a yazıp commit eder. MQTT QoS 1 broker teslimi queue silmek için yeterli değildir. Worker `persist()` transaction commit'i ve unique `message_id` kontrolünden sonra `/ingestion-ack` mesajı verir. Gateway ancak bu app ACK geldiğinde sıradaki kaydı siler. Gateway restart sonrası bekleyen kayıt SQLite'da kalır. HTTP yerel demo yolu da backend `accepted/message_id` cevabından sonra siler. Retry/backoff sadeleştirilmiştir; şu an kuyruk döngüsü saniyede bir tekrar dener. Disk kapasite alarmı/retention uygulaması eklenmemiştir.

## Ölçekleme notları

Makine, tenant, gateway, factory id'leri veri içinde taşınır; demo allowlist credential identity'ye bağlanır. Telemetry tablo tenant/factory/machine/time indekslidir. Kurumsal erişim matrisi, tenant ilişkisel FK'leri, RLS, time partitioning/retention, batch insert, aggregation, backpressure ve benchmark sonraki aşamadır. Gerçek ölçülmeden kapasite iddiası yoktur.
