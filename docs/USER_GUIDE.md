# Demo operatör kılavuzu

1. Python 3.11+ ve Node.js 20+ ile `start-demo.ps1` (Windows) veya `start-demo.sh` (macOS/Linux) çalıştırın. İlk çalıştırma Alembic migration'ını SQLite `industrial_erp.db` üzerine uygular. Phase 1 SQLite telemetri tablosu varsa migration eski satırları kayıpsız `legacy_telemetry_archive` tablosunda saklar; otomatik olarak yeni tenant kapsamlı telemetriye bağlamaz. Önce DB yedeği alın.
2. Web panelinde ölçüm `simulation` etiketiyle görünür; bu gerçek üretim verisi değildir. Üç örnek makinenin son ölçümlerini/trendini inceleyin. Hiç ölçüm alınmadığında sıcaklık `—` kalır.
3. API docs/simülatör API üzerinden sim makine durumu `GET /api/simulator/machines`; senaryo `POST /api/simulator/machines/{machine_id}/scenario` body `{"scenario":"HOLDING","target_temperature":680}`. Allowed states: OFF, HEATING, HOLDING, PRODUCTION, COOLING, FAULT, MAINTENANCE.
4. Sim alarmı `POST /api/simulator/machines/furnace-melt-01/events` body `{"event":"high_temperature","enabled":true}`; diğer örnekler `gas_pressure`, `sensor_failure`, `motor_fault`. Bu yalnızca izole simülatör durumunu değiştirir; gerçek PLC'ye komut değildir.
5. Gateway config'i `gateway/config.example.json` temel alır. Gerçek PLC Node ID, birim ve scaling sahaya göre doğrulanır ve uzman tarafından ayarlanır; bilinmeyen PLC tag veya proses tarifi varsayılmaz. Demo launcher HTTP app-ACK kullanır. Compose MQTT ayrı demo yoludur.
6. Yerel demo API için `demo-viewer-token`, `demo-operator-token`, `demo-admin-token` token'ları yalnız geliştirme/test içindir. Cloud giriş için `VITE_APP_ENV=cloud`, Supabase URL ve publishable key gerekir; backend profil/tenant membership/factory access provision edilmiş olmalıdır. Gerçek Supabase proje login testi yapılmadı.
7. `GET /api/telemetry/history?machine_id=furnace-melt-01`, `/api/alarms` ve dashboard tenant/fabrika yetkisine tabidir. Alarm ACK yalnız audit kayıt ekler; PLC alarmını sıfırlamaz.

Bu sürüm gerçek historian sorgusu/ERP entegrasyonu/üretim planlaması değildir. MES, stok, bakım iş emri yönetimi, enerji analitiği ve Windows installer tamamlanmış sayılmaz.

## Phase 2.2 cloud test status

A guarded cloud test launcher is available in `start-cloud-demo.ps1` and `start-cloud-demo.sh`; it requires an ignored `.env.cloud.local`, exact ERP-SON project ref/Connect hostname, verified TLS CA and a restricted runtime DSN. The current environment had no DSN and stopped at preflight without launching services or writing rows. The Auth callback update was returned as successful but its readback failed with a Supabase management API 502; verify current Auth URL Configuration before login testing. Fixture/Auth scripts and the cloud launcher are preparation, not evidence of a successful remote integration. Do not present simulated machine data as cloud records.
