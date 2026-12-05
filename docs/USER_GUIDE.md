# Demo operatör kılavuzu

1. Windows veya macOS kurulum yönergesini izleyerek yerel servisleri çalıştırın. İlk yüklemede data kaynak etiketi açıkça **Simülasyon** olarak görünmelidir.
2. Web panelinde üç makinenin son ölçümlerini ve örnek trend panelini inceleyin. Hiç ölçüm alınmadığında sıcaklık değerleri `—` kalır; sıfır gösterilmez.
3. API docs'ta `GET /api/simulator/machines` sim makine durumunu verir. Sim senaryosu `POST /api/simulator/machines/{machine_id}/scenario` body örneği `{"scenario":"HOLDING","target_temperature":680}`. Allowed states: OFF, HEATING, HOLDING, PRODUCTION, COOLING, FAULT, MAINTENANCE.
4. Test alarmı için `POST /api/simulator/machines/furnace-melt-01/events` body `{"event":"high_temperature","enabled":true}`; başka event: `gas_pressure`, `sensor_failure`, `motor_fault`. Bu yalnızca simülasyon verisini değiştirir.
5. Gateway poller config'i `gateway/config.example.json` temel alır. Gerçek PLC node id'si, birimi ve scaling bilgisi sahaya göre uzman mühendisçe tanımlanır. Demo script HTTP transport kullanır; Compose MQTT worker ile MQTT transport ayrıdır.
6. API `/api/telemetry/history?machine_id=furnace-melt-01` ve `/api/alarms` role token gerektirir. Dashboard Viewer token'ını kaynakta demo amaçlı alır.

Dashboard trend kartının geçici çizimi gerçek telemetri sample'larıyla tarihsel historian sorgusu değildir; canlı en son sıcaklık geldiğinde görünür ve örnek/özet sunumdur. Alarm feed basit alanlardan türetilir. Alarm acknowledgement, production orders, bakım emirleri veya fiziksel kontroller sunulmamıştır.
