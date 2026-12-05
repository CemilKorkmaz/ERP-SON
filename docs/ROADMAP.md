# Yol haritası

1. **Aşama 0/1 – Simulator (ilk dilimin parçası):** thermal model, üç fırın, OPC UA node'ları, senaryo/arıza REST API'si ve web dashboard içindeki temel senaryo/alarma yönelik kontrol paneli. PLC bağlantısı yalnızca sanaldır.
2. **Aşama 2 – Gateway core (ilk dilimin parçası):** OPC UA polling, SQLite WAL store-forward, MQTT QoS1 + app ACK ve HTTP demo taşıması. OPC UA discovery/subscriptions, multi-device supervision/retry politikasının iyileştirilmesi, Windows service/UI/exe bekliyor.
3. **Aşama 3 – Cloud API (temel):** telemetry API, idempotency, SQLite/PostgreSQL, MQTT ingestion, basic WebSocket. Kalıcı migrations, identity/tenant RBAC, alarms domain, gateway provisioning bekliyor.
4. **Aşama 4 – ERP dashboard (temel):** canlı sim telemetrisi, trend, makine ve alarm görünümü, responsive UI. Üretim/history filtreleri/export, kullanıcı girişi ve tam sayfa navigasyon bekliyor.
5. **Aşama 5 – Gateway Windows app:** henüz başlamadı; Qt UI/service, installer ve Windows runner build.
6. **Aşama 6 – MES/ERP:** production orders/batches/recipes, energy tariff and meter, work orders, inventory, shifts, reports; henüz başlamadı.
7. **Aşama 7 – Ticari sertleştirme:** OIDC/MFA, tenant data isolation, gateway activation/revocation, audit, TLS/ACL, backups, PWA, load/security tests.
8. **Aşama 8 – Saha pilot:** yetkili saha/otomasyon/metalurji ekibi, read-only PLC, tag eşleme, HMI karşılaştırma, OT network review, soak/offline test. Gerçek donanım ve saha onayı gerektirir.

## Yakın öncelik

- MQTT broker auth/TLS/topic ACL + gateway provisioning/credential lifecycle.
- Alembic migration ve PostgreSQL integration/restore testleri.
- Tarayıcıda simulator control UI ile güvenli dev gating.
- Kalıcı user/role/factory access ve cross-tenant test matrisi.
- Gateway reconnect, backoff, disk limit/alarms, per-device isolation.
