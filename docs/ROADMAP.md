# Yol haritası

1. **Aşama 0/1 – Simulator (ilk dilimin parçası):** thermal model, üç fırın, OPC UA node'ları, senaryo/arıza REST API'si ve web dashboard içindeki temel senaryo/alarma yönelik kontrol paneli. PLC bağlantısı yalnızca sanaldır.
2. **Aşama 2 – Gateway core (ilk dilimin parçası):** OPC UA polling, SQLite WAL store-forward, MQTT QoS1 + app ACK ve HTTP demo taşıması. OPC UA discovery/subscriptions, multi-device supervision/retry politikasının iyileştirilmesi, Windows service/UI/exe bekliyor.
3. **Aşama 3 – Cloud API (temel):** telemetry API, idempotency, SQLite/PostgreSQL, MQTT ingestion, basic WebSocket. Kalıcı migrations, identity/tenant RBAC, alarms domain, gateway provisioning bekliyor.
4. **Aşama 4 – ERP dashboard (temel):** canlı sim telemetrisi, trend, makine ve alarm görünümü, responsive UI. Üretim/history filtreleri/export, kullanıcı girişi ve tam sayfa navigasyon bekliyor.
5. **Aşama 5 – Gateway Windows app:** henüz başlamadı; Qt UI/service, installer ve Windows runner build.
6. **Aşama 6 – MES/ERP:** production orders/batches/recipes, energy tariff and meter, work orders, inventory, shifts, reports; henüz başlamadı.
7. **Aşama 7 – Ticari sertleştirme:** OIDC/MFA, tenant data isolation, gateway activation/revocation, audit, TLS/ACL, backups, PWA, load/security tests.
8. **Aşama 8 – Saha pilot:** yetkili saha/otomasyon/metalurji ekibi, read-only PLC, tag eşleme, HMI karşılaştırma, OT network review, soak/offline test. Gerçek donanım ve saha onayı gerektirir.

## Phase 2.2 live integration gate (current)

The local-to-Supabase HTTP path is **blocked**, not complete: the preflight safely stopped before a connection because no runtime `DATABASE_URL`/TLS CA was present. Auth URL update returned success, but its readback and later project list returned connector 502. No synthetic Auth user, remote fixture or telemetry record was created. See `PHASE2_2_TECHNICAL_REPORT.md` for the 25-item status ledger.

Next, in order: (1) exact Connect method/host/CA and non-superuser runtime role; (2) read-only SQLAlchemy preflight and role read/write/denial/restart checks; (3) isolated fixtures and real Auth JWT/JWKS/TOTP/tenant tests; (4) ≥100 correlated HTTP messages and three end-to-end evidence chains; (5) dashboard/WebSocket; (6) only then broker TLS/auth/ACL, commit-bound app ACK, duplicate and 10-minute outage/recovery measurements; (7) persist alarm lifecycle tests. Windows app/installer and real PLC remain later phases. Keep PLC strictly read-only.

Older roadmap items above retain their original estimates; completion must be established with live evidence, not code presence or local unit tests.
