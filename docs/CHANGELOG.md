# Değişiklik günlüğü

## Phase 2 — 2026-12-05 (yerel çalışma dalı, doğrulama sürüyor)
- SQLAlchemy tenant/factory çekirdek şeması ve Alembic başlangıç migration'ı eklendi; SQLite upgrade ve PostgreSQL offline SQL üretimi başarılı.
- Supabase asymmetric JWKS JWT validation, server-side tenant/factory context ve backend kapsam kontrollü liste/telemetry history/alarm uçları eklendi.
- Telemetry idempotency receipt, transactional latest-value snapshot ve temel alarm lifecycle/ACK audit yazımı eklendi.
- İki tenantlı yerel demo seed ve çapraz tenant erişim testi eklendi.
- Supabase frontend login, recovery/reset ve TOTP challenge UI eklendi; frontend build başarılı.
- Compose Postgres migration service'i eklendi.
- Test kanıtı: 17 pytest geçti, frontend build geçti. Docker, gerçek Postgres, gerçek Supabase, MQTT E2E, Windows/PLC doğrulaması yapılmadı.
- Kullanıcının yeni ERP-SON Supabase projesi doğrulandı; salt-okunur kontrol: servisler üst seviyede healthy, `public` ERP tabloları/migration history boş, Auth self-signup açık ve redirect allowlist boş. Uzak schema/Auth/secret/data değişikliği yapılmadı.

## Phase 1 — önceki doğrulanmış değişiklikler
- OPC UA simülatör/gateway, SQLite store-and-forward ve API ACK sonrası queue deletion.
- Dashboard telemetri/quality/alarm, API outage manuel test; 8 pytest geçti.
- CI run `47505527438` Phase 1 branch snapshot'ında başarılı.
