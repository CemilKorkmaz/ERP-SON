# Değişiklik günlüğü

## Phase 2.1 — 2026-12-05 (local implementation; validation in progress)
- After a live PostgreSQL migration attempt exposed a missing unique key for the existing `tags` composite FK (transaction rolled back), added `uq_tags_tenant_id` to the pushed initial migration and a conditional follow-up ensure-key step in `91485b87d171` after RLS revision `769f6b8ac412`. Inspect other deployed databases because the initial revision changed after push.
- Added tenant/factory composite FK/index changes, a data preflight that aborts on inconsistent rows, payload-hash-bound ingestion receipts, and fail-closed legacy receipt handling.
- Tightened telemetry identity/size/simulation validation, kept telemetry/receipt/latest/alarm transaction atomic, and guarded out-of-order latest-value/alarm transitions.
- Added identity-bound HMAC MQTT application ACKs after persistence, duplicate-receipt behavior, and gateway pending-queue ACK verification.
- Added Supabase Auth invite/accept path and cloud AAL2 guards for privileged provisioning actions.
- Local verification: 21 pytest passed (one Starlette/AnyIO deprecation warning), compileall passed, SQLite Alembic upgrade/check passed, and PostgreSQL offline SQL generated. First live migration attempt rolled back on missing tag unique key; after repair, core/RLS/integrity migrations applied to verified Supabase project. Metadata and transactional synthetic-role RLS isolation test passed; real JWT/PostgREST/Auth invite, broker TLS/ACL E2E, Windows, and PLC remain untested.
- Supabase ref `dycumykhciwzplyiqftz`: Auth self-signup disabled (`disable_signup=true`); three schema migration records, Alembic head `91485b87d171`, 29/29 app tables RLS-enabled, 12 SELECT policies. No persistent synthetic user/data or secret deployed.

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
