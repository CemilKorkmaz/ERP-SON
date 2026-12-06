# Bulut dağıtımı — hazırlık / doğrulanmamış

Bu depo cloud-ready production deployment iddiasında değildir. ERP-SON Supabase project ref `dycumykhciwzplyiqftz`, region `ap-northeast-1`, PostgreSQL 17.12. Before schema deployment, read-only inspection found no public app tables and no migration history. After reconfirming the exact ref, Auth `disable_signup` was changed to `true` (invite-only); the existing site URL `http://localhost:3000` and empty redirect allowlist remain. A first core migration attempt failed because PostgreSQL rejected a composite FK to a non-unique tag key; Supabase rolled it back. After the minimal unique-key repair, three migrations were successfully applied and verified at Alembic head `91485b87d171`. All 29 application tables have RLS enabled and 12 SELECT policies exist. A transient two-tenant policy test passed as DB role `authenticated` with a simulated claim; its transaction was rolled back and no fixtures remain. No user invite, persistent synthetic data, or secret was applied. Service health metadata reported Realtime `db_connected:false` / `replication_connected:false`. GitHub repository connection status in the Supabase Dashboard was not verified.

## Gerekli sunucu ortamı
- `APP_ENV=production`
- `DATABASE_URL=postgresql+psycopg://...` (secret manager, TLS policy/egress).
- `SUPABASE_URL` veya `SUPABASE_JWT_ISSUER=https://<project>.supabase.co/auth/v1`; `SUPABASE_JWT_AUDIENCE=authenticated`.
- `MQTT_HOST`, TLS-enabled broker, private `MQTT_USERNAME/PASSWORD`, CA path, broker per-gateway topic ACL.
- Gateway token credentials secure provisioning/rotation; production secret değerleri `.env`/Git'e commit edilmez.

Frontend build sırasında yalnız `VITE_APP_ENV=cloud`, `VITE_SUPABASE_URL`, `VITE_SUPABASE_PUBLISHABLE_KEY` verilir. Secret/service-role/database key frontend bundle'a kesinlikle verilmez.

## DB migration
Önce izole boş test database ve backup/restore ile deneyin:
```bash
export DATABASE_URL='postgresql+psycopg://...'
alembic upgrade head
alembic current
```
Compose demo'da `migrate` one-shot servis `alembic upgrade head` çalıştırır. Phase 2.1 SQLite upgrade/check and PostgreSQL offline SQL generation passed. On the verified empty Supabase project, a first migration attempt rolled back on a missing unique target; after repair, core/RLS/integrity migrations applied and remote Alembic head was verified. Docker Compose was not verified. The follow-up integrity migration is forward-only; future production migrations require exact-ref reconfirmation, existing-data preflight, backup/restore validation, schema review, and recovery runbook.

## Son salt-okunur proje kontrolü
- Proje `ACTIVE_HEALTHY`; Auth, DB, Pooler, Realtime, REST ve Storage üst seviye health healthy raporladı.
- Realtime metadata içinde `db_connected:false` ve `replication_connected:false` görüldü; Realtime gerçek kullanım öncesi ayrıca incelenmeli.
- Remote Supabase history includes `phase2_core_schema_repaired`, `phase2_rls_grants`, and `phase2_1_integrity_receipt_binding`; `public` contains 29 app tables plus `alembic_version` at `91485b87d171`. All app tables have RLS enabled; 12 SELECT policies are present. No persistent test tenants/users/telemetry were retained.
- Auth'ta `disable_signup:true` (self-signup kapalı), `mailer_autoconfirm:false` (auto-confirm kapalı), email auth açık. TOTP enroll/verify desteği açık; bu tek başına kullanıcı bazlı MFA zorunluluğunu kanıtlamaz. Site URL `http://localhost:3000` ve redirect allowlist boş görünüyor; actual deployed callback URI must be supplied by the owner and explicitly allowlisted.

## Supabase tarafı: bekleyen iş
Backend invite/accept and tenant-role/factory provisioning code exists but has not been tested against live Supabase Auth; no user has been invited and no first platform administrator is provisioned. The RLS/grants migration is applied and its table/policy metadata verified; a transient simulated subject claim test passed for PostgreSQL role `authenticated`. Live PostgREST and real Supabase JWT/API behavior remain untested. Confirm actual email callback and MFA policy before invitations. Keep backend authorization: direct PostgreSQL connections do not automatically enforce the end-user RLS context.

## Demo Compose uyarısı
`docker-compose.yml`, local demo parola varsayılanı ve anonymous Mosquitto demo config kullanır; yalnız developer loopback ağı. İnternete, plant network'e veya customer tenant'larına sunmayın. Compose health/security/scale/load test yok; Docker CLI bulunmayan ortamda çalıştırılmadı.
