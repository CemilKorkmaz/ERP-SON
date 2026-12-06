# AI / geliştirici handoff — ERP-SON

Güncelleme 2026-12-05. Aktif dal: `arena/4f3d5417-erp-son`. Önce `git status`, diff ve güncel testleri incele; branch değiştirme.

## Ürün ve emniyet sınırları
Bu, mevcut ERP-SON repo'sunda fazlı ilerleyen OPC UA read-only telemetri ve yerel demo ERP projesidir; yeni proje ile değiştirme. Mevcut gateway/simulator, SQLite store-and-forward, FastAPI, dashboard ve `start-demo.ps1` / `start-demo.sh` davranışını koru. Gerçek PLC'ye write/control, safety bypass, uydurma PLC tag/recipe veya production MQTT anonymity kabul edilmez. Demo ölçümleri sanal olarak etiketlenmelidir.

Kullanıcı ERP için yeni Supabase `ERP-SON` projesi oluşturduğunu doğruladı. Salt-okunur son kontrolde ref `dycumykhciwzplyiqftz`, region ap-northeast-1, PostgreSQL 17.12, service status `ACTIVE_HEALTHY`. Migration history boş, `public` uygulama tablosu yok. Auth self-signup açık, auto-confirm kapalı, TOTP enroll/verify desteği açık; site URL localhost:3000 ve redirect allowlist boş. Realtime health metadata `db_connected:false` / `replication_connected:false`. Bu yeni projede hiçbir schema/Auth/secret/data değişikliği yapılmadı. GitHub repo `origin` doğru `CemilKorkmaz/ERP-SON`; Supabase Dashboard Git link durumunu mevcut connector aracıyla doğrulayamıyorum. Ücret/production etkili adımlar için onay al.

Ayrıntılı teknik handoff raporu: [`PHASE2_TECHNICAL_REPORT.md`](PHASE2_TECHNICAL_REPORT.md).

## Faz 2 yerel kod durumu
- `backend/app/models.py`: 29 SQLAlchemy tablo, tenant/factory composite FK ve Postgres JSONB/SQLite JSON variant.
- `backend/app/database.py`: `DATABASE_URL`, SQLite/PostgreSQL engine/session.
- `backend/alembic`: initial revision `fbaabff3dbfd`; `alembic.ini`; Dockerfile migration dosyalarını kopyalıyor, Compose `migrate` servisi ekli.
- `backend/app/auth.py`: Supabase asymmetric RS256/ES256 JWKS JWT doğrulama ve DB membership/factory context; local demo token branch.
- `backend/app/main.py`: rest authorization, transactional persistence/receipt/latest snapshot, alarm events and ACK audit, WebSocket scoping, demo seed.
- `frontend/src/{supabase.ts,LoginScreen.tsx,main.tsx,login.css}`: publishable-key login/recovery/MFA UI.
- `tests/test_phase2_auth_and_scoping.py`: demo tenant boundary, source-time ordering, alarm behavior, mock-key JWT checks.
- `.env.example`: yalnız placeholder secrets.

## Son doğrulanmış komutlar
- `.venv/bin/pytest -q`: 17 passed, 1 deprecation warning.
- `cd frontend && npm run build`: başarılı; JS chunk 576.36kB warning.
- `Base.metadata.create_all` in-memory SQLite: 29 tables.
- SQLite `alembic upgrade head`: başarılı.
- PostgreSQL dialect `alembic upgrade head --sql`: başarılı, 461 satır offline SQL; canlı DB değil.
- `docker compose config --quiet`: Docker CLI yoktu, test edilemedi.

Önceki Phase 1 Actions run `47505527438` pass; Faz 2 değişikliklerini kapsamıyor. Önceki Phase 1 HTTP queue evidence, MQTT E2E/real PLC/Windows kanıtı değildir.

## Öncelikli devam
1. `git diff --check`, pytest/build tekrar; migration generated model parity ve composite FKs incele.
2. Docker bulunan CI'da Compose build/up ve test Postgres/MQTT end-to-end yap; invalid gateway, duplicate QoS, API/DB outage ve application ACK sonrası queue deletion kanıtla.
3. Cloud admin provisioning/invite workflow yok: profile, active membership, role, factory_access güvenli yönetimi ve audit ekle. RLS tasarla/test et. Backend auth zorunlu; Postgres connection kendiliğinden RLS değildir.
4. Alarm lifecycle concurrent duplicate, retention, backups, timestamp/schema/rate limits test/design.
5. İstenen Turkish docs güncellemeleri: `ARCHITECTURE.md`, `PROGRESS.md`, `TEST_RESULTS.md`, `KNOWN_ISSUES.md`, `CHANGELOG.md`, `NEXT_STEPS.md`; setup/user/security/PLC docs da tutarlı tut.
6. Windows EXE yalnız Windows runner'da build + ayrı execution smoke test; gerçek PLC yalnız read-only, tesis onayıyla.

## Kesinlikle iddia etme
Hosted Supabase bağlantısı/migration/Auth, invite-only security, RLS, gerçek PostgreSQL runtime, MQTT end-to-end, Windows EXE/field deployment, Siemens/PLC test, MES/ERP breadth complete. Şu an bunların kanıtı yok.
