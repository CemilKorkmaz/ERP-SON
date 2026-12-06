# Test sonuçları ve kanıt sınırları

Tarih: 2026-12-05. Faz 2 yerel çalışma dalı sonuçlarıdır; bulut veya saha doğrulaması değildir.

## Faz 2 doğrulama
| Kontrol | Sonuç | Kanıt / sınır |
|---|---|---|
| Backend pytest | PASS — 17 passed, 1 warning | `.venv/bin/pytest -q`; mevcut testler + `tests/test_phase2_auth_and_scoping.py`. Uyarı: Starlette'de AnyIO `BlockingPortal` deprecation. |
| MQTT uygulama ACK koruması | PASS (birim testi) | Yalnız doğru ACK topic'indeki `accepted` mesajının queue delete çağırdığı test edildi; broker/network E2E değildir. |
| Tenant ayrımı | PASS (yerel demo) | İki demo tenant'ında token kapsamı ve başka tenant makine geçmişine 404 testi. |
| Telemetri idempotency/latest/alarm | PASS (SQLite test DB) | Tekil message receipt, out-of-order timestamp, alarm open/close, alarm ack'in PLC reset yapmaması testleri. |
| JWT kontrolleri | PASS (birim testi) | Oluşturulmuş RSA test anahtarı ile RS256 issuer/audience ve üyelik kapsamı; yanlış audience reddi. Gerçek Supabase JWKS ağı değil. |
| Schema create | PASS | `Base.metadata.create_all` in-memory SQLite; 29 tablo, son model sürümü. |
| Alembic SQLite upgrade | PASS | `DATABASE_URL=sqlite:////tmp/erp_phase2_test2.db .venv/bin/alembic upgrade head`. |
| PostgreSQL migration SQL | PASS (offline üretim) | `DATABASE_URL=postgresql+psycopg://erp:placeholder@localhost:5432/industrial_erp .venv/bin/alembic upgrade head --sql`; 461 satır. Canlı PostgreSQL'e bağlanmadı. |
| Legacy SQLite migration | PASS (synthetic fixture) | Phase 1-style telemetry row is retained in `legacy_telemetry_archive`; fresh tenant-safe telemetry table is created. No automatic legacy-row relinking/import is claimed. |
| Alembic model/schema parity | PASS (SQLite) | Fresh SQLite migration sonrası `alembic check`: “No new upgrade operations detected.” |
| Alembic downgrade | PASS (SQLite disposable DB) | `alembic downgrade base`; yalnız boş test DB'sinde denendi, production rollback runbook'u değildir. |
| Frontend build | PASS | `cd frontend && npm run build`; TypeScript ve Vite başarılı. Minified JS 576.36 kB chunk uyarısı sürüyor. |
| Docker Compose | NOT RUN | `docker compose config --quiet` denemesi başarısız: bu ortamda `docker` komutu kurulu değil. |
| Supabase proje kontrolü | PASS (salt-okunur), deploy/migration NOT RUN | Kullanıcı ERP-SON projesini doğruladı; ref `dycumykhciwzplyiqftz`. Health/Auth/schema/migration list sorgulandı; `public` ERP tablosu ve migration geçmişi boş. Uzak değişiklik yapılmadı. |
| MQTT broker → PostgreSQL → uygulama ACK | Faz 2 sonrası NOT VERIFIED | Gateway queue/QoS/application ACK tasarımı repo içinde mevcut; bu fazda uçtan uca Compose çalıştırma yok. |
| Gerçek PLC / Windows kurulum | NOT RUN | Donanım ve Windows runner mevcut doğrulaması yok. |

## Önceki Phase 1 kanıtı (ayrı tutun)
- 8 test geçti; frontend build geçti (daha eski kod).
- API kesintisinde gateway SQLite kuyruğunda 9 kayıt kaldı; API geri gelince ACK sonrası kuyruk 0 oldu.
- Simülatör kötü kalite olayı API'ye `BAD` kalite olarak ulaştı.
- GitHub Actions run `47505527438` Phase 1 kodunda başarılıydı; Phase 2 kodunu kapsamaz.

## Tekrarlama
```bash
.venv/bin/pytest -q
cd frontend && npm ci && npm run build
cd ..
DATABASE_URL=sqlite:////tmp/erp_phase2.db .venv/bin/alembic upgrade head
DATABASE_URL=postgresql+psycopg://erp:placeholder@localhost:5432/industrial_erp .venv/bin/alembic upgrade head --sql > /tmp/phase2-postgres.sql
```

`docker compose up` ve gerçek Postgres/MQTT E2E testleri Docker bulunan izole geliştirme ortamında ayrıca yapılmalıdır; yukarıdaki offline SQL üretimi gerçek DB migration'ı değildir.
