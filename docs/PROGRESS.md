# Phase 2 ilerleme durumu

Güncelleme: 2026-12-05. Bu belge yalnızca bu depo/çalışma dalında gerçekten bulunan ve çalıştırılmış işleri bildirir.

## Gerçekleşen
- SQLAlchemy tabanlı 29 tablo çekirdek şeması: tenant/üyelik/rol/fabrika erişimi, makine/PLC/tag eşlemesi, gateway, telemetri, son değer, alarm/acknowledgement, üretim/bakım iskeletleri, bildirim/audit ve gateway sağlık tabloları.
- PostgreSQL ve SQLite seçimi `DATABASE_URL` ile; Alembic başlangıç revizyonu `backend/alembic/versions/fbaabff3dbfd_initial_core_schema.py`.
- Supabase asimetrik ES256/RS256 JWT imza, issuer/audience/expiry kontrolleri ve DB'den yüklenen üyelik/fabrika kapsamı için backend doğrulayıcı.
- REST listeleme ve geçmiş uçları tenant/fabrika kapsamına alındı; alarm yaşam döngüsü, onay ve audit kaydı yazımı eklendi. Onay, PLC alarmını sıfırlamaz.
- Telemetri idempotency receipt, tek transaction içinde kalıcı kayıt + en son değer güncellemesi; eski kaynak zaman damgalı verinin güncel snapshot'ı ezmesi engelleniyor.
- Yerel demo için ayrı iki tenant ve demo token'ları; kapsam izolasyonu test edildi.
- Supabase JS giriş ekranı, parola yenileme ve TOTP MFA challenge akışı eklendi. Frontend yalnızca public/publishable anahtarı kullanır.
- Compose'a Alembic migration servisi eklendi; SQLite ve PostgreSQL SQL üretimi test edildi.

## Şimdilik tamamlanmış sayılmayanlar
- Kullanıcı tarafından yeni `ERP-SON` Supabase projesi ERP için ayrıldığı doğrulandı (ref `dycumykhciwzplyiqftz`, ap-northeast-1, PostgreSQL 17.12). Sağlık/Auth/schema yeniden salt-okunur kontrol edildi; hiçbir migration, Auth, secret veya veri değişikliği yapılmadı.
- Yeni Supabase projesi servis olarak ACTIVE_HEALTHY görünse de `public` şemasında uygulama tabloları ve migration geçmişi yok. Gerçek hosted DB/Auth login, RLS politikaları, davet API'si ve kullanıcı/tenant provision yönetimi test edilmedi. Auth self-signup açık (`disable_signup:false`); email auto-confirm kapalı. Profil/üyelik/fabrika provision ve invite-only kararı bekliyor.
- MQTT worker'ın canlı broker/PostgreSQL E2E'si bu faz değişikliklerinden sonra çalıştırılmadı; yalnız mevcut gateway/queue testleri ve API birim testi kanıtları var. Broker demo ayarı anonim erişimlidir ve yalnız localhost/demo içindir.
- MES, stok, ERP entegrasyonu, bakım iş akışı, enerji, üretim emri yönetim ekranları tamamlanmış ürün değildir; bazıları sadece veri modeli düzeyinde.
- Gerçek PLC/Siemens, gerçek fabrika ağı, Windows EXE/installer veya saha kurulum kanıtı yoktur.

## Son test kanıtı
- `.venv/bin/pytest -q`: **17 passed**, bir Starlette/AnyIO deprecation warning.
- `frontend/npm run build`: **başarılı**, TypeScript + Vite; 576.36 kB minified JS parçası için uyarı.
- SQLite Alembic `upgrade head`: başarılı; 29 tablo için `Base.metadata.create_all` smoke test de başarılı.
- PostgreSQL dialect `alembic upgrade head --sql`: başarılı, 461 satır SQL üretildi; gerçek PostgreSQL bağlantısı değil.
- `docker compose config --quiet`: çalıştırılamadı, ortamda Docker CLI yok.
- GitHub CI bu yerel Phase 2 değişiklikleri için henüz çalıştırılmadı.

Önceki Phase 1 CI: run `47505527438` başarılıydı; Phase 2 değişikliklerini kapsamaz.
