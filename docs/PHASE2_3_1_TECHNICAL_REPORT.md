# Phase 2.3.1 — canlı kuyruk ve batch ingestion teknik raporu

**Durum: geliştirme/test aşamasında; kabul edilmedi.** Tarih: 2026-12-05 UTC. Branch: `arena/4f3d5417-erp-son`. Bu rapordaki yerel sonuçlar kullanıcı Mac mini/Supabase ölçümlerinden ayrıdır. Henüz commit, push veya Phase 2.3.1 CI sonucu yoktur.

## Başlangıç bulgusu

Kullanıcının beyan ettiği Mac mini M2/Supabase testinde 2 sn poll, batch 50, concurrency 2 ile 1015 sn içinde kuyruk net 956 mesaj büyümüş (~56,5/dk); 12:51:46 civarında 3423 pending, kaynak yaşı 964 sn olmuş ve Supabase sorgusunda 919 telemetri satırı görülmüş. Bu gözlemler kullanıcı tarafından sağlanmıştır; bu çalışma alanında tekrar üretilmiş/bağımsız doğrulanmış değildir ve 60 sn poll testleriyle aynı senaryo sayılmaz.

## Kod değişiklikleri

- `backend/app/main.py`: batch doğrulama/idempotency receipt erişimi, machine/factory/gateway scope, snapshot ve active-alarm okumalarını batch kapsamına çekme; bulk telemetry/receipt yazımları; PostgreSQL koşullu snapshot upsert; yalnız en yeni snapshot'a göre alarm lifecycle; SQL statement/executemany/DB execute/transaction/backend süreleri ve kabul/duplicate/retry/reject sonuçları. DB statement gecikme enjeksiyonu yalnız test/benchmark ortamında, 0–250 ms sınırıyla etkinleştirilebilir.
- `gateway/core.py`: collector, dayanıklı SQLite writer, bağımsız live/history sender, heartbeat ve rapor görevleri; lane önceliği ve lease tabanlı ACK/retry/recovery; ACK yalnız sunucu sonucu başına; her HTTP lane çağrısı için ayrı lease owner; persistent HTTP istemcisi, ayrı timeout ayarları ve bounded metrik örnekleri. Kalıcı/geçici hatalar ayrı tutulur, başarısız/transient mesaj ACK ile silinmez.
- `frontend/src/main.tsx`: canlı websocket snapshot güncellemesi, timestamp karşılaştırması; seçili trend için event’lerden ID ile tekilleştirilmiş 750 ms birleştirme; alarm isteği yalnız alarm alanı değiştiğinde ve 500 ms debounce ile; gateway health 30 sn, alarm fallback poll 60 sn. WebSocket reconnect mevcut API snapshot/history yüklemesini tetikler.
- `scripts/benchmark_telemetry_batch.py`: capped JSONL/sentetik benchmark, reusable HTTP client, response başına sonuç/ID ACK kontrolü, p50/p95 ve SQL ölçümleri, cloud için read-only preflight. Cloud yazımı ayrıca opt-in ve proje-ref onayı ister. Otomatik cleanup yoktur; bu nedenle canlı cloud yazma testi, kullanıcı açık onayı ve temizleme planı olmadan yapılmadı/yapılmamalıdır.
- `scripts/cloud_demo.py`: gateway shutdown wait konfigürasyonu; `.env.cloud.example` güncellendi. PostgreSQL 17 CI service ve opt-in PG testleri eklendi.

## Ölçüm durumu

| Ölçüm | Eski/yeni veya sonuç | Doğrulama |
|---|---|---|
| Batch SQL statement sayısı | Eski N+1 için gerçek PostgreSQL sayısı henüz alınmadı. Yeni bulk entegrasyon testi ≤10 statement ve 2 executemany çağrısı bekliyor; gerçek ölçülen sayı henüz yok. | PostgreSQL testleri yerelde opt-in URL olmadığı için 4 skipped; CI sonucu yok. |
| SQL süreleri / round-trip | Yeni API statement, executemany ve SQL süreleri raporlayacak. Sürücü statement sayısı network round-trip sayısına eşit olduğu varsayılmamalı; gerçek eski/yeni süre ve RTT alınmadı. | Doğrulanmadı. |
| Yapay 50/150/250 ms DB statement gecikmesi | Ayrı PG testi ekli; gecikme Türkiye–Tokyo gerçek RTT olarak sunulmaz. | Henüz çalıştırılmadı. |
| Yerel Python testleri | `pytest -q`: **43 passed, 4 skipped, 1 warning**. Ayrıca gateway/API/MQTT hedefli test: **19 passed**. | Son lease-owner değişikliği dahil. PG testleri skip. |
| Python compile / JSON / whitespace | py_compile, `gateway/config.example.json` JSON doğrulama ve `git diff --check` başarılı. | Son değişikliklerden sonra tekrarlandı. |
| Frontend build | `npm run build` başarılı; Vite 579.94 kB JS chunk uyarısı var. | Son websocket history batching değişikliği dahil. |
| Normal yük (3 fırın, 2 sn, ≥10 msg/s, 10 dk) | Ölçülmedi. | Kabul iddiası yok. |
| 3500 backlog, canlı p95 ≤5 sn, history boşalma ve ID bütünlüğü | Test kodu 3500 geçmiş kayıt varken live claim önceliğini kapsıyor; uçtan uca 3500 gerçek/yerel backlog boşaltımı, canlı p95 ve tam ID-set karşılaştırması yapılmadı. | Kabul iddiası yok. |
| Gerçek Supabase | Cloud preflight/yazma yapılmadı; kullanıcı dosyaları okunmadı ve değiştirilmedi. | Kabul iddiası yok. |

CI workflow dosyası PostgreSQL 17 servisiyle `ERPSON_PG_TEST_ENABLE=1` ayarlıyor. Workflow değişikliği mevcut olması CI başarısı demek değildir; exact-SHA CI kanıtı henüz yoktur.

## Güvenli çalışma sınırları

`.env.cloud.local`, CA, `gateway/config.phase22-cloud.json` ve `gateway-data/phase22-cloud-gateway.sqlite3` okunmadı/kopyalanmadı/değiştirilmedi. Gerçek Supabase, ücretli servis, kullanıcı kayıtları ve DB şeması üzerinde işlem yoktur. Kullanıcı mesajı/secret/loglara kimlik bilgisi yazılmadı. PLC salt okunur; bu faz HTTP kapsamındadır.

## Kalan doğrulama ve kullanıcı adımları

1. PostgreSQL 17 testlerini yalnız disposable izole DB/schema ile CI'da çalıştır; 4 entegrasyon testinin skip olmadığını ve logdaki SQL profillerini kaydet.
2. Localhost benchmark için geçici, sentetik tenant/gateway ve otomatik temizleme kapsamı oluştur; 3 fırın/2 sn yükünü 10 dk çalıştır, ölçüm jsonl/ID setlerini koru; 3500 backlog altında live/history lane, p50/p95, kuyruk eğimi ve ID eşitliğini doğrula.
3. Gerçek ağ RTT'sini ayrıca ölç; yapay statement-delay sonuçlarıyla karıştırma. Gerçek Supabase testi yalnız açık onay, küçük sentetik kayıt grubu ve doğrulanmış otomatik cleanup ile yapılabilir. Mevcut script cleanup yapmadığı için canlı cloud testi şu anda hazır/kabul edilebilir değildir.
4. Yedi Türkçe durum raporunu güncel tut; tüm kabul ölçümleri gerçekleşmeden Phase 2.3.1 tamamlandı deme.
5. Kabul kapıları sağlanınca mevcut branch'e commit/push ve exact SHA için GitHub CI durumunu doğrula.
