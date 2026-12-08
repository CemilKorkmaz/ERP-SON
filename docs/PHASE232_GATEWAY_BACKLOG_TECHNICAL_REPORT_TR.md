# Faz 2.3.2 — Gateway backlog ve canlı telemetri teknik sonuç raporu

**Sonuç durumu:** Doğrulandı — PostgreSQL 17 push ve PR CI kontrolleri başarılı  
**Ölçüm SHA'sı:** `ac0d367048ce27c30973d69f51878d9c088d2b6f`  
**Push CI:** [48105251278](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48105251278) · başarılı  
**PR CI:** [48105269757](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48105269757) · başarılı  
**PR:** [#13](https://github.com/CemilKorkmaz/ERP-SON/pull/13) · açık; bu rapor hazırlanırken taslak

## Yönetici özeti

Önceki Gateway scheduler'ı, başarılı fakat yavaş HTTP yanıtları sırasında canlı kayıtların geçmiş kuyruğa düşmesine ve çok uzun ACK gecikmelerine yol açıyordu. Sonuç, aynı 3.500 kayıtlık geçmiş backlog ve canlı OPC UA örnekleme modeliyle önce/sonra olarak ölçüldü.

Son düzeltme, iki canlı gönderim işçisinin FIFO sırayla talep ettiği batch'leri paralel olarak uç noktaya göndermesine izin verir; ACK uygulaması ve yerel silme, claim sırasına göre seri hale getirilir. Böylece geç dönen eski bir yanıt, daha yeni bir batch'in ACK'siyle geçilemez. Geçmiş kuyruğu için ayrı bir işçi korunur. Nihai yavaş-başarı profilinde canlı ACK P95 değeri **282.712,287 ms'den 6.526,14 ms'ye** indi (yaklaşık **%97,69 azalma / 43,3 kat daha düşük**); 10 saniyeyi aşan canlı ACK sayısı **249'dan sıfıra**, demoted edilen canlı kayıt sayısı **468'den sıfıra** düştü.

## Ölçüm profili ve kanıt sınırı

- Üretim Gateway süreci, SQLite kalıcı outbound kuyruğu ve gerçek FastAPI ingest endpoint'i kullanıldı; CI veritabanı PostgreSQL 17 disposable servistir.
- Her iki profilde 3.500 geçmiş kayıt, üç sentetik OPC UA makinesi, 2 saniyelik hedef örnekleme, en az 120 saniyelik canlı üretim ve 50 kayıtlık batch kullanıldı.
- Yavaş-başarı testinde gerçek ingestion transaction'ı tamamlandıktan ve ACK gövdesi hazırlandıktan sonra yanıtlar döngüsel olarak 3/4/6 saniye geciktirildi. Yapay HTTP hatası üretilmedi.
- Stage ölçümü Gateway içi aşamalarda monotonic saat; API aşamalarında istek başına auth, pool, transaction, commit ve receive zamanları kullanır. Canlı kaynak/DB saatleri arasındaki fark cross-host saat belirsizliğini içerir; bu belirsizlik ölçülmemiştir.
- Bu sonuçlar disposable PostgreSQL davranışını kanıtlar; **Supabase veya Supavisor gecikmesini, üretim etkisini ya da gerçek PLC davranışını kanıtlamaz**. Bu çalışma sırasında gerçek cloud workflow dispatch edilmedi ve Supabase ayarları değiştirilmedi.

## Önce / sonra sonuçları

| Ölçüt | Scheduler öncesi | Nihai scheduler sonrası |
|---|---:|---:|
| CI revizyonu | `7ca0b9229597ff2103bbc4637a942add6925c1aa` | `ac0d367048ce27c30973d69f51878d9c088d2b6f` |
| Geçmiş kaynak / ACK | 3.500 / 3.500 | 3.500 / 3.500 |
| Canlı kaynak / ACK | 471 / 471 | 504 / 504 canlı claim tanığı; kaynak manifesti, ACK ve kalıcılık reconciled |
| Canlı kayıtların history'ye demotion'ı | 468 | 0 |
| İlk olarak history lane'de claim edilen canlı kayıt | 249 | 0 |
| Canlı kaynak→ACK P95 | 282.712,287 ms | 6.526,14 ms |
| Canlı ACK gecikmesi >10 saniye | 249 | 0 |
| Canlı ACK gecikmesi >30 saniye | 243 | 0 |
| Canlı ACK gecikmesi >60 saniye | 219 | 0 |
| Gateway enqueue→ilk claim P95 | 297.603,884 ms | Final yavaş-başarı raporunda ayrıca yayımlanmamış |
| Geçmiş ACK throughput | 11,313 kayıt/s | Backlog tam ACK'lendi; kıyas için final slow-success özetinde throughput değeri yayımlanmamış |
| Retry / HTTP error | 0 / 0 | 0 / 0 |
| Son kuyruk / settlement | Kuyruk boş; settlement başarılı | Kuyruk boş; settlement başarılı |
| Yavaş yanıt döngüsü | 3/4/6 saniye, başarılı | 3/4/6 saniye, başarılı ve doğrulanmış |

Nihai yavaş-başarı CI özetindeki ilave değerler: **504** canlı claim tanığı; demotion **0**; >10 saniyelik ACK **0**; canlı kaynak→ACK P95 **6.526,14 ms**; retry/HTTP error **0/0**. Bu profilin bütün acceptance assertions'ları push ve PR CI'da geçti.

## Düzeltme ve bağımsız kanıt

1. Lane ataması SQLite'a yazıldığında sabitlenir: daha yeni aynı-makine örneği eski, ACK edilmemiş canlı işi history'ye taşımaz; yaşlanma da canlı kaydı otomatik demote etmez.
2. Canlı batch claim'leri sıralı ve FIFO'dur. İki canlı HTTP isteği eşzamanlı çalışabilir, ancak yanıt işleme ve ACK commit'leri claim sırasını korur. Bir history işçisi bağımsız backlog ilerlemesini sürdürür.
3. Kaynak-okuma manifesti, durable enqueue'dan önce fsync edilir ve geçerli JSONL satır sonları kullanır. Manifest kaynak tanıkları; SQLite event'leri, ACK'ler, telemetry ve receipt kayıtlarıyla karşılaştırılır. İlk CI denemesinde literal `\\n` yazılması nedeniyle manifest sayısı sıfırdı; serialization düzeltmesi sonrası reconciliation başarılı oldu.
4. Raporlama ham ID/payload yerine allowlist edilmiş sayaç ve percentilleri dışarı verir. Gateway/API stage ölçümleri, saat anomalileri ve DB arrival/snapshot güncelliği kanıt kapsamı açıkça belirtilerek raporlanır.

## CI ve yerel doğrulama

Ölçüm SHA'sı `ac0d367048ce27c30973d69f51878d9c088d2b6f` için hem push hem PR event'indeki `verify` check'i **success** sonucuyla tamamlandı. Push run, PostgreSQL testleri, 3.500 backlog slow-success tekrarı, Playwright regression ve frontend build adımlarını geçti. PR run aynı SHA'da PostgreSQL testleri ve slow-success profilinin yanı sıra kalan browser/build adımlarını da geçti.

Yerel doğrulama: **119 passed, 26 skipped, 1 warning**; Python derleme ve `git diff --check` başarılı. PostgreSQL'e bağımlı ölçüm yerel sandbox'ta değil, CI'daki PostgreSQL 17 disposable serviste çalıştırıldı.

## Operasyonel kapsam

Bu değişiklik PR #13'tedir. PR birleştirilmedi; gerçek cloud workflow dispatch edilmedi; Supabase role, RLS, grant, secret, connection limit veya fixture ayarı değiştirilmedi. Supabase/Supavisor canlı doğrulaması, açık ve ayrı bir owner-onaylı işlem gerektirir.
