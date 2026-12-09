# PR #16 — Phase 2.4.1 recovery kabulü ve ölçüm düzeltmeleri

**Durum:** PR #16 açık; kodun push ve PR CI işleri başarılı. Gerçek Supabase kabulü doğrulanmış değildir.
**PR:** [#16](https://github.com/CemilKorkmaz/ERP-SON/pull/16).
**CI'da çalıştırılan uygulama kodu SHA:** `12a624cf684dcff86cf8b7e113629f9ffb291a3f`. **Push CI:** [Run 48269752749](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48269752749). **PR CI:** [Run 48269765994](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48269765994). Her iki `verify` işi başarılıdır. Bu rapor CI sonrasında güncellenen belgedir; çalıştırılabilir kaynak değişmemiştir.
**Önceki gerçek Supabase koşusu:** [Actions run 48252799006](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48252799006), test edilen SHA `49213b96b1cf2a6f4dcaf8b72597989b4b1f0935`. Bu çalışma yeni bulut iş akışı tetiklemez.

## Bulgu ve düzeltme

Koşudaki kabul kusuru Python'daki falsy `0` değerinin `or` ile `-1`'e çevrilmesiydi:

```text
int(0 or -1) == 0  -> False
```

Dolayısıyla SQLite'tan ölçülmüş gerçek boş kuyruk bile kabul edilemiyordu. Buna karşılık `or 0` biçimindeki bir “düzeltme” eksik ölçümü sıfır gibi göstererek yanlış kabul oluştururdu. Bu nedenle `scripts/gateway_recovery_acceptance.py` ortak üretim kabul yolunu sağlar: yalnızca `type(value) is int` ve `value >= 0` olan ölçümler geçerlidir; `bool`, negatif, metin, `None`, eksik alan ve diğer biçimler kullanılamaz ve raporda `null` kalır.

Kabul; SQLite dosyasının varlığını, `total/history/live/blocked/in_flight/failed` sayaçlarının her birinin okunabilir ve sıfır olmasını, SQLite bütünlüğünün `ok` olmasını, zarif kapanışı ve üretilen kimliklerin geçerli ACK uzlaşmasını birlikte denetler. A/B/C senaryoları aynı ortak yordamı çağırır; senaryoya özgü ek başarısızlıklar ayrı nedenlerle raporlanır. Son ölçüm her senaryoda Gateway durdurulduktan sonra salt okunur SQLite incelemesinden alınır.

## Önceki CI kapsamındaki boşluk

Önceki yerel regresyon/ayrı backlog testleri üretim Gateway göndericisini, gerçek FastAPI uygulamasını ve disposable PostgreSQL'i çalıştırabiliyordu; fakat bu, bulut iş akışının `_scenario_a/_scenario_b/_scenario_c` kabul ve rapor yolunun çağrıldığı anlamına gelmiyordu. Bu nedenle yeşil PostgreSQL regresyonu, kusurlu `int(final.get("total") or -1) == 0` koşulunu yakalamadı. PR, ortak kabul fonksiyonunu hem bulut senaryo uygulamasında hem PostgreSQL entegrasyon senaryolarında kullanır; doğrudan hata sınıfı testleri ve gerçek rapor yazıcısı testi de eklenir. CI, disposable PostgreSQL 17 ve sentetik kimlik bilgileriyle A/B/C üretim Gateway senaryolarını çalıştırmaya devam eder. Bu kanıt gerçek Supabase kanıtı değildir.

## Ölçümler ve kabul durumu

Run `48252799006` için verilen kanıt: 621 üretilmiş/ACK edilmiş kimlik; 621 telemetry ve receipt; bilinmeyen, eksik veya yinelenen kimlik yok; A/B/C SQLite bütünlüğü `ok`; temizlik başarılı. Bununla birlikte çalışma `queue_empty=false` olarak başarısız oldu. **Son SQLite kuyruk sayaçlarının sayısal dökümü mevcut bulut raporunda sağlanmadı.** Bu nedenle o gerçek Supabase çalışmasının `outbound/pending/in-flight/failed/blocked` son sayıları bilinmiyor ve burada sıfır varsayılmıyor.

PR CI'daki düzeltilmiş ortak cloud senaryo fonksiyonları disposable PostgreSQL 17 üzerinde çalıştı. A/B/C'nin her birinde Gateway durduktan sonra ölçülen `total/history/live/blocked/in_flight/failed` sayaçları ayrı ayrı `0`; kabul nedenleri boştu. Bu **disposable PostgreSQL CI sonucu** gerçek Supabase run `48252799006` için geriye dönük bir kuyruk ölçümü veya cloud kabulü değildir.

Önceden sağlanan A kanıtı: kesinti `120.021 s`; 447 bağımsız kaynak + 60 seed kimliği; 507/507 üretilen/ACK; başlangıç kuyruk 63, tepe 243, artış 180; 574 proxy tarafından engellenen HTTP istek/yanıt; 1.509 retry audit olayı; en yüksek retry denemesi 8; en yüksek bekleme `147.467 s`; drain `147.834 s`; geri yükleme sonrası örnekleme `149.916 s`; zarif duruş ve SQLite integrity `ok`. Bunlar önceki Supabase koşusuna ait, yeni ölçümlerle değiştirilmemelidir.

Final SHA'nın disposable PostgreSQL 17 gerçek `_scenario_a/_scenario_b/_scenario_c` CI kanıtı (ayrıca [PR CI annotation çıktısı](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/48269765994)):

| Senaryo | Kesinti / ölçüm | Mesaj başına retry audit | Proxy istek popülasyonu | Durdurma sonrası SQLite sayaçları | Ek doğrulama |
|---|---:|---:|---:|---|---|
| A | outage `120.081 s`; tepe kuyruk `240` | `1,511`; max attempts `8` | kasıtlı kesinti `613` HTTP isteği | `total/history/live/blocked/in_flight/failed = 0/0/0/0/0/0` | kabul nedenleri boş |
| B | restart→ilk kaynak okuması `0.309 s`; başlangıç `0.151 s`; lease kurtarma `40.955 s` | `290` | bloklu/lost-ACK olayları toplamı `140` | `0/0/0/0/0/0` | ilk kaynak okuması proxy ve lease blokluyken gözlendi; kabul nedenleri boş |
| C | hedef lost-ACK | `1` | lost-ACK istek `1` | `0/0/0/0/0/0` | hedef başına telemetry `1`, receipt `1`; kabul nedenleri boş |

A'daki 613 istek ile 1.511 retry olayı farklı sayım birimleridir; ikincisi mesaj başına, birincisi HTTP istek başınadır. B'nin 0.309 saniyesi disposable PostgreSQL CI'daki yeni zaman damgası yönteminin sonucudur; gerçek Supabase eski 38.837 saniyesinin geriye dönük yeniden ölçümü değildir.

## Retry popülasyonlarının yorumu

1.509 retry sayısı, SQLite audit tablosundaki **mesaj başına** `retry` olaylarının sayısıdır. 574 sayısı proxy'nin engellediği **HTTP istek/yanıtlarının** sayısıdır; bir istek çok sayıda mesaj taşıyabildiği için aynı payda değildir. Proxy `503` yanıtı verir; bu sayıyı doğrudan TCP/HTTP transport exception olarak adlandırmak doğru değildir. Yeni rapor retry audit olaylarını, proxy 503 isteklerini, kasıtlı kayıp-ACK isteklerini ve gerçek proxy-upstream transport exception'larını ayrı alanlarda tutar. Üretim göndericisi yeniden tasarlanmamıştır; mevcut kanıtta zararlı bir gönderici davranışı yeniden üretilmiş değildir.

## Scenario B zamanlaması

Eski `restart_to_first_source_seconds=38.837` ölçümü geçerli bir ilk kaynak gecikmesi değildir: gözlemci ancak Gateway yeniden başladıktan sonra, proxy hâlâ kasıtlı olarak blokluyken ve aktif SQLite lease'lerinin bitmesi beklendikten sonra devreye giriyordu; proxy daha sonra açılıyordu. Bu nedenle raporlanan değer yöntem kaynaklı olarak şişmişti. Yeni kod Gateway yeniden başlatma girişiminin duvar saati ve monotonik zamanını kaydeder; `source_read` audit zaman damgalarını lease beklenirken/proxy blokluyken de gözlemler. İlk kaynak olayı bu zaman damgalarından hesaplanır. Lease süresi kısaltılmaz; bilerek bloklanmış transport ve lease bekleme ayrı bağlamda kalır. Önceki çalışmanın audit zamanları mevcut olmadığı için 38.837 saniye geriye dönük düzeltilemez.

## Scenario C hedef kimliği

Kayıp-ACK hedef kimliği için ayrı reconciliation; aynı kimliğin tekrar gönderildiğini, ilk sunucu commit'inin doğrulandığını ve hedef başına **tam olarak bir** telemetry satırı ile bir ingestion receipt bulunduğunu doğrular. Genel duplicate sayacının sıfır olması bu hedefli denetimin yerine geçmez.

## Kapsam ve güvenlik

- 120 saniyelik kesinti, mevcut crash/kayıp-ACK profilleri, 3.500 kayıtlı backlog regresyonu, slow-success planlaması, HTTP/browser/OPC UA kontrolleri korunur.
- Gerçek Supabase ayarları, RLS/roller, izinler, parolalar, sırlar, Gateway token'ları, bağlantı limitleri veya sahibin Mac SQLite dosyaları değiştirilmez.
- Gerçek bulut workflow'u çalıştırılmaz; owner'ın düzeltilmiş workflow'u ayrıca çalıştırması gerekir.
- Üç ilgisiz, izlenmeyen ZIP arşivi korunur ve Git'e eklenmez.

## Doğrulamalar ve belirsizlikler

Yerelde `.venv/bin/pytest -q --tb=short` **143 passed, 29 skipped** verdi; atlanan testler PostgreSQL 17/CI servis gerektirir. Ortak kabul birim testleri **9 passed**. `py_compile` ve `git diff --check` başarılı.

PR #16, PostgreSQL 17 disposable servisi ve sentetik kimlik bilgileriyle hem mevcut A/B/C sender regressions hem de `cloud_gateway_offline_recovery_e2e._scenario_a/_scenario_b/_scenario_c` gerçek senaryo fonksiyonlarını çalıştıran entegrasyon testini içerir. Test; her senaryonun durdurma sonrası sayaçlarını, per-scenario nedenleri ve C hedef telemetry/receipt sayısını doğrular ve sanitize edilmiş rapor yazar. CI ayrıca yavaş başarılı yanıtlı 3.500 backlog, Playwright/Chromium ve frontend build adımlarını çalıştırır. Final push ve PR CI exact SHA bağlantıları yukarıdadır; ikisi de başarılıdır. Bu kanıt disposable PostgreSQL kanıtıdır, Supabase kanıtı değildir.
