# PR #11 — Supavisor oturum yaşam döngüsü ve bağlantı bütçesi

## Kapsam

Bu çalışma PR #10 sonrasındaki cloud burst engelini, bağlantı havuzunu tekrar küçültmeden ele alır. Rol limiti **4**, API havuzu **2 / overflow 0**, rezerve bağlantı **1**, burst ise **6 HTTP worker / 600 mesaj / 12 × 50** olarak kalır. 600 saniyelik kabul profili, OPC UA ve Gateway davranışı değiştirilmez. Gerçek cloud workflow'u bu çalışma kapsamında dispatch edilmez; Supabase ayarları/rolleri/secret'ları değiştirilmez.

## Run 48052564711: bilinenler ve bilinmeyenler

**Kullanıcı tarafından sağlanan ölçümler:** preflight geçti, burst başlamadı; son bütçe `limit=4`, `API pool=2`, `2 external idle`, `reserve=1`, toplam plan `5` ve limit dışıydı. Preflight DBAPI engine'ini dispose etmişti. API tanılamasında iki bağlantı denemesi, iki fiziksel bağlantı ve iki fiziksel kapama var; başarısız bağlantı yok. Bütün workload metriklerinin null ve durumun `blocked_before_workload` olması doğru.

**Kesin sonuç:** iki gözlenen idle satırının uygulama tarafından doğrulanmış havuz sahibi yoktu ve bunları bütçeden düşmek doğru olmazdı. Rapor, tek başına bu satırların hangi süreç veya dispatch tarafından oluşturulduğunu kanıtlamaz.

**Güçlü fakat henüz cloud tarafında doğrulanmamış olasılık:** burst script'i, başlangıç preflight'ına ek olarak `cloud_preflight.py`'yi tekrar çalıştırıyordu. API de bu sırada iki bağlantı açmıştı. Supavisor session-mode'un backend'leri boşta havuzda tutması ve uygulama adını dönüştürmesi nedeniyle bu ikinci preflight bu iki API backend'ini `other/idle` görmüş olabilir. Ancak aynı sayılar önceki run'lardan kalmış Supavisor backend'leriyle de açıklanabilir; run raporu kökeni kanıtlamaz.

## Supavisor kaynak kodundan doğrulanabilen protokol davranışı

İncelenen açık kaynak Supavisor snapshot'ı: [`d9f2264f9d6bf4e17c01c1f33ef27477a27ea9b7`](https://github.com/supabase/supavisor/tree/d9f2264f9d6bf4e17c01c1f33ef27477a27ea9b7).

- [`protocol/server.ex`](https://github.com/supabase/supavisor/blob/d9f2264f9d6bf4e17c01c1f33ef27477a27ea9b7/lib/supavisor/protocol/server.ex) `BackendKeyData` için Supavisor-local benzersiz PID üretir. Bu değer PostgreSQL'in `pg_stat_activity.pid` değeri değildir. Bu nedenle psycopg/libpq `connection.info.backend_pid` değerini PostgreSQL backend PID'si saymak güvenli değildir.
- [`db_handler.ex`](https://github.com/supabase/supavisor/blob/d9f2264f9d6bf4e17c01c1f33ef27477a27ea9b7/lib/supavisor/db_handler.ex) session mode'da uygulama adını `Supavisor - <client app_name>` biçiminde ayarlayan bir sorgu gönderir. Bu, uygulama adının birebir korunmadığını doğrular. Transaction mode'da bu session-specific adlandırma yolu kullanılmaz; bu PR transaction mode'a geçmez.
- [`client_handler.ex`](https://github.com/supabase/supavisor/blob/d9f2264f9d6bf4e17c01c1f33ef27477a27ea9b7/lib/supavisor/client_handler.ex) session disconnect'inde cleanup denedikten sonra başarılı durumda backend handler'ı pool'a `checkin` eder. Dolayısıyla istemci DBAPI bağlantısının kapanması, PostgreSQL backend'inin hemen kapanacağı anlamına gelmez; backend idle olarak pool'da kalabilir.

Bunlar kaynak kodundaki davranışlardır; kullanılan Supabase projesinin o run'da aynı Supavisor sürümünü, host/port/mode'u kullandığına dair canlı kanıt değildir.

## PR #11 uygulama yaklaşımı

1. `cloud_preflight.py` artık `pg_backend_pid()` ve `current_setting('application_name')` değerlerini aynı DBAPI bağlantısındaki SQL sorgusuyla okur. Protokol PID'si sadece güvenli eşitlik sayacına katkı sağlar; kayıt defterine yazılmaz.
2. API/OPC UA kayıt defterine sadece **SQL ile gözlenen backend PID** ve beklenen run-specific application name kaydedilir. Birebir ad veya bilinen `Supavisor - <run label>` biçimi eşleşmelidir. PID ve ham application name runner dışına çıkmaz. Bilinmeyen yeniden yazımlar ve eşleşmeyen PIDs dış bütçede kalır.
3. Workload seçiliyse `cloud_api_preflight.py` tek süreçte read-only schema/RLS/grant/revision/budget kontrollerini yapar, aynı bounded SQLAlchemy engine'i açık tutar ve başarıdan sonra Uvicorn'u başlatır. API'nin readiness ve workload istekleri bu engine/pool'u kullanır. Başlangıç doğrulaması başarısız olursa server/workload başlamaz. Cloud `APP_ENV=cloud_test`, demo seed yolu çalışmaz; migration/schema oluşturma yoktur.
4. Burst runner, bu startup gate kullanıldığında ikinci runtime-role preflight subprocess'ini atlar. Cleanup-role doğrulaması ayrı, mevcut ve sınırlı cleanup rolünü kullanır.
5. Bütçe gözlemi tek API pool bağlantısı üzerinden üç örnek ve iki 250 ms aralıkla sınırlıdır. Başlangıç, örnekler, maksimum/final external sayı, idle süre kovaları, wait çözüldü mü, preflight checkout ve oluşturulan fiziksel bağlantı sayıları güvenli agregalarla raporlanır. İki kuyruk örneği de limit içinde değilse fail-closed davranır. Bekleme koşulu çözülmezse hiçbir DB oturumu sonlandırılmaz ve iş yükü engellenir.

## Regresyon ve ölçüm planı

- Deterministik proxy-simülasyon testi protokol PID'si `123456`, SQL `pg_backend_pid()` `654321`, ve `Supavisor - <run app>` dönüşümü kullanır. Beklenen davranış: SQL PID ile label eşleşirse sahiplik doğrulanır; yalnız protokol PID'si veya bilinmeyen yeniden yazım varsa bağlantı external kalır. Bu **Supavisor simülasyonudur**, Supavisor sunucusu çalıştırdığı iddiası değildir.
- Disposable PostgreSQL 17 role-limit-4 regresyonu: cold/warm pool, dış idle oturum, doğrulanmış sahiplik, gerçek retained idle simülasyonu, bounded observation, tek süreçte preflight→API readiness havuz yeniden kullanımı, altı worker ile 600 mesaj, reconciliation/settlement ve scope'lu cleanup.
- Paylaşılan preflight→API motoru regresyonu `preflight_physical_connections_created=1` bekler; API readiness sonrasında aynı process özetinde toplam tek fiziksel bağlantı ve tek fiziksel kapama, SQL PID/application identity kontrolleri doğrulanır.

Bu repo ortamında gerçek Supavisor-proxy endpoint'i veya Supabase secret'ları kullanılmaz. Dolayısıyla Supavisor upstream kaynağına dayalı davranış ve proxy simülasyonu ölçülebilir; gerçek cloud app-name/PID eşleşmesi ile idle-retention süreleri ancak kullanıcı tarafından ayrıca onaylanmış bir cloud dispatch'te doğrulanabilir. Bu talep uyarınca dispatch yapılmayacaktır.
