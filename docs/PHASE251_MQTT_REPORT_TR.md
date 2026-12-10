# Faz 2.5.1 — Güvenilir MQTT taşıması: uygulama ve kanıt durumu

**Durum:** Uygulama ve test taslağı bu dalda; gerçek Mosquitto + PostgreSQL entegrasyonu henüz bu çalışma alanında çalıştırılamadı. GitHub CI exact-final-SHA sonucu gelmeden Faz 2.5.1 kabul edilmiş sayılmaz. Bu rapor ölçülmemiş sonuçları başarı olarak sunmaz.

## Karar ve sınırlar

- HTTP taşıması varsayılan olmaya devam eder; MQTT açıkça `transport: mqtt` ile seçilir. Otomatik geçiş veya iki taşıma üzerinden çift gönderim yoktur.
- Gateway yalnızca WAL/FULL SQLite outbox kullanır. PostgreSQL istemcisi/pool'u Gateway'e eklenmemiştir; MQTT tüketicisi API sürecinde mevcut `persist_sync` hizmetini ve aynı SQLAlchemy pool'unu kullanır.
- Broker QoS 1 PUBACK'i taşıma kanıtıdır, kalıcı kayıt onayı değildir. Gateway yalnızca doğru Gateway/tenant kapsamı, aynı message/batch kimlikleri, imzalı uygulama ACK'i ve `database_commit=committed` doğrulandıktan sonra SQLite kaydını silebilir.
- Ekipman/PLC yazma, komut topic'i, Supabase değişikliği, gerçek bulut dispatch'i veya yeni sır/altyapı bu PR kapsamına alınmadı.

## Değişiklikler

1. `mqtt_protocol.py`: v1 kimlik kapsamlı topic/envelope ve HMAC uygulama-ACK doğrulaması.
2. `mqtt_runtime.py`: TLS doğrulaması zorunlu üretim yapılandırması, bounded Paho kuyrukları ve jitter'lı yeniden bağlanma.
3. Gateway MQTT taşıması: aynı SQLite outbox/lease/retry hattı, tek paylaşılan max-in-flight sınırı, PUBACK ve DB-commit uygulama ACK'inin ayrılması, sınırlı ve kimliksiz aşama ölçümleri. Denetim günlüğü batch PUBACK ve uygulama ACK işlemleriyle birlikte yazılır; her ACK için yinelenen FULL-synchronous SQLite commit'leri yapılmaz, silme ile post-commit kanıtının iki commit sınırı korunur.
4. `backend/app/mqtt_ingestion.py`: sınırlı kuyruklu tüketici; explicit allowlist'teki her Gateway için ayrı topic aboneliği; mevcut API DB havuzu ve kanonik idempotent persistence yolu; ACK yalnızca commit sonrasında. Backlog toparlanması için en çok iki bounded DB worker kullanılır; `MQTT_INGESTION_WORKERS` API pool kapasitesine bağlı olarak 1–2 aralığında doğrulanır ve mümkün olduğunda en az bir pool slotu API isteklerine ayrılır.
5. Sentetik CI broker'ı: Mosquitto TLS, kimlik doğrulama, dar ACL'ler, retained mesajların reddi ve session persistence. Entegrasyon testi kesinti, broker session dosyasının silinmesi, aynı SQLite ile Gateway restart, PUBACK/commit/uygulama-ACK ayrımı, tekrarlar, sıra dışı zaman damgası ve olumsuz güvenlik kontrollerini kapsayacak şekilde eklendi.
6. Eşdeğer iş yükü tanımıyla 20 saniyelik HTTP ve MQTT sağlıklı çalışma pencereleri: kaynak-ACK gecikmesi, CPU/RSS, istek/yayın sıklığı, retry ve SQLite in-flight ölçümleri. Geri-kazanım dönemindeki yeni kayıtlar ve kesinti sırasında üretilip sonradan taşınan kayıtlar ayrı sınıflandırılır. Karşılaştırma sonucu açıklayıcıdır; önceden bir taşıma kazananı varsayılmaz.

## Doğrulama

- Güncel yerel tam regresyon: **190 geçti, 31 atlandı, 3 uyarı**; `gateway/core.py` ACK batch değişikliğini ve yeni regresyon testlerini içerir. Bu atlamaların bir kısmı PostgreSQL 17/Mosquitto gerektiren entegrasyonlardır; gerçek broker/PostgreSQL E2E CI ile doğrulanmalıdır.
- Son exact-SHA CI (`d034c101ada590ff3a37709e7cbf80b74440ec13`) gerçek TLS Mosquitto broker smoke testini geçti ancak PostgreSQL/MQTT kabul testi backlog kurtarma eşiğinde başarısız oldu: 180 saniye sonunda 1.666 offline mesajın 588'i ACK edilmişti. Bu başarısız çalışma kabul kanıtı değildir.
- Üç worker içeren CI (`48501639394`) gerçek broker smoke adımını geçti; PostgreSQL test adımı başarısız oldu ve log anotasyonlarında birden fazla `SQLSTATE 53300` connection-limit hatası görüldü. Başarısızlığın kesin nedeni loglara erişilemediğinden doğrulanmış değildir. API pool'u paylaşan MQTT consumer paralelliği en çok ikiye düşürüldü ve `POOL_SIZE`'tan bir slot ayrılacak şekilde doğrulanıyor.
- İki worker'lı CI (`48505085463`) başarısız oldu: 60 saniyelik steady-state drain sonunda 906 kayıt pending kaldı; consumer 225 mesajı aldı, commit etti ve ACK publish etti. İki worker ve Gateway in-flight 32 içeren CI (`48512401893`) de başarısız oldu: 60 saniyelik steady-state drain sonunda 870 kayıt pending kaldı; consumer 267 mesajı commit edip ACK publish etti ve Gateway audit'inde 267 PUBACK, 267 application ACK ve 267 SQLite ACK commit kaydedildi; retry sıfırdı. Bu throughput/queue-drain ölçümleri steady-state kapasitenin kaynak üretimine yetişmediğini gösterir; hiçbiri kabul kanıtı değildir.
- Gateway audit telemetrisi her ACK için birden fazla SQLite FULL-synchronous commit yapıyordu. `gateway/core.py` artık PUBACK kanıtını batch'ler, ACK callback'lerinde doğrulanmış kanıtı bellekte tutar, silinecek ID'leri batch transaction ile kaldırır ve post-commit kanıtını ikinci commit ile yazar. Bu throughput iyileştirmesi varsayımdır; gerçek TLS Mosquitto/PostgreSQL CI'da sonuçlanana kadar başarı iddiası yoktur.
- Batch ACK değişikliği olan CI (`48519205958`) steady-state drain kontrolünü geçti ve Gateway graceful shutdown'a ilerledi; test ise yapılandırılmış 90 saniyelik drain süresi varken 25 saniyede süreç çıkışı beklediği için başarısız oldu. İlk shutdown beklemesi 105 saniyeye çıkarıldı ve timeout durumunda shutdown state raporlanıyor.
- Son CI (`48523036787`) ilk steady-state drain'i ve ilk shutdown'dan ilerledi; retry edilen message ID ikinci consumer worker tarafından duplicate ACK ile geçerli biçimde tamamlandığı için testin eski “ACK beklemede kalmalı” assertion'ı başarısız oldu. Test hook'u şimdi ACK'leri aynı hedef ID için, retry dahil, açıkça release edilene kadar tutacak. Bu iki çalışma da acceptance başarısı değildir; yeni exact-SHA CI gerekir.
- Önceki üç worker CI'si (`48497973685`) backlog-recovery kontrolünü geçti ancak sonraki graceful shutdown kontrolünde 15 saniyelik outbox drain penceresi içinde `drain_timed_out=true` oldu. Bu, E2E kabul başarısı değildir. Testin yalnızca son shutdown penceresi 90 saniyeye çıkarıldı; başarısızlık halinde tam shutdown durumunu gösterecek assertion eklendi. Bu sınırın yeterli olup olmadığını yeni exact-SHA CI doğrulamalı.
- Bu ortamda Docker/`docker` komutu ve yerel PostgreSQL/Mosquitto mevcut olmadığından gerçek broker/PostgreSQL E2E burada çalıştırılmadı.
- CI, gerçek rapor işaretçisini ve ortak fail-closed `scripts/mqtt_acceptance.py` kurallarını zorunlu kılacak şekilde güncellendi. CI raporu olmadan security, connection budget, performans ya da MQTT kabul iddiası yapılmamalıdır.
- CI karşılaştırması ölçülse bile, tek bir sentetik sağlıklı çalışma penceresi üretim sonucu değildir; kesinti/geri-kazanım dağılımları ayrıca raporlanır.

## Açık inceleme başlıkları

- Kullanıcının bildirdiği yaklaşık **253 saniyelik HTTP gecikme aykırı değeri** bu çalışmada bağımsız olarak yeniden üretilemedi. Tek başına bu değer taşıma gecikmesi olarak sınıflandırılamaz: üretim kaynağından kaynaklanan kesinti öncesi kayıt, backlog kurtarma sırasında yeni üretilen kayıt ve normal backlog'suz kayıt farklı popülasyonlardır. Kaynak okuma, SQLite enqueue/claim, HTTP veya MQTT gönderimi, API alımı, DB commit ve uygulama ACK zamanları aynı kimlikle ilişkilendirilerek ayrıştırılmalıdır. Mevcut legacy HTTP metrik tanımları değiştirilmeden ilave sınıflandırmalar kullanılmalıdır.
- Örnekleme cadence'i gerçek monotonik kaynak-okuma aralıklarıyla raporlanır; scheduler, kaynak popülasyonu ve kabul eşiği değiştirilmez. Bu rapor ölçüm/CI sonucu olmaksızın sampling düzeldiğini iddia etmez.
- Önceki Faz 2.4.2 bir saatlik HTTP/Supabase koşusu `48378477787`, kullanıcı tarafından sağlanan baseline'dır. Run metadatasında başarı durumu gözlemlendi; baseline metrikleri bu PR'da yeniden üretilmiş sayılmaz. Bu baseline, MQTT için performans kanıtı değildir.

## Sonraki kabul adımı

Exact final commit SHA üzerinde push/PR CI'nin PostgreSQL 17 + gerçek TLS Mosquitto senaryosunu tamamlaması, raporun tam ID mutabakatı ve her güvenlik/ACK/connection-budget kontrolünü geçmesi gerekir. Korunan gerçek bulut workflow'u bu PR kapsamında dispatch edilmeyecek; Faz 2.5.2 için izin/onay adımları ayrı öneride yer alır.
