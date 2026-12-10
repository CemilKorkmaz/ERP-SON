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
3. Gateway MQTT taşıması: aynı SQLite outbox/lease/retry hattı, tek paylaşılan max-in-flight sınırı, PUBACK ve DB-commit uygulama ACK'inin ayrılması, sınırlı ve kimliksiz aşama ölçümleri.
4. `backend/app/mqtt_ingestion.py`: sınırlı kuyruklu tüketici; explicit allowlist'teki her Gateway için ayrı topic aboneliği; mevcut API DB havuzu ve kanonik idempotent persistence yolu; ACK yalnızca commit sonrasında.
5. Sentetik CI broker'ı: Mosquitto TLS, kimlik doğrulama, dar ACL'ler, retained mesajların reddi ve session persistence. Entegrasyon testi kesinti, broker session dosyasının silinmesi, aynı SQLite ile Gateway restart, PUBACK/commit/uygulama-ACK ayrımı, tekrarlar, sıra dışı zaman damgası ve olumsuz güvenlik kontrollerini kapsayacak şekilde eklendi.
6. Eşdeğer iş yükü tanımıyla 20 saniyelik HTTP ve MQTT sağlıklı çalışma pencereleri: kaynak-ACK gecikmesi, CPU/RSS, istek/yayın sıklığı, retry ve SQLite in-flight ölçümleri. Geri-kazanım dönemindeki yeni kayıtlar ve kesinti sırasında üretilip sonradan taşınan kayıtlar ayrı sınıflandırılır. Karşılaştırma sonucu açıklayıcıdır; önceden bir taşıma kazananı varsayılmaz.

## Doğrulama

- Yerel tam regresyon: **185 geçti, 31 atlandı, 3 uyarı**; Python derleme kontrolleri, `bash -n` ve `git diff --check` başarılı.
- 31 atlamanın bir kısmı PostgreSQL 17/Mosquitto gerektiren entegrasyonlardır. Bu ortamda Docker/`docker` komutu ve yerel PostgreSQL/Mosquitto mevcut olmadığından gerçek broker/PostgreSQL E2E burada çalıştırılmadı.
- CI, gerçek rapor işaretçisini ve ortak fail-closed `scripts/mqtt_acceptance.py` kurallarını zorunlu kılacak şekilde güncellendi. CI raporu olmadan security, connection budget, performans ya da MQTT kabul iddiası yapılmamalıdır.
- CI karşılaştırması ölçülse bile, tek bir sentetik sağlıklı çalışma penceresi üretim sonucu değildir; kesinti/geri-kazanım dağılımları ayrıca raporlanır.

## Açık inceleme başlıkları

- Kullanıcının bildirdiği yaklaşık **253 saniyelik HTTP gecikme aykırı değeri** bu çalışmada bağımsız olarak yeniden üretilemedi. Tek başına bu değer taşıma gecikmesi olarak sınıflandırılamaz: üretim kaynağından kaynaklanan kesinti öncesi kayıt, backlog kurtarma sırasında yeni üretilen kayıt ve normal backlog'suz kayıt farklı popülasyonlardır. Kaynak okuma, SQLite enqueue/claim, HTTP veya MQTT gönderimi, API alımı, DB commit ve uygulama ACK zamanları aynı kimlikle ilişkilendirilerek ayrıştırılmalıdır. Mevcut legacy HTTP metrik tanımları değiştirilmeden ilave sınıflandırmalar kullanılmalıdır.
- Örnekleme cadence'i gerçek monotonik kaynak-okuma aralıklarıyla raporlanır; scheduler, kaynak popülasyonu ve kabul eşiği değiştirilmez. Bu rapor ölçüm/CI sonucu olmaksızın sampling düzeldiğini iddia etmez.
- Önceki Faz 2.4.2 bir saatlik HTTP/Supabase koşusu `48378477787`, kullanıcı tarafından sağlanan baseline'dır. Run metadatasında başarı durumu gözlemlendi; baseline metrikleri bu PR'da yeniden üretilmiş sayılmaz. Bu baseline, MQTT için performans kanıtı değildir.

## Sonraki kabul adımı

Exact final commit SHA üzerinde push/PR CI'nin PostgreSQL 17 + gerçek TLS Mosquitto senaryosunu tamamlaması, raporun tam ID mutabakatı ve her güvenlik/ACK/connection-budget kontrolünü geçmesi gerekir. Korunan gerçek bulut workflow'u bu PR kapsamında dispatch edilmeyecek; Faz 2.5.2 için izin/onay adımları ayrı öneride yer alır.
