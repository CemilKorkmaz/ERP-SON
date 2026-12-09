# PR #17 — Local regression zaman aşımı düzeltmesi

## Bulgular

- İncelenen çevrimdışı kurtarma çalışması: `48278870207`, SHA `b304c86664c5108271f181997f0a993fef92c3a1`.
- GitHub job anotasyonu, `local-regression` işinin 15 dakikalık üst sınıra ulaştığını ve iptal edildiğini doğruluyor. Pytest adımı `10:13:47Z–10:28:36Z` arasında çalıştı ve `cancelled` oldu.
- `cloud-integration` atlandı; koruma raporu bulutu engellenmiş olarak kaydetti. Bulut iş yükü ve A/B/C senaryoları başlamadı. Bu sonuç bir assertion/uygulama hatasının kanıtı değildir; GitHub verisi devam eden tekil testi belirtmiyor.
- Önceki CI ölçümünde PostgreSQL test adımı 15 dk 41 sn, ayrı yavaş-başarı Gateway regresyonu 5 dk 49 sn sürdü. Bunlar bağlam ölçümleridir; tam kurtarma komutunun yeni ortamda ölçülmüş süresi değildir.

## Değişiklik

- `local-regression` zaman aşımı 15'ten **45 dakikaya** çıkarıldı. PostgreSQL regresyon komutu ve zorunlu kapsam aynen korunuyor.
- Bulut işi 45 dakikalık sınırını koruyor; `needs: local-regression` ve başarılı yerel regresyon koşulu değişmedi.
- Engellenmiş kurtarma raporu artık upstream yerel iş sonucunu, bulut iş yükünün başlamadığını ve yürütülmemiş iş yükü süresi ölçümünün `null` olduğunu taşıyor. İptal, `local_regression_cancelled` olarak sınıflanıyor; bu tek başına iptalin zaman aşımı nedenini kanıtladığı anlamına gelmiyor. Hassas değerler rapora eklenmiyor.
- Testlere, zaman aşımı sınırını, bulut kapısını ve iptal/başlamamış iş yükü raporlamasını koruyan regresyon kontrolleri eklendi.

## Doğrulama durumu

- İlk uygulama SHA `b957e563cb7893b2e230e40796bd780b87a39874` üzerindeki gizli bilgi içermeyen push CI (`48283596234`) ve PR CI (`48283623050`) başarılı; PostgreSQL 17 suite adımı sırasıyla 16:00 ve 15:45 sürdü.
- Dokümantasyon güncellemesini içeren sonraki SHA `e8ef69f68dfcc5d190d482128858b2c8109ea6d2` üzerindeki push CI (`48287616195`) ve PR CI (`48287628068`) da başarılı; PostgreSQL suite sırasıyla 16:08 ve 16:02 sürdü.
- Bu CI adımları `pytest -q -s --tb=short` çalıştırır ve ek CI rol değişkenleri tanımlar. Bunlar gerçek tam PostgreSQL suite süreleridir; fakat `local-regression` içindeki `pytest -q --tb=short` komutu/ortamının birebir ölçümü değildir.
- Bu çalışma alanında Docker/Podman veya yerel PostgreSQL hizmeti bulunmadığından, exact cloud-regression komutu burada çalıştırılamadı. 45 dakika seçimi, yeni CI suite ölçümleri ve tarihsel yavaş-regresyon süresiyle sınırlandırılmıştır.
- Gerçek bulut iş akışı çalıştırılmadı ve dispatch edilmedi.

## Verimlilik önerileri — onay bekliyor

Test kapsamını azaltmadan, CI adım sürelerini ayrı ayrı toplayıp görünür kılın; bağımsız/izole test hazırlığını paralelleştirme olanağını inceleyin. Zorunlu regresyonları kaldırmak, atlamak veya güvenlik kapısını değiştirmek önerilmemektedir; bunun için sahip onayı gerekir.
