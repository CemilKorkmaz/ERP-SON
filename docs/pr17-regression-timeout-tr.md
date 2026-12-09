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

- Kesin PostgreSQL komutunun bu çalışma alanında çalıştırılması mümkün olmadı: kullanılabilir Docker/Podman veya yerel PostgreSQL sunucusu/istemcisi yok. Dolayısıyla bu değişiklik için yeni gerçek çalışma süresi ölçümü yok; yukarıdaki geçmiş süreler yeni ölçüm olarak sunulmuyor.
- Gerçek bulut iş akışı çalıştırılmadı ve dispatch edilmedi. Gizli bilgi kullanmayan PR CI doğrulaması, son SHA üzerindeki sonucu alındığında rapora eklenecek.

## Verimlilik önerileri — onay bekliyor

Test kapsamını azaltmadan, CI adım sürelerini ayrı ayrı toplayıp görünür kılın; bağımsız/izole test hazırlığını paralelleştirme olanağını inceleyin. Zorunlu regresyonları kaldırmak, atlamak veya güvenlik kapısını değiştirmek önerilmemektedir; bunun için sahip onayı gerekir.
