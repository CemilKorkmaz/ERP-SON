# ERP-SON | Bağlantı incelemesi, uzak pilot ve saha güncellemeleri

25 Aralık 2026. Bu çalışma geçmiş günlüklerin incelenmesi ve yerel kod değişiklikleriyle sınırlıdır. Yeni test, kurulum, bulut yayını veya plan yükseltmesi yapılmadı. 10 saniyelik kabul sınırı aynen korundu.

## 24 Aralık akşamının kanıtları

Saatler TRT. Kaynaklar Windows olay günlükleri, results57 ve yalnızca ERP-SON-Integration-Test projesinin Supabase PostgreSQL hata ekranıdır. Paneldeki 654 sunucu hatası ile yerel 647 hata kaydı farklı katmanlara aittir. Bire bir toplanmaz.

| Bulgu | Zaman | Sayı |
|---|---|---:|
| Yerel HTTP 503 / HTTP 500 / OperationalError | 20.24.45–21.08.26 | 562 / 25 / 60 |
| PostgreSQL 57014 sorgu zaman aşımı | 20.25.12–21.00.38 | 26 |
| PostgreSQL 53300 çalışma rolü bağlantı sınırı | 20.31.15–21.09.03 | 628 |

İlk ve son örnekte 57014 alan sorgu, mesaj kimliklerini aynı anda işleyen işlemleri sıralayan PostgreSQL danışma kilidi sorgusuydu. HTTP okuma zaman aşımı 9,8 saniye, ilk profilin veritabanı sorgu sınırı 30 saniyeydi. Yanıtı alamayan istemci tekrar gönderdiğinde önceki sunucu işlemi hâlâ kilit tutabiliyordu. Aynı kimlikler tekrar kilit beklerken bağlantılar meşgul kalabiliyor. Geciken işlemler ve bağlantı reddi tekrar deneme yükünü artırıyor. Kilidi tutan ilk oturumun hangi sebeple geciktiği kayıtlı değil.

API havuzu 4, bağımsız gözlemci normalde 1, PostgreSQL çalışma rolü sınırı 6 idi. Süreçlerin nominal toplamı altıdan az. Sunucunun rol sınırına ulaştığı kesin. Hangi ek veya henüz kapanmamış oturumların sınırı doldurduğu geçmiş oturum envanteri olmadan kesinleştirilemez. Gözlemci ayrıntılı uygulama günlüklerini kapatmıştı. Akşam aralığında Windows ağ profili kopması görülmedi ve 675 başarılı yanıt grubu da vardı. 44 dakika 22 saniyelik en büyük kayıt gecikmesi, aynı süre boyunca internetin kesik kaldığı anlamına gelmiyor.

## Kablosuz bağlantı ve kuyruk

Beş ayrı Wi-Fi yenilenmesinde 15 ölçüm 10 saniyeyi aştı. İlk başarılı sunucu yanıtları 10,294–12,219 saniye aralığındaydı. Altıncı yenilenmede azami 6,276 saniye ölçüldü. Akşam döneminde ayrıca 442 geciken ölçüm vardı. 51.669 benzersiz ölçümün tamamı önceki testte alındılarıyla eşleşti.

Yerel dalda yapılan değişiklikler şunlardır.

- Üretim PostgreSQL havuzu için varsayılan 3 bağlantı, sıfır ek bağlantı, 2 saniye havuz ve 3 saniye bağlantı beklemesi. Sağlık kontrolü korunarak son kullanılan bağlantı önce alınıyor. Eski açık ortam değişkenleri varsayılanları geçersiz kılabilir. Uzak pilot havuzu açıkça 3+0 olarak belirler.
- PostgreSQL ölçüm işlemi için kilit bekleme üst sınırı 1,2 saniye, işlem içinde boşta bekleme 5 saniye ve tek sorgu 6 saniye. Daha sıkı veritabanı değerleri korunur. Bunlar ayrı sınırlar, uçtan uca 10 saniye garantisi sağlamaz. Kullanıcı yetkisi, kilit sırası, içerik özeti, alındı ve commit denetimi korunur.
- Canlı HTTPS taşımada ilk geçici ağ hatasının yeniden deneme beklemesi yaklaşık 120–180 ms. Sürekli hatada artan bekleme korunur. HTTP 429, yetki sorunları ve kalıcı retler bu hızlandırmaya girmez.
- Tümü onaylanan HTTPS paketinden sonra 2 saniyede en fazla bir grup eski geçici hata öne alınır. Grup en çok 250 kayıt içerir. Gönderim için ayrılmış veya bloke edilmiş satırlar korunur. Kimlik, deneme sayısı ve kuyruk içeriği değiştirilmez. Kayıt silmek için hâlâ geçerli mesaj alındısı gerekir.
- Ağın fiziksel olarak erişilemez olduğu süre yazılımla kısaltılamaz. Fabrikada mümkünse kablolu Ethernet, gerekli ise bağımsız yedek hat önerilir. Wi-Fi güvenlik yenilemesi kapatılmadı.

## Uzak HTTPS pilotu

Dockerfile.pilot ve Dockerfile.pilot.dockerignore aynı adreste panel ve API sunacak bir konteyner tanımlar. İlk sürüm salt okunur panel ve Gateway ölçüm yüklemesi içindir. Yönetici işlemleri, simülatör ve fiziksel PLC dışarı açılmaz. Panelin bulut WebSocket kimlik doğrulaması URL yerine ilk çerçevede yapılır. Eski istemci ve sunucu sürümleriyle karışık dağıtım yapılmamalıdır. Erişim belirteci içerebilecek WebSocket çerçeveleri ve istek başlıkları günlüklenmemelidir.

Henüz yayın yapılmadı. Yayın için gerekenler aşağıdadır.

1. Yalnızca test projesi için tek çalışan süreçli, tercihen veritabanına yakın bir sunucu seçin. Bu paket doğrudan veritabanı adresi kullanır. IPv6 erişimi ve güvenilir CA dosyası sağlanmalı. IPv4 havuzlayıcı bu sürümde desteklenmiyor. Ücretsiz hizmetin uyku davranışı ayrıca değerlendirilmelidir.
2. Derleme girdileri VITE_SUPABASE_URL ve yalnızca yayınlanabilir VITE_SUPABASE_PUBLISHABLE_KEY. Diğer anahtarlar, .env dosyaları, veritabanları ve sertifika özel anahtarları derleme bağlamına girmemeli.
3. Sunucu ortamında SUPABASE_URL ve son eğik çizgisiz ERPSON_PUBLIC_ORIGIN tanımlanır. DATABASE_URL yalnızca hizmetin gizli değer deposunda tutulur. postgresql+psycopg, erp_runtime, postgres veritabanı ve sslmode=verify-full zorunlu. sslrootcert için okunabilir CA yolu gerekir. Yönetici anahtarı kullanılmaz.
4. Sadece HTTPS ve WSS üzerinden güvenilir ters vekil girişine izin verin. Host ve Origin korunmalı. Konteyner portu doğrudan internete açılmamalı. İstek boyutu ve hız sınırları girişte uygulanmalı. Canlılık yolu /live. Veritabanı şeması otomatik güncellenmez.
5. Aynı profilin adresini mevcut kuyruk üzerinde değiştirmeyin. Yeni adres ayrı profil ve kuyruk gerektirir. Tek Gateway ilkesini koruyun. Eski profili eski alındılar tamamlanana kadar saklayın.

## Fabrikaya sonradan güncelleme

Merkezdeki panel ve API tek noktadan yayımlanabilir. Gateway mevcut kurulum programı ile yönetici tarafından yerinde yükseltilebilir. Kendi kendine uzaktan güncelleme istemcisi mevcut değildir.

Önerilen dağıtımda fabrika dışarı doğru HTTPS kullanır. Merkezi sunucu imzalanmış sürüm bilgisini yayımlar. Sabit yayıncı kimliğini doğrulayan ayrı güncelleme bileşeni sürümü, paket imzasını ve özetini kontrol eder. Bakım saatinde kuyruk ve profil yedeği alınır, tek hizmet güvenli biçimde kapatılır ve yeni sürüm devreye girer. Sağlık kontrolü başarısızsa önceki program geri yüklenir. Yeni verilerin üzerine eski kuyruk kopyalanmaz. İlk dağıtım tek pilot fabrikaya yapılır. Güncelleme sırasında ölçüm kaçırılmaması için PLC geçmiş tamponu veya ayrı kesintisiz toplama desteği gerekir. Fabrikaya gelen yönetim portu açılması gerekmez.
