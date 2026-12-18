# ForgeOS Windows yerel test raporu

18 Aralık 2026 tarihinde Python 3.13.17, Node.js 26.15.0 ve npm 11.21.3 ile çalıştırıldı. Python bağımlılıkları proje içindeki .demo-venv ortamına kuruldu. Playwright için Chromium ve paketleme testleri için taşınabilir MinGit kullanıldı. Git ve Bash yalnızca test sürecinin arama yoluna eklendi.

## Kapsam ve sonuç

| Kontrol | Gözlem |
|---|---|
| Yerel servisler | Panel 5173, API 8000, simülatör 8001 ve OPC UA 4840 yalnızca 127.0.0.1 adresinde dinledi. Veriler .demo-data içindeki SQLite dosyalarında tutuldu. |
| Sıcaklık | Dört saniyede eritme 516,21 → 521,05 °C, bekletme 631,38 → 632,46 °C ve homojenizasyon 359,41 → 363,41 °C olarak ölçüldü. |
| Geçmiş | Uygulama yeniden başlatıldıktan sonra her fırın için 124 kayıt okundu. Fırın kimlikleri ve simülasyon kaynağı doğrulandı. |
| Alarm | Tarayıcıdan eritme alarmı oluşturuldu. Yerel yönetici onayı alarmı sıfırlamadı. Senaryo normale dönünce alarm kapandı. Bekletme fırınında gaz basıncı, motor arızası ve yüksek sıcaklık olaylarının açılışı ve kapanışı doğrulandı. Panel bu olayları ortak Alarm Active adıyla gösteriyor. |
| Sensör ve çalışma durumları | Sensör arızasında kalite BAD, düzeldiğinde GOOD oldu. OFF, COOLING, MAINTENANCE, FAULT, PRODUCTION, HEATING ve HOLDING durumları API üzerinden doğrulandı. |
| API kesintisi | API süreci 18 saniye askıya alındı. Kuyruktaki 27 mesajın kimlikleri veritabanında kontrol edildi. Toplam 27 kayıt bulundu ve kuyruk sıfırlandı. |
| OPC UA kesintisi | Panel üç ölçümü eski olarak işaretledi. Yalnızca simülatör yeniden başlatıldığında gateway otomatik bağlandı ve üç fırından yeni GOOD verisi geldi. |
| Tarayıcı | Gerçek yerel panelde canlı ölçüm, alarm, detay, geçmiş ve kesinti kontrol edildi. Sentetik Chromium testlerinde ayrıca arama, filtre, mobil gezinme, zaman aralığı, eski veri, hatalı kalite ve WebSocket yeniden bağlantısı geçti. |

## Düzeltmeler

- Gateway kopan OPC UA bağlantısını yeniden kuruyor. Tüm etiketlerin okunamadığı döngülerde de oturumu yeniliyor. Simülatörü değiştirerek bağlantıyı sınayan bir test eklendi.
- Simülatör komutları güncel durum ve kaliteyi döndürüyor. Hedef üstünde sıcaklık hedefe doğru düşüyor. Brülör hedef üstünde ve bakımda kapanıyor. Panelde yalnızca hedef girilirse seçili çalışma durumu korunuyor.
- Windows için geçici veritabanı, port bekleme, süreç istatistikleri, soket hataları ve yalıtılmış test süreçleri düzeltildi. POSIX izin bitleri Windows'ta denetlenmiyor.
- Vite 6.4.6 ve Supabase JavaScript istemcisi 2.120.1 sürümüne güncellendi. npm audit sıfır açık bildirdi. Python paket denetimi ve ön yüz derlemesi geçti.

## Sınırlar

Python testlerinde 467 geçti, 27 atlandı ve 23 kapsam dışında kaldı. Ayrıntılar proje kökündeki .demo-final.log dosyasında. Üç Python bağımlılık uyarısı, Recharts 2 için sürüm desteği uyarısı ve yaklaşık 597 kB JavaScript paketi için boyut uyarısı var.

Gerçek Supabase, kimlik bilgileri ve fiziksel PLC kullanılmadı. Canlı kimlik doğrulama, ayrı PostgreSQL, MQTT broker, Linux servisleri, Windows kurulumu ve bilgisayarın yeniden başlatılması doğrulanmadı. Yerel demo HTTP üzerinden aktarım yapıyor. Geçmişte görünen beş kapanmış alarm bu testlerden kaldı.

Panel [yerel adreste](http://127.0.0.1:5173/) çalışıyor. Proje klasöründe PowerShell ile durdurmak için `.\stop-demo.ps1`, tekrar çalıştırmak için `.\start-demo.ps1` kullanılır.
