# Windows servis güncellemesi — pilot.5

Windows servisinin gözetmeni, yapılandırılmış Render test adresi için saatlik HTTPS güncelleme kontrolü yapar. Fabrika ve Gateway kimliği kayıtlı profilden gelir. Sadece servis kanalı için imzalanan paketler kabul edilir. Yeni sürüm ayrı dizine açılır. Ön kontrol, kuyruk yedeği ve ayar kopyası tamamlandıktan sonra tek veri toplama işlemi devredilir. Canlı onaylar en az üç grupta gelmelidir. Deneme aşamasında kapanan veya zamanında onay alamayan işçiden önceki sürüme dönülür. Kuyruk üzerine eski bir kopya yazılmaz. Sürümler aynı kuyruk şemasıyla çalışmalıdır.

Hata ve durum kodları önce yerel diske, ardından kimlik doğrulamalı rapor API’sine yazılır. Yönetim panelinde Gateway altında son 1000 sağlık kaydı arasındaki son beş rapor gösterilir. Raporlar bağlantı göstergesini yenilemez. Kalıcı denetim arşivi değildir. OK aktarım onayını, U06 başarısız geçişi, U07 yarım kalan geçişi belirtir. Güncelleme işçiyi kapsar. Gözetmenin veya kurulum bileşenlerinin değiştirilmesi için yeni kurulum gerekir.

## 25 Aralık 2026 denemesi

Yalnızca ERP-SON-Integration-Test ve yerel şifreli OPC UA simülatörü kullanıldı. Servis EXE dosyası ayrı profilde foreground-stop-file seçeneğiyle kullanıcı hesabında çalıştırıldı. İkinci veri toplayıcı açılmaması için önce bulut pilotu durduruldu, sonunda otomatik başlatıcısıyla yeniden devreye alındı. Geçişte ölçüm boşlukları oluştu. Windows hizmet yöneticisinde LocalService kimliğiyle oturum açılmadan çalışması bu denemede sınanmadı.

İlk çevrim aynı işçi paketiyle yapıldı. İkinci çevrimde farklı dosya özetine sahip taban kullanıldı. HTTPS üzerinden alınan imzalı 1 numaralı paket denemesinde 20684 → 2072 → 13984 işlem geçişi, zorlanmış işçi çıkışı ve U06 geri dönüşü görüldü. Başarılı çevrimde 8228 → 3196 geçişi ve OK kaydı görüldü. Her iki kapanışta bekleyen ve hatalı kayıt sayısı sıfır, ayarlar birebir aynıydı. Diğer şirket hesabı olayları göremedi. Kimlik bilgisi olmadan rapor gönderimi 401 döndürdü.

Bu test fiziksel PLC onayı değildir. Otomatik geri dönüş yeni sürümün ilk kabul süresini kapsar. Test sunucusu dışındaki adreslerde güncelleme etkinleşmez.