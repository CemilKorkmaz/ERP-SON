# ForgeOS Gateway otomatik gÃ¼ncelleme â€¢ pilot.4

Protokol pilotunu bir kez kurun. BaÅŸlat menÃ¼sÃ¼nden ForgeOS Protokol Pilotu seÃ§ildiÄŸinde ve oturum aÃ§Ä±lÄ±ÅŸÄ±nda Ã§alÄ±ÅŸan baÅŸlatÄ±cÄ±, yerel Gateway iÃ§in HTTPS kanalÄ±nÄ± ilk Ã§alÄ±ÅŸmada ve saatte bir sorgular. Ã–nceden kurulmuÅŸ pilot.3 veya farklÄ± bulut baÅŸlatÄ±cÄ±sÄ± bu Ã¶zelliÄŸi kendiliÄŸinden almaz. Bu kanal yalnÄ±zca yerel Windows x64 simÃ¼lasyon Gateway bileÅŸenini deÄŸiÅŸtirir.

BaÅŸlat menÃ¼sÃ¼nde ForgeOS GÃ¼ncelleme Raporu, kurulum klasÃ¶rÃ¼ndeki Gateway-Updates.txt dosyasÄ±nÄ± aÃ§ar. U04â€“U07 ayrÄ±ca Windows mesaj kutusunda gÃ¶rÃ¼nÃ¼r. Hata raporu yerel kalÄ±r. Uzaktan destek iÃ§in tarih, sÄ±ra numarasÄ± ve kodu paylaÅŸÄ±n.

| Kod | AÃ§Ä±klama |
|---|---|
| U01 | Sunucu veya indirme hatasÄ± |
| U02 | GeÃ§ersiz imza veya sÃ¼rÃ¼m bilgisi |
| U03 | Bozuk paket veya uygunsuz dosya yolu |
| U04 | EXE Ã¶n kontrolÃ¼ baÅŸarÄ±sÄ±z |
| U05 | Ayar veya kuyruk yedekleme hatasÄ± |
| U06 | Yeni sÃ¼rÃ¼m baÅŸlatÄ±lamadÄ±, kapandÄ± veya Ã¼Ã§ fÄ±rÄ±ndan yeterli Ã¶lÃ§Ã¼m gelmedi |
| U07 | GÃ¼ncelleme yarÄ±m kaldÄ± |
| U08 | Dosya hazÄ±rlama hatasÄ± |
| OK | Deneme ve normal profilde saÄŸlÄ±k kontrolleri geÃ§ti |

U06 ve U07 Ã¶nceki sÃ¼rÃ¼mÃ¼ seÃ§er. Reddedilen sÄ±ra yeniden etkinleÅŸtirilmez. SaÄŸlÄ±k kontrolÃ¼ her fÄ±rÄ±ndan Ã¼Ã§ benzersiz GOOD mesajÄ± ve en az 12 saniye Ã§alÄ±ÅŸma gerektirir. GeÃ§iÅŸte kÄ±sa bir Ã¶lÃ§Ã¼m boÅŸluÄŸu olabilir. Kuyruk yedeÄŸi profilin updates dizinindedir. Yeni kayÄ±tlarÄ±n Ã¼zerine eski veritabanÄ± otomatik yazÄ±lmaz. Paketlerin veri ÅŸemasÄ± Ã¶nceki sÃ¼rÃ¼mle uyumlu olmalÄ±dÄ±r. BaÅŸarÄ±lÄ± kabulden sonraki gecikmiÅŸ hatalarda otomatik sÃ¼rÃ¼m dÃ¶nÃ¼ÅŸÃ¼ yoktur.

## YayÄ±ncÄ±

Windows derleme ortamÄ±nda temiz dist/ForgeOS-Gateway klasÃ¶rÃ¼ hazÄ±rlandÄ±ktan sonra python -m windows.sign_pilot 1 ../update-feed/gateway-feed komutunu kullanÄ±n. Her yayÄ±nda daha bÃ¼yÃ¼k bir sayÄ± seÃ§in. Pakette yalnÄ±zca EXE ve _internal olmalÄ±dÄ±r. Ä°mzalÄ± latest.json ve eÅŸleÅŸen numaralÄ± ZIP dosyasÄ±nÄ± birlikte kontrol ederek Render pilot kanalÄ±na yayÄ±nlayÄ±n. SÄ±ra 0 boÅŸ kanaldÄ±r. AynÄ± Windows hesabÄ±nÄ± ve korumalÄ± anahtarÄ± kullanÄ±n. Ä°mzalama anahtarÄ± kaynak koduna ve kurulum paketine dahil edilmez.

## Denemeler

python -m windows.smoke_updates geÃ§ici anahtar ve paketlenmiÅŸ EXE Ã¶n kontrolÃ¼yle imzayÄ±, dosya bÃ¼tÃ¼nlÃ¼ÄŸÃ¼nÃ¼, geri dÃ¶nÃ¼ÅŸÃ¼, tekrar deneme korumasÄ±nÄ±, yarÄ±da kesilmeyi ve mevcut kayÄ±tlarÄ±n korunmasÄ±nÄ± sÄ±nar. python -m windows.smoke_update_host simÃ¼le edilen bir iÅŸlemle Ã¼Ã§ fÄ±rÄ±n iÃ§in dokuz GOOD mesajÄ±, Ã§Ã¶kme ve eski sÃ¼rÃ¼me dÃ¶nÃ¼ÅŸÃ¼ sÄ±nar.
