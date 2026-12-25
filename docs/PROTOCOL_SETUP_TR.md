# ForgeOS Gateway protokol pilotu

ForgeOS-Protocol-Pilot-Setup.exe dosyasını çalıştırıp yerel protokolü seçin. Bu imzasız test paketi kullanıcı klasörüne kurulur. Mevcut Windows hizmetini değiştirmez ve kurulum sonunda otomatik başlamaz. Kurulu Gateway çalışıyorsa pilot kısayolunu açmayın.

Başlat menüsündeki ForgeOS Protokol Pilotu seçilen profili kullanır. Simülatör ve demo API ayrıca çalışmalıdır. Bağlantılar yalnızca 127.0.0.1 ile sınırlıdır. Yerel API portu 18000. Simülatör portları OPC UA için 4840, Modbus TCP için 15020, Siemens S7 için 11102. Farklı protokol için kurulumu yeniden çalıştırın. Profil ve kuyruklar her protokol için ayrı tutulur, mevcut profil üzerine yazılmaz. Ayarlar ve kuyruklar %LOCALAPPDATA%\Programs\ForgeOS Protocol Pilot\profiles altındadır.

Modbus holding register başlangıçları 0, 10, 20 (unit 1). Siemens DB1 başlangıçları 0, 20, 40 bayt (rack 0, slot 1). Sırasıyla dört büyük uçlu float32 değer okunur. Bunlar sıcaklık, hedef, toplam gaz ve toplam enerjidir. Sonrasında Modbus +8 register veya S7 +16 bayt içindeki bit 0–4 sırasıyla brülör, genel alarm, gaz basıncı, motor arızası ve yüksek sıcaklıktır. Fiziksel PLC veya üretim profili için kullanmayın.

## Doğrulama

Windows üzerinde 57 otomatik test geçti. windows/smoke_protocol_setup.py üç sessiz kurulumu geçici klasörlerde sınadı. Her seçimde portlar izole test portlarıyla değiştirilerek EXE üzerinden üç GOOD ölçüm yerel HTTP alıcısına aktarıldı. Her çalışmada kimlikler benzersizdi ve kapanışta kuyruk sıfırdı. Görsel sihirbaz elle denenmedi.

Yeniden derlemek için windows/requirements.txt bağımlılıkları ile Windows iş akışındaki ForgeOS-Gateway PyInstaller adımını, ardından Inno Setup 6 ile windows/installer/ForgeOS-Protocol-Pilot.iss derlemesini çalıştırın. Test için proje kökünü PYTHONPATH içine ekleyin.
