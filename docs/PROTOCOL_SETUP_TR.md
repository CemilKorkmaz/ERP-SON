# ForgeOS Protokol Pilotu 1.0.0-pilot.3

Kurulumda OPC UA, Modbus TCP veya Siemens S7 seÃ§in. Windows oturumu aÃ§Ä±ldÄ±ÄŸÄ±nda otomatik baÅŸlatma seÃ§eneÄŸi varsayÄ±lan olarak iÅŸaretlidir. Sessiz kurulum otomatik baÅŸlangÄ±Ã§ kaydetmez. Bulut pilotunun baÅŸlangÄ±Ã§ kÄ±sayolu varsa ikinci bir otomatik baÅŸlatÄ±cÄ± eklenmez.

BaÅŸlat menÃ¼sÃ¼ndeki ForgeOS Protokol Pilotu, seÃ§ilen yerel simÃ¼latÃ¶rÃ¼, kayÄ±t alÄ±cÄ±sÄ±nÄ± ve Gateway EXE dosyasÄ±nÄ± birlikte baÅŸlatÄ±r. Kurulumun ardÄ±ndan bu kÄ±sayolu kullanabilir veya bir sonraki oturum aÃ§Ä±lÄ±ÅŸÄ±nÄ± bekleyebilirsiniz. Ã‡alÄ±ÅŸan Gateway algÄ±lanÄ±rsa baÅŸlatÄ±cÄ± Ã§Ä±kar. Windows aÃ§Ä±ldÄ±ktan sonra ilgili kullanÄ±cÄ± oturum aÃ§malÄ±dÄ±r.

VarsayÄ±lan yÃ¼kleme yeri %LOCALAPPDATA%\Programs\ForgeOS Protocol Pilot dizinidir. profiles altÄ±nda protokol baÅŸÄ±na ayrÄ± config.json, gateway.sqlite3 kuyruÄŸu ve measurements.sqlite3 geÃ§miÅŸi bulunur. AynÄ± profil yeniden kullanÄ±lÄ±r. SimÃ¼latÃ¶r yeniden baÅŸladÄ±ÄŸÄ±nda sentetik sÄ±caklÄ±klar baÅŸlangÄ±Ã§ modelinden Ã¼retilir. KapalÄ± geÃ§en sÃ¼renin Ã¶lÃ§Ã¼mleri oluÅŸturulmaz. Yerel alÄ±cÄ± yalnÄ±zca 127.0.0.1 Ã¼zerinde 18000 portunda Ã§alÄ±ÅŸÄ±r. Bu pakette bulut eriÅŸim bilgileri bulunmaz. GerÃ§ek PLC baÄŸlantÄ±sÄ± iÃ§ermez.

Otomatik baÅŸlamayÄ± kaldÄ±rmak iÃ§in Windows + R ile shell:startup aÃ§Ä±p ForgeOS Yerel Pilot kÄ±sayolunu kaldÄ±rÄ±n. Ã‡alÄ±ÅŸan yerel pilotu durdurmak iÃ§in ilgili protokolÃ¼n profil klasÃ¶rÃ¼nde pause.flag adlÄ± boÅŸ dosya oluÅŸturun. Tekrar baÅŸlatÄ±rken bu dosyayÄ± kaldÄ±rÄ±n ve BaÅŸlat menÃ¼sÃ¼ kÄ±sayolunu kullanÄ±n.

Modbus holding register başlangıçları 0, 10, 20 (unit 1). Siemens DB1 başlangıçları 0, 20, 40 bayt (rack 0, slot 1). Sırasıyla dört büyük uçlu float32 değer okunur. Bunlar sıcaklık, hedef, toplam gaz ve toplam enerjidir. Sonrasında Modbus +8 register veya S7 +16 bayt içindeki bit 0–4 sırasıyla brülör, genel alarm, gaz basıncı, motor arızası ve yüksek sıcaklıktır. Fiziksel PLC veya üretim profili için kullanmayın.

## Derleme

Proje kÃ¶kÃ¼nde windows/requirements.txt baÄŸÄ±mlÄ±lÄ±klarÄ±yla Windows iÅŸ akÄ±ÅŸÄ±ndaki ForgeOS-Gateway derleme adÄ±mÄ±nÄ± tamamlayÄ±n. ArdÄ±ndan aÅŸaÄŸÄ±daki komutlarÄ± kullanÄ±n.

    python -m PyInstaller --noconfirm --clean --windowed --onedir --name ForgeOS-Pilot --paths . --collect-all snap7 --collect-all pymodbus --collect-submodules asyncua --collect-data asyncua --collect-data tzdata windows/pilot_host.py
    ISCC.exe windows/installer/ForgeOS-Protocol-Pilot.iss
