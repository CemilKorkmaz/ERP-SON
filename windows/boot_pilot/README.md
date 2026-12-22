# Windows yerel açılış pilotu

Bu dizin, önceden hazırlanmış izole Windows test görevinin başlatıcısını ve panel sunucusunu içerir. Üretim servisi ve dağıtılan kurucu değişmez. Bu bir bağımsız kurulum paketi değildir.

## Beklenen ortam

- Program Files altında ForgeOSBootPilot dizininde run.py, panel.cjs, py/python.exe ve py/deps (psutil, uvicorn, asyncua ve yerel API bağımlılıkları), site/app, site/simulator, panel/dist ve panel/dist/assets bulunur. Panel Vite ile önceden derlenir. Sunucu Node.js standart kütüphanesini kullanır.
- ProgramData altındaki ForgeOSBootPilot/runtime dizininde yerel SQLite erp.db ve kurulu EXE ile oluşturulmuş simülasyon config.json dosyası gerekir. Profil, kuyruk, veri ve günlükler depoya eklenmez.
- LocalService görevine yalnızca veri dizininde yazma yetkisi verilir. Mevcut BootTrigger ve IgnoreNew ayarları korunur. Görev py/python.exe ile -I -B -S seçeneklerini kullanarak run.py boot çalıştırır. Ek bir Gateway başlatmayın.
- 127.0.0.1 üzerindeki 4840, 8001, 8000 ve 5173 kullanılır. Panel yalnızca kendi adresini ve aynı kaynaktan gelen istekleri kabul eder. Panel hataları bağlantı düzeyinde ele alınır. Panelin çıkması ana veri yolunu durdurmaz.
- runtime/web-status.json son panel durumunu ve PID bilgisini, boot.log yeniden başlatma geçmişini tutar. Bekleme süresi 1 saniyeden başlayarak 30 saniyeye kadar ikiye katlanır. 60 saniyelik sağlıklı çalışma sonrası sıfırlanır. runtime/status.json üç GOOD ölçümün ilk kez alındığını bildirir. Güncellik ayrıca kontrol edilmelidir.

## İsteğe bağlı yerel testler

Yalnızca izole ve çalışan pilotta, psutil kurulu Python ile bu dizinden çalıştırın.

```powershell
$env:FORGEOS_TEST_LOCAL_BOOT = '1'
python test_panel.py
python test_recovery.py
```

İlk test 5173 üzerinden 12 WebSocket bağlantısını sıfırlar. İkinci test kurulu denetleyicinin web bölümünü geçici bir dizinde ve boş bir portta kullanır. Yalnızca kendi başlattığı panel süreçlerini kapatır. Session 0 sürecini zorla sonlandırmaz ve gerçek Windows oturum kapatma deneyi yerine geçmez.
