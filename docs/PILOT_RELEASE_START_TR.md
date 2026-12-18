# ForgeOS ERP — Pilot sürüm 1.0.0-pilot.1

**Önce bunu okuyun.** Bu paket kontrollü fabrika pilotu ve teknik kabul için
hazırlanmıştır. Tam MES/ERP (stok, muhasebe, finans vb.) veya sertifikalı
endüstriyel kontrol ürünü değildir. Fiziksel PLC'ye komut yazmaz.
Gerçek müşteri kurulumu, saha/üretim onayı, fiziksel reboot, Auth/SMTP/MFA,
yedek geri yükleme ve Authenticode imzası henüz tamamlanmamıştır.

## Paket içeriği ve doğrulama

- **ForgeOS-Gateway-Setup.exe:** Windows x64, yönetici yetkisiyle yerel servis
  kurulumu ve Türkçe yönetim arayüzü. PLC/Gateway bilgisayarına gider.
- **ERP-SON-source.zip:** aynı Git commit'inin takip edilen kaynakları,
  web/backend, simulator ve docs. Ayrı Linux ERP sunucusuna ve geliştirme
  bilgisayarına gider; hazır bir bulut hesabı içermez.
- **RELEASE_MANIFEST.json ve SHA256SUMS.txt:** commit, Windows test kanıtı,
  GitHub run ID ve dosya hash'leri. Hash imza değildir; yalnız beklenen dosya
  ile indirilen dosyanın eşitliğini kontrol eder.
- **START_HERE_TR.md:** bu kılavuz. Kaynak arşivini açınca ayrıntılı dokümanlar
  ERP-SON/docs içindedir.

Paket yalnız güvenilir GitHub repo Actions çıktısından alınmalı.
Manifestte status=pilot_candidate, source_commit=doğrulanan main SHA ve
windows_evidence.windows_smokes_passed=true olmalı; PR önizlemesi
(pr_preview_not_for_site) sahada kullanılmaz. Aynı SHA'ya ait GitHub
backend CI sonucunun da success olduğunu ayrıca kontrol edin. Windows
smoke yalnız simüle edilmiş yerel PLC/HTTPS testidir. Kaynak arşivi
Git'in takip ettiği dosyalardan üretilir, çalışma dizini/.git,
yerel .env, kuyruk/veritabanı, şifreli profiller ve oluşturulan loglar
paketlenmez; takip edilen örnek .env dosyaları sentetiktir. Dosya adı
guard'ı, kaynakta gizlice hardcode edilmiş bir sır için tam secret scan
yerine geçmez.

PowerShell'de ZIP açıldıktan sonra, **Setup.exe'yi çalıştırmadan önce**:

```powershell
Get-FileHash .\ForgeOS-Gateway-Setup.exe -Algorithm SHA256
Get-FileHash .\ERP-SON-source.zip -Algorithm SHA256
Get-FileHash .\START_HERE_TR.md -Algorithm SHA256
Get-FileHash .\RELEASE_MANIFEST.json -Algorithm SHA256
```

SHA256SUMS.txt ile karşılaştırın. Hash veya commit tutmazsa durun.
İmzasız EXE için kurumsal güvenlik politikanızı ve dosya kaynağını
kontrol edin; güvenlik korumasını devre dışı bırakmayın.

## A. Önce bilgisayarında simülasyon

Gerçek fabrika/supabase gerekmez. Kaynağı çıkart, Python 3.11+ ve Node 22
ile repo kökünden:

```powershell
.\start-demo.ps1
```

macOS/Linux: `bash start-demo.sh`. Demo ready mesajından sonra panel http://127.0.0.1:5173 adresinde açılır.
Sıcaklıkların değiştiğini, alarmları ve geçmiş değerleri kontrol et.
Demo yalnız bu bilgisayara bağlanır. Yerel veriler .demo-data altında korunur. Temiz bir kaynak klasörü kullanın. Durdurma:
`stop-demo.ps1` veya `bash stop-demo.sh`. Ayrıntı
[WINDOWS_SETUP.md](WINDOWS_SETUP.md) ve [MACOS_SETUP.md](MACOS_SETUP.md).

Mevcut test Supabase hesabının .env.cloud.local, CA ve test kuyruğunu
saklayın; üstüne yazmayın. Yeni müşteri için mevcut/test ref'ini kullanmaya
çalışmak koruma araçları tarafından reddedilir.

## B. Gerçek müşteri için bir kez yapılan sunucu hazırlığı

Müşteri başına ayrı Supabase projesi, ayrı trusted Linux ERP sunucusu/
servis hesabı, ayrı HTTPS domain ve Gateway token. Windows Gateway
Supabase anahtarı veya DB parolası almaz; yalnız kendi ERP HTTPS adresi
ve kısıtlı Gateway token'ı alır. İnternete doğrudan PLC açılmaz.

Aşağıdaki sırayı koruyun. Her fazın PLAN çıktısı doğrulanmadan apply/run
yapmayın. Adımlar gerçek projede yetkili operatör tarafından yürütülür.

| Sıra | İşlem | Doküman |
|---|---|---|
| 1 | Yeni Supabase aday proje bağlantısı ve public/secret key/CA | [Faz 5.1](PHASE5_1_SUPABASE_CANDIDATE.md) |
| 2 | Aday profili şifreli vault'a kaydet | [Faz 5.2](PHASE5_2_SUPABASE_VAULT.md) |
| 3 | Şema/migration ve korumalı hazırlık | [Faz 5.3](PHASE5_3_SUPABASE_PREPARATION.md) |
| 4 | En dar runtime yetkisi, doğrulanmış ilk admin ve fabrika | [Faz 5.4](PHASE5_4_SUPABASE_ACCESS.md) |
| 5 | Başlangıç preflight ve HTTPS origin doğrulama | [Faz 5.5](PHASE5_5_SUPABASE_ACTIVATION.md) |
| 6 | Gateway, PLC, makine ve NodeId'leri kaydet; Windows taslak JSON üret | [Faz 5.6](PHASE5_6_GATEWAY_REGISTRATION.md) |
| 7 | Linux systemd dağıtımı, şifreli credential, HTTPS proxy | [Faz 5.7](PHASE5_7_PRODUCTION_SERVICE.md) |

Gerçek fabrika IP, NodeId, sertifika, domain, Auth ayarı ve token örnek
değer değil, saha sorumlularının onayladığı gerçek değer olmalıdır.
Kaynak dokümanlarda tarihsel test referansları bulunur; eski test
hesabını değiştirmek için talimat değildir.

## C. Fabrikadaki Windows bilgisayarı

1. Yetkili otomasyon sorumlusu ile bakım penceresinde kurulumu yapın.
2. Setup.exe'yi yönetici olarak açın. Kurulum, tanımsız servisi başlatmaz.
3. **ForgeOS Gateway (Üretim Servisi)** arayüzünden ERP oluşturma
   aracının commissioning-draft.json dosyasını içe aktarın. Simülasyon
   kısayolu üretim uygulaması değildir.
4. Gerçek istemci sertifikası/özel anahtar, PLC sunucu sertifikası ve
   gerekiyorsa HTTPS CA'yı seçin. Yalnız onaylanmış salt-okunur OPC UA
   bağlantısı kullanın. Profili kaydedin; var olan kuyruk başka profile
   taşınmaz.
5. Gateway token'ını gizli alana girip bağlantıyı test edin ve kaydedin.
   Token servis hesabının DPAPI korumalı alanında saklanır.
6. Önce pilot ölçüm gözlemine başlayın, otomatik servisi başlatın.
   ERP panelde makine değerleri gelmeli. Servisin açık olması tek başına
   verinin ulaştığını kanıtlamaz.

## D. Ölçülebilir pilot kabulü

Linux ERP dağıtımı ile Windows üretim servisi çalışırken, yalnız
**yeni müşteri** için profil, release ve Faz5.6 manifest dosyası kullanın:

```sh
python -m backend.scripts.site_acceptance factory-a /opt/forgeos/factory-a/release registry.json --fresh-seconds 90
```

Açık AUDIT onayı ve gizli token ister. Gerçek aday runtime rolüyle TLS
verify-full ve repeatable-read/read-only transaction kullanır:
aynı registry digest'i, Gateway hash/scope, kayıtlı PLC/makine/tag eşleşmesi,
son heartbeat (90sn veya seçilen daha kısa eşik), error/blocked queue
sıfır ve her makine için taze GOOD/opcua ölçümün receipt + telemetry +
snapshot eşleşmesi. Bekleyen canlı mesajlar sıfır olmak zorunda değildir.
Sıcaklık sayısal olmalı. Salt-okunur kanıta ek olarak HTTPS public
artifact/ready kontrolü ve scoped /api/gateway/verify doğrulaması yapılır.
Bu POST endpoint kimlik doğrular, heartbeat/telemetry yazmaz.
Komut veritabanı, Windows kuyruk veya PLC üzerinde değişiklik yapmaz.
Ham ölçüm, token veya DSN raporlanmaz. Çıktı production_accepted=false
kalır; ölçümün gerçekten fiziksel sensörden geldiği, UI ve kullanıcı
yetkileri bu komutla ispatlanmaz. Başarısızsa kendi mevcut kuyruğunu
silmeyin, bağlantı/clock/quality/role/teknik eşleşmeyi inceleyin.

### Saha sorumlusu ile son kontrol listesi

- [ ] Yeni proje aktif; eski test projesi değişmedi. Gerçek domain/TLS ve
      Supabase redirect/SMTP ayarları doğru.
- [ ] Gerçek ilk admin MFA/AAL2 ve ayrı kapsamlı kullanıcı login;
      yetkisiz tenant/fabrika verisi reddediliyor.
- [ ] Her gerçek fırın için NodeId ve ölçüm birimi doğrulandı; ERP paneli
      fiziksel PLC ile aynı sıcaklık/değer ve zamanı gösteriyor.
- [ ] Public HTTPS + site_acceptance başarılı, WebSocket canlı güncelleme
      ve kalite/stale işaretleri tarayıcıda kontrol edildi.
- [ ] Sadece onaylı bakım penceresinde Gateway HTTPS bağlantısı kesilip
      geri geldi; queue korunup aynı receipt'ler mükerrer olmadan ulaştı.
      PLC işletme ağını kontrolsüz kesmeyin.
- [ ] Windows gerçek reboot ve Linux servis restart/reboot; servis
      sırları, kuyruk ve tenant scope korunur.
- [ ] Yedekleme/geri yükleme, disk ve bağlantı bütçesi, güvenlik incelemesi,
      token rotasyon/iptal, işletme sorumlusu onayı. İmzalı installer
      gereksinimi ayrıca karşılanır.

Herhangi bir kontrol başarısızsa pilotu gerekli güvenli noktada durdurun;
saha sorumlusu onayı yoksa canlı üretim kullanımına geçmeyin.
