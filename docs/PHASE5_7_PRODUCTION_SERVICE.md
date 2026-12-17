# Faz 5.7 — Müşteri ERP sunucusu: paket, Linux servis, HTTPS doğrulaması

## Kapsam

Bu aşama Faz 5.5'in terminale bağlı başlatıcısına **alternatif** olarak
systemd destekli Linux host üzerinde aynı izole müşteri ERP'sini sürekli
çalıştırmayı hazırlar. Mevcut test Supabase hesabı, eski .env'ler, aktif
dağıtımlar, Gateway EXE, database şeması ve yetkileri değişmez. Bu araç
sunucu satın almaz, DNS/sertifika oluşturmaz, servisi otomatik kurmaz,
gerçek Auth kullanıcısı veya PLC üzerinde işlem yapmaz.

Host tercihi: Ubuntu Server 24.04 veya systemd 252+ destekli eşdeğer Linux,
Python venv, Node 22 (yalnız paketleme hostunda), trusted Nginx reverse proxy.
Her müşteri için ayrı OS servis hesabı, root kontrollü repo/venv, public paket,
şifreli vault ve ayrı Supabase projesi. Aynı müşteri projesini aynı anda birden
çok host/serviste çalıştırmak kapsam dışıdır. Linux host yöneticisi/root
güvenilir olmalıdır.

## 1. Hazır müşteri için public paket

Faz 5.3–5.6 aday hazırlama, gerekli grant/bootstrap ve gateway kayıtları
tamamlandığında, trusted repo checkout + venv + npm ile operatör hesabında:

```sh
python -m backend.scripts.supabase_service package factory-a ./release-factory-a --origin https://erp.customer.example --port 8100
```

Vault passphrase ve PACKAGE <profil> <ref> <origin> <port> onayı istenir.
Eski/aktif proje engellenir; runtime TLS, RLS, role/ACL, bağlantı bütçesi,
doğrulanmış ilk admin ve aktif fabrika salt-okunur kontrol edilir.
Fresh npm ci/build yalnız public key/URL ile geçici dizinde yapılır. Çıktı
klasörü önceden mevcut olmamalıdır; sadece dist/ ve release.json içerir.
Her public dosyanın boyutu ve SHA-256 envanteri, manifest digest'i, origin,
port, profil adı ve proje ref'i saklanır. Secret key, PostgreSQL DSN,
passphrase, özel sertifika veya database export pakete konmaz. Manifest
imzalı dağıtım sertifikası değildir; trusted root-owned dosyalar ve incelenmiş
kaynak sürümüne dayanır. Paketleme hostu ele geçirilirse hash bunu engellemez.

## 2. Host yöneticisi kurulumu (örnek, otomatik çalıştırılmaz)

Örnek instance: factory-a. Kısa trusted bir instance adı seçin (yalnız
küçük harf/rakam/tire, baştan sona alfanümerik, en fazla 20 karakter);
örnek path ve service account'ları buna göre değiştirin. Her müşteri
ayrı servis hesabı ve ayrı origin/port kullanır.

- Ayrı nologin servis kullanıcısı ve grubu: forgeos-factory-a, home
  /nonexistent. Root kontrollü /opt/forgeos/factory-a/app içinde tam
  incelenmiş repo checkout ve .venv (backend requirements) kurulur;
  venv hedef hostta oluşturulur, başka hosttan kopyalanmaz.
- Paket klasörünü /opt/forgeos/factory-a/release olarak kopyalayın.
  /opt ve altındaki app, venv, release ve üst dizinleri root-owned;
  servis hesabı yalnız okuma/çalıştırma iznine sahip olmalı (dizinler
  0755, public dosyalar 0644, executable dosyalarda execute biti korunur).
  Servis immutable release envanterini ve owner/ACL temel modlarını yeniden kontrol eder.
  Kontrol POSIX mode/UID ve symlink denetimidir; genişletilmiş ACL erişimlerini
  yöneticinin ayrıca incelemesi gerekir.
- Ayrı root-only /etc/forgeos/factory-a dizini (0700) oluşturun. Faz
  5.2 encrypted factory-a.fov dosyasını profile.fov adıyla buraya koyun,
  root:root 0600. Vault içinde asıl profil adı AAD ile bağlıdır;
  dosya taşıma profil adını (manifestte factory-a) değiştirmez. Dosya
  512 KiB'ı aşamaz.

Vault passphrase'i Linux systemd credential olarak aynı hostta şifreleyin.
systemd-creds kullanılır; passphrase'i shell history, command line, env
veya düz metin diske koymayın. Aşağıdaki örneği root tarafından, terminalde,
yeni kullanılmamış hedef dosya için çalıştırın. Python stdin kodu heredoc
olsa da getpass kontrol terminalinden etkileşimli okur.

```sh
sudo python3 - <<'PY'
import getpass, os, pathlib, subprocess
os.umask(0o077)
path = pathlib.Path("/etc/forgeos/factory-a/vault-passphrase.cred")
if path.exists() or path.is_symlink():
    raise SystemExit("Credential exists; stop and review rotation separately")
password = getpass.getpass("Vault passphrase: ")
if password != getpass.getpass("Repeat passphrase: "):
    raise SystemExit("Passphrases differ")
subprocess.run(["systemd-creds", "--name=vault-passphrase", "--with-key=host",
                "encrypt", "-", str(path)], input=password.encode("utf-8"), check=True)
path.chmod(0o600)
PY
```

Host-key ile şifreleme bu hosta bağlıdır, root veya host key ele geçirilirse
gizlilik garantisi vermez. Trusted kurtarma süreci için orijinal encrypted
vault ve passphrase'i ayrı güvenli yerde saklayın. TPM2 ile daha sıkı bağlama
seçilecekse host kurtarma etkisini ayrıca değerlendirin; otomatik migration
ve credential rotasyonu yoktur. Host key dosyasını silmeyin. Şifreli credential
dosyası, public manifestten farklıdır. Systemd %i instance'a özel iki credential
dosyasını yalnız servis hesabına read-only olarak açar. Python bu dosyaları
private owner/mode/no-symlink ve boyut kontrolleriyle okur, vault deşifre edilir;
passphrase, encrypted blob ve credential dizini child environment'a aktarılmaz.
Backend'e yalnız Phase5.5'in allowlisted DB/secret ayarları aktarılır; root
ve aynı service UID süreçleri belleğe erişebilir. Core dump kapalıdır.

Unit örneğini root-controlled unit dizinine koyun ve hostta doğrulayın:

```sh
sudo install -m 0644 infrastructure/systemd/forgeos-erp@.service /etc/systemd/system/forgeos-erp@.service
sudo systemd-analyze verify 'forgeos-erp@factory-a.service'
sudo systemctl daemon-reload
sudo systemctl start forgeos-erp@factory-a.service
sudo systemctl status forgeos-erp@factory-a.service
sudo journalctl -u forgeos-erp@factory-a.service -n 50 --no-pager
```

Unit yalnız mevcut servis hesabı, root-controlled release, systemd credential
ve geçerli müşteri profiliyle çalışır; root olarak run reddedilir. Boot'ta npm
yoktur. Private geçici public dist/CA, child process ve loopback-only port.
Parent önce actual listener marker'ı, sonra aynı child'ın /ready ve deployment
binding yanıtını alır, ancak bundan sonra systemd READY=1 bildirir. Child
beklenmedik şekilde 0 ile bile çıksa parent hata ile çıkar; on-failure restart
15s aralıklarla ve 600s içinde 5 start sınırıyla yapılır (limit aşılırsa
operatör sebebi inceleyip reset-failed yapar). Normal stop parent'a SIGTERM
gönderir; yalnız kendi child'ı beklenir/sonlandırılır. cgroup kill koruması
orphan süreçlere karşı son emniyettir. Uvicorn raw logları gizli değerler
sızdırmamak için bastırılır; journal yalnız sabit hata/state kodları içerir.
Çalışırken sürekli health watchdog yoktur; canlı izleme/alerting ayrı iştir.

## 3. HTTPS reverse proxy ve bağımsız public kontrol

Önce domain, TLS sertifikası ve Supabase Auth redirect origin/allowlist,
SMTP ve MFA ayarlarını yetkili yönetici doğrular. Faz 5.5 Nginx same-origin
reverse proxy örneğini kullanın, Host'u koruyun, WebSocket Upgrade başlıklarını
iletin. Nginx sadece TLS portunu dışarı açar, ERP listener 127.0.0.1:8100 olur.
Public port 443 üzerinden doğru tek backend'e ulaşın. Asset rewrite/HTML
minification ve stale cache kullanılmasın; HTTPS kontrolü byte/hash eşleşmesi
ister. HTTP redirect ve TLS/CA yönetimi host yöneticisi sorumluluğundadır.

Root-owned release'in aynı public kopyasına erişen operator, repo venv ile:

```sh
python -m backend.scripts.supabase_service check /opt/forgeos/factory-a/release
```

Unauthenticated HTTPS GET, system CA, hostname doğrulama, redirect/proxy
kapalı. /ready, /api/deployment/info (yalnız frontend zaten public olan
Supabase proje ref'i + artifact digest), index ve tüm asset byte/hash'leri,
API docs'un kapalı olması doğrulanır. Müşteri secret/token gönderilmez;
telemetri/heartbeat/DB yazımı yoktur. Bu kontrol TLS ve public bundle
doğrular; ters proxy yöneticisinin güvenilir olması gerekir ve login,
WebSocket, MFA, canlı Gateway receipt veya fiziksel PLC kabulü kanıtlanmaz.

Public kontrol başarılı, gerçek login ve Gateway kabulü de tamamlandıktan sonra
sadece bu instance için otomatik başlatmayı etkinleştirin:

```sh
sudo systemctl enable forgeos-erp@factory-a.service
```

Gerekirse stop/disable yalnız bu service için. Kuyruk, Supabase ve profile
silinmez; güncelleme/rollback için release+app uyumlu sürüm kullanın. İki
release'i aynı anda çalıştırmayın. Host reboot ve gerçek cihaz kabulünü ayrıca
test edin.

## 4. Saha kabulü (henüz yapılmadı)

- Gerçek müşteri Supabase API + DB, login, invite/SMTP, MFA AAL2 ve en az iki
  yetki kapsamıyla erişim reddi; public WebSocket güncellemesi.
- Faz 5.6 Setup.exe ve salt-okunur fiziksel PLC + doğru NodeId'ler, Gateway
  scoped verification; kabul edilen receipt, telemetry, snapshot ve UI aynı
  değer/timestamp; simülatör ve başka scope reddi.
- Kontrollü internet kesintisi ardından Gateway queue recovery/duplicate
  kontrolü; Windows ve Linux gerçek reboot/auto-start. Yetkili otomasyon
  sorumlusu ile bakım penceresinde; PLC write/control yoktur.
- Kurtarma yedeği, secrets rotasyonu ve güvenli revoke işlemleri ayrı 
  operasyon planı; Authenticode imzalı Windows installer ve fiziksel
  üretim onayı olmadan nihai üretim kabulü iddia edilmez.

CI unit testlerinde sentetik vault ve public paket, değişiklik/secret guard,
mock HTTPS kontrolü, gerçek local listener/probe, child stop/crash ve Unix
notification protokolü çalıştırılır. CI mevcut PostgreSQL + Windows
regresyonlarını da çalıştırır. Gerçek Linux PID 1 servisi, TPM, live
domain/Supabase ve fabrika kurulumu yapılmaz.

Systemd kaynakları:
- https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html
- https://www.freedesktop.org/software/systemd/man/latest/systemd-creds.html
- https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html
- https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html
