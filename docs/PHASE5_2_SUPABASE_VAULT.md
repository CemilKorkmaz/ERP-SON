# Phase 5.2 — Şifreli aday Supabase profilleri

Mevcut ERP hesabı, .env, GitHub secrets, aktif API ve frontend ayarları
değiştirilmez. Bu kasa yalnızca güvenilir yönetim bilgisayarındaki yerel
aday proje aracına aittir; fabrika Gateway EXE paketine dahil edilmez.

## Kullanım

Repo kökünde mevcut Python ortamıyla:

    python -m pip install -r backend/requirements.txt
    python -m backend.scripts.supabase_candidate_ui

Aday proje bilgilerini girin. Profil için örneğin factory-a adını seçin.
"Doğrula ve şifreli kaydet" ile en az 16 karakterlik güçlü, benzersiz bir
profil parolası belirleyin. API ve TLS'li sınırlı PostgreSQL rolü kontrolleri
başarısızsa profil yazılmaz. Şema eksikse ancak bağlantı kontrolleri
başarılıysa aday profil saklanabilir; bu, kurulum için hazır demek değildir.

"Kayıtlı profili aç" yalnızca proje kimliği, URL ve host bilgilerini gösterir.
"Kayıtlı profili doğrula" parolayı tekrar ister ve şifreli kimlik bilgileri
ve saklanan CA sertifikasıyla yeni bir salt okunur kontrol yapar. Profil
adları küçük ASCII harf/rakam, tire, alt çizgi içerir. Aynı ada yazılmaz;
yeni ad kullanın. Mevcut profil değiştirme/silme ve etkinleştirme sonraki
aşamalardır. Parola kaybolursa profil kurtarılamaz.

## Depolama

- Windows: %LOCALAPPDATA%\ForgeOS\candidate-vault
- macOS: ~/Library/Application Support/ForgeOS/candidate-vault
- Linux: $XDG_DATA_HOME/forgeos/candidate-vault veya ~/.local/share/forgeos/candidate-vault

Her .fov dosyası ayrı rastgele 16 bayt salt, scrypt N=131072, r=8, p=1
ve AES-256-GCM rastgele 12 bayt nonce ile korunur. Profil adı authenticated
associated data ile bağlanır; yanlış parola, değiştirilmiş dosya ve başka
adla açma reddedilir. CA içeriği, URL, public/secret API anahtarları ve DSN
birlikte şifrelenir. Parola ve plaintext anahtar dosyası diske yazılmaz.
Yalnızca CA sertifikası geçici klasörde açılır ve işlem sonunda silinir.
Atomik, üzerine yazmayan yayınlama yerel hard-link destekleyen dosya
sistemi gerektirir. POSIX kasa klasörü 0700, dosya 0600; Windows'ta
kullanıcı profili ACL'lerine ve kriptografik korumaya dayanılır.
Symlink/reparse yönlendirmeleri reddedilir. Windows ACL'leri bu aşamada
ayrıca denetlenmez. Disk şifreleme ve güvenilir OS hesabı önerilir.

Bu sistem kilidi açılmış süreç belleğini, kötü amaçlı yönetici/root,
keylogger, swap veya zayıf parola saldırılarına karşı tam koruma sağlamaz.
Parola/kimlik bilgilerini sohbet, GitHub veya loglara yazmayın. Şifreli
dosyaları yedeklerken parolayı ayrı güvenli yerde saklayın. Kasa bir
sunucu secret manager entegrasyonu değildir; üretim deployment aktivasyonu,
key rotation, migration/rollback ve gerçek Supabase kabulü sonraki adımlar.

## Test

    python -m pytest backend/tests/test_supabase_vault.py -q

Sentetik değerler, mock ağ kontrolleri, gerçek scrypt/AES-GCM, dosya sistemi
ve bozulma testleri. Gerçek Supabase hesabına bağlantı veya yazma yapılmaz.
