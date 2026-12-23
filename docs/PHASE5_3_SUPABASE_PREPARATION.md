# Phase 5.3 — Yeni Supabase aday şemasını hazırlama

Bu araç **yeni, boş** bir aday projeyi kurar; mevcut ERP projesini, aktif
.env, GitHub secrets, dağıtım, Gateway EXE veya frontend ayarlarını değiştirmez.
Eski test projesi ref'i kalıcı olarak engellenir; aktif ortam değişkenlerindeki
hedef de reddedilir. Başka kullanımda aktif projeleri aday olarak seçmeyin.

## Ön koşullar

- Faz 5.2'de doğrulanmış şifreli aday profil; yeni projede ayrı, sınırlandırılmış
  erp_runtime rolü önceden oluşturulmuş olmalıdır. Profilin şema kontrolü
  eksik olabilir. Supabase Auth, anon/authenticated ve auth.uid() hazır olmalı.
- Aynı aday projeye ait yönetici PostgreSQL bağlantı URL'si: doğrudan
  postgres@db.<ref>.supabase.co:5432/postgres veya adayla aynı Supabase
  session pooler üzerinde postgres.<ref>@<host>:5432/postgres.
  SSL doğrulaması zorunlu, profilin CA sertifikası kullanılır.
- Yönetim bilgisayarında repo ve Python bağımlılıkları (backend/requirements.txt).
  Yalnızca güvenilir operatör terminalinden çalıştırın. Admin DSN komut satırına,
  .env, log, GitHub veya sohbete yazılmaz; parola gibi gizli istemde girilir.
- Kurulum boyunca başka DB yöneticileri şema değişikliği yapmamalı.
  Dolu mevcut veritabanını bu araçla yükseltmeyin; yedek ve ayrı migration
  prosedürü gereklidir.

## Plan (varsayılan, salt okunur)

Repo kökünde:

    python -m backend.scripts.supabase_prepare factory-a

Profil parolası, ekranda gösterilen proje ref'iyle birlikte PLAN <ref>
onayı ve geçici yönetici URL'si istenir. Aday API ve sınırlı runtime bağlantısı
yeniden doğrulanır. PostgreSQL admin bağlantısında salt okunur transaction
açılır, şema incelenir ve açıkça geri alınır. Boş şemada ready_to_prepare
durumu beklenir. Plan tek başına yazma yetkilerinin tamamını garanti etmez.

## Uygula

    python -m backend.scripts.supabase_prepare factory-a --apply

Gizli istemlere ek olarak PREPARE <ref> yazılması gerekir. Yalnızca boş
public şema kabul edilir (public ilişkileri, özel routine/type veya kısmi
ERP varlığı reddedilir; extension-owned rutinler ve tipler istisnadır).
İşlemler tek PostgreSQL transaction içinde mevcut Alembic zinciriyle
(fbaabff3dbfd → 769f6b8ac412 → 91485b87d171 -> bc419ad67e21 -> ca7d55e136b2) yürütülür.
29 ERP tablosu + Alembic metadata tablosu, RLS, 12 SELECT politikası ve
3 ERP RLS yardımcı fonksiyonu kurulup yapısal olarak doğrulanır.
Aynı veritabanında bu araçla eşzamanlı ikinci kurulum advisory lock ile
engellenir. Harici yöneticilerin DDL işlemlerini engelleyen global kilit değildir.

Başarı: state=prepared, application_tables=29, commit_status=committed.
Tanınan hazır şema tekrar çalıştırıldığında already_prepared, no_changes;
migration tekrar yürütülmez. Bu sayım/yapı denetimi tam şema diff'i veya
policy ifadelerinin güvenlik denetimi değildir.

Migration/denetim hatasında PostgreSQL transaction geri alınır. Commit
yanıtı alınamazsa commit_status=unknown: tekrar plan çalıştırıp durumunu
kontrol edin; körlemesine silme, downgrade veya retry yapmayın.
Bu araç hiçbir tabloyu/veriyi silmez, Auth kullanıcıları oluşturmaz, rol
parolaları atamaz, runtime grant'leri veya deployment aktivasyonu yapmaz.
Mevcut migration içindeki Data API RLS/revoke/grant kuralları uygulanır;
runtime rolüne gerekli yetkilerin dar kapsamla verilmesi, kullanıcı kurulumu,
gerçek Supabase üzerinde kabul ve aktivasyon sonraki fazlardadır.
Şema oluşturulmuş olması ERP'nin kullanıma hazır olduğu anlamına gelmez.

## Test

    python -m pytest backend/tests/test_supabase_prepare.py -q

Sentetik hedef/DSN testleri ve mock ağ erişimi. CI'nın belirli disposable
PostgreSQL 17 servisinde geçici ayrı veritabanına kurulum, salt okunur plan,
tekrar çalıştırma, yabancı şema reddi ve tüm migration zincirinin rollback
testi çalışır; gerçek Supabase'e yazmaz. Admin bağlantısının gerçek Supavisor
davranışı ve prod rol/yetki konfigürasyonu ayrıca kabul gerektirir.
