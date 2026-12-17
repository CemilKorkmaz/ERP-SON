# Faz 5.6 — Müşteri Gateway kaydı ve Windows profil aktarımı

## Amaç

Faz 5.3–5.5 ile hazırlanmış **ayrı** müşteri projesinde gerçek PLC ve makine
envanterini oluşturmak, Windows Gateway'in aynı kimlik ve NodeId'leri kullanmasını
sağlamak. Orijinal test projesi ile aktif ortam ref'leri korunur. Var olan
Gateway, PLC, makine, tag, token, kuyruk veya Supabase ayarları güncellenmez;
migration veya runtime yetkisi değişikliği yoktur. Müşteri sunucusu HTTPS
origin'inin sertifika/DNS/reverse proxy ayarları ayrıca yapılır.

## 1. Gerçek fabrika bilgileri

Faz 5.4 bootstrap çıktısındaki gerçek tenant ve factory UUID'lerini kullanın.
Her yeni Gateway, PLC ve makine için farklı UUIDv4 üretin (ör. Python'da
`python -c "import uuid; print(uuid.uuid4())"`). PLC'nin salt-okunur OPC UA
endpoint'ini, onaylı NodeId'leri, istemci uygulama URN'ini ve HTTPS ERP origin'ini
otomasyon sorumlusu doğrulamalıdır. Bu aşamada bir Gateway / bir PLC / en fazla
32 makine, her makine için en az sıcaklık tag'ı desteklenir. Tekrarlanan NodeId,
makine isimleri, kayıt ID'leri ve aynı fabrikada önceden kayıtlı PLC endpoint'i
reddedilir. Paylaşılan NodeId, farklı PLC'ler, mevcut kayıt değişikliği, token
rotasyonu veya kuyruk taşıma için ayrı kontrollü işlem gereklidir.

Operatör bilgisayarında (repo dışı) aşağıdaki şemaya uygun bir JSON oluşturun.
Tüm örnek değerler sentetiktir; olduğu gibi canlı sisteme uygulanmaz.

```json
{
  "project_ref": "abcdefghijklmnopqrst",
  "tenant_id": "10000000-0000-4000-8000-000000000001",
  "factory_id": "10000000-0000-4000-8000-000000000002",
  "gateway_id": "10000000-0000-4000-8000-000000000003",
  "gateway_name": "Fabrika Gateway 01",
  "plc_id": "10000000-0000-4000-8000-000000000004",
  "plc_name": "Fırın PLC 01",
  "backend_url": "https://erp.customer.example",
  "endpoint": "opc.tcp://192.0.2.10:4840",
  "application_uri": "urn:forgeos:factory-gateway-01",
  "poll_interval_seconds": 2,
  "machines": [
    {
      "machine_id": "10000000-0000-4000-8000-000000000005",
      "name": "Eritme Fırını 01",
      "machine_type": "aluminum_melting_furnace",
      "tags": [
        {"name": "temperature_actual", "node_id": "ns=2;s=TemperatureActual"},
        {"name": "temperature_target", "node_id": "ns=2;s=TemperatureTarget"},
        {"name": "alarm_active", "node_id": "ns=2;s=AlarmActive"}
      ]
    }
  ]
}
```

Desteklenen tag'lar: temperature_actual, temperature_target, burner_active,
gas_total_nm3, energy_total_kwh, machine_state, alarm_active, sensor_quality.
Tag birimleri mevcut ERP konvansiyonuna göre degC, Nm3, kWh; PLC değerlerinin
doğru birim ve veri tipinde olduğundan operatör emin olmalıdır. Ölçek ve offset
varsayılanı 1 ve 0'dır, otomatik PLC dönüşümü yapılmaz. NodeId gerçek
sertifikalı OPC UA okuması kurulumda test edilir.

## 2. Salt-okunur plan ve kayıt

Backend Python venv ile repo kökünde:

```sh
python -m backend.scripts.supabase_gateway_register factory-a registry.json
python -m backend.scripts.supabase_gateway_register factory-a registry.json --apply --output commissioning-draft.json
```

İlk komut yazma yapmaz. İkinci komut profil parolası, geçici aynı adaya ait
postgres bağlantısı ve manifest hash'ini içeren açık REGISTER onayını ister.
Token'ı güvenilir parola yöneticisinde en az 32 rastgele bayttan üretilmiş
43+ karakter URL-safe (A-Z, a-z, 0-9, _, -) değer olarak oluşturun; iki kez
gizli istemde girin. Token'ı GitHub'a, terminal argümanına, manifest/JSON'a,
Supabase DSN'ye veya sohbete koymayın. Yalnız SHA-256 özeti DB'de saklanır;
başka kayıt tarafından kullanılan token reddedilir.

TLS-doğrulanmış bağlantı, tam RLS/policy/ACL envanteri, runtime rolü, aktif
tenant/fabrika ve ilk platform admin kontrolü zorunlu. Gateway, read-only
PLC, makineler, tag ve mapping ve secretsiz audit tek DB transaction'ında
oluşturulur. Plan sorguları read-only. Aynı manifest ve aynı token ile tekrar
apply tam mevcut kayıtları doğrular ve no_changes döner, token'ı değiştirmez.
Değiştirilmiş ya da kısmi kayıt reddedilir. Commit sonucu unknown ise önce
operatör kayıt durumunu doğrulamalı; otomatik rollback/silme veya kör retry yok.
Çıktı dosyası yalnız başarılı apply/doğrulamadan sonra exclusive-create edilir;
var olan dosya üzerine yazılmaz. Export hatası DB commit'ini geri almaz;
kayıt doğrulandıktan sonra aynı manifest/token ile boş bir çıktı yolu seçin.
Token, admin DSN, Supabase key ve yerel sertifika dosya yolları taslağa girmez.

## 3. Windows fabrika bilgisayarı

1. Onaylı CI Windows Setup.exe paketini kurun (yönetici).
2. Başlat menüsü: **ForgeOS Gateway (Üretim Servisi)**. Servis durdurulmuş
   olmalı. **ERP profili al** ile commissioning-draft.json dosyasını seçin.
   Taslak yalnız formu doldurur, kurulu profile, servis token'ına veya kuyruğa
   dokunmaz. Taslağı sadece güvenilir operatörden alın.
3. Yerel istemci sertifikası, özel anahtar, PLC sunucu sertifikası ve
   gerekiyorsa HTTPS CA dosyasını seçin. Gerçek URN/cert eşleşmesi,
   SignAndEncrypt, pinning, TLS hostname ve NodeId okuma mevcut kontrollere
   tabidir. **Profili kaydet**; mevcut bağlı kuyruk başka profile taşınmaz.
4. Aynı Gateway token'ı gizli alana girin ve **Bağlantıyı test et ve token'ı
   kaydet**. Read-only OPC UA, HTTPS readiness ve scoped principal doğrulaması
   sonra gerçek servis hesabının DPAPI kaydı. Supabase anahtarlarını fabrikaya
   vermeyin.
5. **Otomatik servisi başlat**, ERP panelinde aynı makineye canlı veri gelmesini
   doğrulayın. Servisin çalışıyor olması tek başına telemetri kanıtı değildir.

## Kabul sınırı

CI sentetik manifest, disposable PostgreSQL üzerinde read-only plan, atomik
rollback, tekrar kayıt, token/kimlik/scope engelleri ve gerçek runtime rolüyle
FastAPI verify + telemetry insert/idempotency/reject testlerini çalıştırır.
Windows CI'da kurulu yönetim GUI'sinin taslağı kaydetmeden içe alması, mevcut
profil/token'ın korunması ve yerel sertifikalı PLC/HTTPS testleri denenir.
Fiziksel PLC, gerçek müşteri Supabase projesi, public HTTPS, SMTP/MFA,
Windows fiziksel reboot, Authenticode ve canlı saha kabulü henüz yapılmaz.
