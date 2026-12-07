# S7-1200 / TIA Portal saha entegrasyonu (ön hazırlık)

> Gerçek PLC bağlanmış veya bu depo ile onaylanmış değildir. PLC programı/tag adresi uydurulmamıştır. Bu yazılım mevcut otomasyonu yönetmez; ERP tarafında fiziksel write/command yolu yoktur. Çalışma, otomasyon mühendisi tarafından read-only ve saha prosedürleriyle doğrulanmalıdır.

## Saha öncesi kontrol listesi

1. CPU'nun tam S7-1200 modelini, order number, firmware ve kullanılan TIA Portal sürümünü üretici dokümantasyonundan teyit edin.
2. Seçilen CPU/firmware kombinasyonunda OPC UA server özelliği ve gerekli lisansın bulunduğunu doğrulayın. Destek/performans sınırlarını Siemens ürün dökümanına göre kontrol edin.
3. Fabrika OT ağı, Gateway'in NIC/route/firewall kuralı ve OPC UA portunu OT ağ uzmanıyla inceleyin. PLC'yi internete açmayın; inbound internet port-forward kullanmayın.
4. TIA Portal'da OPC UA server'ı yetkili mühendis yapılandırmalı; ayrı ve minimum yetkili identity, sertifika ve trust relationship oluşturmalıdır. Salt-okunur erişim teyit edilmeli; güvenlik seviyesini düşürmek veya koruma kilitlerini gevşetmek çözüm değildir.
5. Yayımlanacak PLC tag listesini ve anlamlarını PLC/HMI programına göre belirleyin: tag adı, Node ID, datatype, engineering unit, scale/offset, sample period, source timestamp, alarm/state semantics, allowed read access.
6. Node ID'leri `gateway/config.example.json` kopyasındaki demo değerleriyle değiştirmeden gerçek PLC'de kullanmayın. Mapping dosyasını review/onay sürecine alın. Node discovery aracı bu sürümde yoktur.
7. Sertifika fingerprint'i ve client/server trust doğrulamasını sahada test edin. Sertifika doğrulamayı kapatmayın. Bu ilk gateway kodu OPC UA security policy/sertifika parametrelerini henüz uygulamamaktadır; bu eksiklik giderilmeden gerçek PLC'ye bağlamayın.
8. Önce OPC UA client test aracıyla bağlantı, browse, datatype ve read-only izinlerini doğrulayın; ardından gateway ile düşük ve yetkili mühendisçe seçilmiş sampling rate kullanın.
9. Gateway ölçümlerini PLC/HMI ve uygun izlenebilir kalibreli ölçümle karşılaştırın; timestamp, units, quality, scan rate ve alarm geçişlerini kayıt altına alın.
10. Ağ kesintisi/PLC restart/cloud kesintisi testlerini onaylı çalışma planıyla yapın. Mevcut PLC emniyet ve yerel operatör kontrolü Gateway/cloud'dan bağımsız kalmalıdır.

## Demo OPC UA

`opc.tcp://localhost:4840/freeopcua/server/` endpoint'i ve `plc/tag-mappings/simulator.json` yalnızca lokal simülasyon içindir. Namespace/node id gerçek Siemens PLC'ye ait değildir. Simulator'da üç makinenin node'ları `temperature_actual`, `temperature_target`, `burner_active`, `gas_total_nm3`, `energy_total_kwh`, `machine_state`, `alarm_active`, `sensor_quality` içerir.

## Güvenlik

Saha firewall/OT segmentation/DMZ tasarımı ve threat/risk değerlendirmesi OT security uzmanıyla yapılmalıdır. NIST SP 800-82 ve IEC 62443 ilkelerine başvurulabilir; burada anılmaları standarda uyum/sertifika anlamına gelmez. Güvenlik fonksiyonları, brülör emniyeti, E-stop, interlock, safety PLC veya sıcaklık/gaz limitleri ERP/Gateway'e devredilemez.
