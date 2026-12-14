# Phase 3.2 — Operasyon paneli

Base: fdc6b0e87296f69b5b320e7f57a8fd109c367cf8. Dashboard işlevlerini geliştirir; API, Gateway, MQTT, PostgreSQL ve PLC kodu değişmez.

- Salt okunur fabrika kapsam seçimi: yalnız /api/machines tarafından görülen tenant/factory çiftleri; /api/factories adları etiketlemek için kullanılır. Telemetrisi olmayan kayıtlı fabrikalar bu ilk dilimde seçilebilir değildir. Filtre yetkilendirme sınırı değildir; API yetkisi değişmez.
- Makine kartları: gerçek/son sıcaklık, hedef, fark, kaynak yaşı, kalite ve brülör durumu. Eksik değerler uydurulmaz. Enerji/gaz tag mapping Phase 3.5'e bırakılır.
- Kapsamla uyumlu grafik, alarm, gateway ve KPI; arama ve durum filtreleri yalnız makine listesine uygulanır. Gateway paneli hâlâ son telemetriyi gösteren tek gateway özeti, tam envanter değil.
- Mobil navigasyon, erişilebilir etiketler, gerçek React/Playwright sentetik regresyonu. Test gerçek Supabase veya fiziksel PLC kabulü değildir. CI beklenir.
