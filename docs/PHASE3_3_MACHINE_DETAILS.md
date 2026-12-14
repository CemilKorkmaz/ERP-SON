# Phase 3.3 — Makine detay ekranı

Base 17795d807ea3a83d3dae2262af6876bb5ea435e2. Yeni salt okunur detay ekranı: sıcaklık, hedef, brülör, gateway, kaynak/kalite/timestamp; 15 dakika/1/6/24 saat geçmiş sorguları; minimum/maksimum/örnek ortalaması; makine alarm geçmişi. Tarih sınırları UTC timezone-aware, en fazla 24 saat. Önceki history/alarm API sözleşmesi korunur. Tenant/factory/machine yetkileri backend'de zorunludur. Her sorgu en yeni 5000 telemetri ve 500 alarm ile sınırlı. İstatistikler yalnız dönen GOOD sayısal örnekleri temsil eder; 24 saatin tamamı için toplulaştırma veya downsampling değildir. Geçmiş sabit sorgu aralığıdır; kullanıcı yeniler. 15 sn üzeri boşluklar grafikte kesilir. Aktif alarm reset/PLC write yoktur.

Yeni API regresyonları ve gerçek React sentetik browser testi eklenmiştir. CI ve gerçek bulut browser kabulü beklenir. Gateway/transport ve DB migration yok. Sonraki hedef Windows Gateway EXE prototipi; Phase 3.4–3.7 daha sonra.
