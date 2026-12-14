# Phase 3.1 — Canlı dashboard güvenilirliği

Başlangıç: main 7105bfc99a11aa1c2b573a45fda75fe9774d79e4. Üretim Gateway, PLC, MQTT, PostgreSQL, Auth ve cloud workflow koduna dokunulmaz.

İlk dilim: WebSocket otomatik reconnect (1–15 saniye), API erişilebilirliği ile stream bağlantısı ayrımı, yeni snapshot'ın eski REST/WS kaydıyla ezilmemesi, seçili makinenin tarihçesinin ayrılması, sayısal sıcaklık ve kalite kontrolü, bitmiş alarmların aktif sayılmaması. Cloud oturum token değişiminde App yeniden mount edilir; seçim sıfırlanması bilinçli güvenlik/yaşam döngüsü tercihi. 15 saniyelik freshness sınırı korunur; 5 saniyeden fazla gelecekteki kaynak timestamp'i geçerli canlı veri olarak gösterilmez. Vite geliştirme proxy'sinde WS desteği etkin. 

Test: gerçek React/Vite sayfası üzerinde sentetik REST/WebSocket Playwright fixture. Bu test gerçek Supabase Auth, canlı PLC, gerçek ağ veya render latency ölçümü değildir. CI kabulü beklenir. Sonraki dilim: gerçek yetkili browser source-to-render ölçümü, makine/gateway detayları, tarih aralığı, tag mapping ile enerji/gaz. PLC salt okunur kalır.
