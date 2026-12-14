# Phase 2.5.2 — Korumalı Supabase MQTT kabul kanıtı (49254075513)

Tarih: 14 Aralık 2026. Proje sahibi Cemil Korkmaz, bu çalıştırmanın kabul kanıtı olarak kaydedilmesine ve teknik kabulün insan incelemesinden ayrılması için raporlama düzeltmesine onay verdi.

## Değiştirilemez kaynaklar

- [Korumalı workflow, run 49254075513](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/49254075513), attempt 1.
- Test edilen main commit: `f128fd81c07c8d42dab35e9c762076228664279b` (PR #26 merge).
- [Standalone MQTT artifact 16738070297](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/49254075513/artifacts/16738070297).
- [Genel rapor artifact 16736229004](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/49254075513/artifacts/16736229004).
- Standalone JSON SHA-256: `8f5cf0903e4444856dc936f3147f9d2165ec0ef56284a3a2941ab65bb272b61e`.
- Genel JSON SHA-256: `0c97865afae6cc5285ce6dda682fc5a72f4687a013b69435578430c3ec4a6ef6`.

## Gözlenen teknik sonuç

Standalone rapor: status=passed, passed=true, failed_conditions=[], cleanup_succeeded=true, sqlite_integrity=ok. Sekiz senaryonun tamamı passed; bağımsız source, durable enqueue, attempted, application ACK, telemetry ve receipt kümeleri 4391 kayıt (3500 history, 891 canlı); bütün ID eşleşme kontrolleri true ve final kuyruk kategorileri sıfır. Başlangıç kabulü 15.051 s, peak oldest live 3.052 s. Geçmiş cohort uzlaştırması 161.072 s (180 s sınırı); broker kesintisi 120.760 s. Test korumalı sentetik fixture üzerindedir; gerçek fabrika PLC'si veya production broker sertifikasyonu değildir.

## Workflow sonucu ve review ayrımı

GitHub workflow sonucu **failure** olarak kalmaktadır: local-regression, korumalı preflight ve MQTT workload adımı success; genel JSON/Markdown rapor adımı failure. Genel rapor workflow_status=success, read_only_preflight_passed=true, selected_checks_passed=false; standalone real_supabase_validation_status=unverified_pending_owner_run. Önceki rapor kodu owner_run_passed_reviewed değerini teknik geçiş için de şart koşmuştur. Bu alanın koşuldan ayrılması, eski workflow sonucunu değiştirmez ve hiçbir çalıştırmayı otomatik olarak insan incelemesi yapılmış saymaz. Bağımsız doğrulayıcı ve bütün teknik sınırlar korunur. Bu kayıt, kaynak artefakt incelemesini belgeler; bağımsız doğrulayıcının aynı ham artefakta offline yeniden yürütüldüğü iddiası değildir. Yeni rapor kodunun CI doğrulaması ayrıdır.

## Kalan işletim riski

Kesinti sonrası yeni canlı veri ACK gecikmesi yükselmiştir (rapor P95 yaklaşık 134.7 s). Kayıpsız kurtarma başarılı olsa da gerçek zamanlı kullanıcı görünümü açısından izlenecektir. HTTP varsayılan transport olarak kalır. Windows Gateway paketleme, fiziksel PLC/pilot, gerçek zamanlı dashboard kabulü henüz tamamlanmamıştır.
