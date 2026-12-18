# Windows yerel kabul raporu · 18 Aralık 2026

## Kapsam ve karar

CemilKorkmaz/ERP-SON main sürümü `ffc3e407` ile yerel ZIP dizini ayrı bir Git kopyasında karşılaştırıldı. İlk aşamadaki 18 kaynak dosyası farkı ve rapor korundu. İki aşamanın değişiklikleri `codex/windows-gateway-alarms-478` dalında incelemeye sunuluyor. Gerçek Supabase, mevcut kimlik bilgileri, .env.cloud.local ve saha PLC’leri kapsam dışı bırakıldı. Üretim kurulumu ve bilgisayar yeniden başlatması yapılmadı.

**515 başarılı, 0 son denemesi başarısız, 6 atlanan.** Bu sayım farklı çalıştırmalardaki her testin son sonucunu bir kez içerir. İlk grupta 471 başarılı ve 27 atlanan vardı. Atlananların 22’si ve integration filtresiyle dışarıda kalan 23 testin 22’si ek koşularda geçti. Altı açık madde aşağıdaki tablolarda gösterildi. Yeni dalda Linux CI sonucu ve çok saatli dayanıklılık henüz doğrulanmadı. Üretim onayı verilmedi.

## Gateway gecikmesi

[CI #478](https://github.com/CemilKorkmaz/ERP-SON/actions/runs/50250516838) içindeki 154984493048 işinin phase232 tanı çıktısında 477 canlı ölçümden biri 10.386,817 ms sürdü. p95 değeri 7.240,185 ms idi. En yavaş örneğin ölçümden gözleme süresi 153,789 ms, kuyruğa yazımı 1,119 ms, kalıcı kayıttan ilk göndericiye kadar beklemesi 4.216,387 ms ve HTTP başlangıç farkı 0,333 ms idi. API tamamlandıktan sonraki 6.000,374 ms beklemenin 5.999,684 ms’si testin uyguladığı gecikmeydi. Veritabanı işlemi 8,652 ms, commit 0,338 ms, ACK sırası 0,004 ms, SQLite işlemi 0,163 ms sürdü. HTTP havuzu beklemesi sıfırdı. Yeniden deneme veya öncelik düşüşü yoktu. Olay döngüsünün en yüksek gecikmesi 3,43 ms idi.

**Doğrudan neden**, ilk gönderim bekleyişiyle zorunlu yanıt gecikmesinin toplamının tek başına 10 saniyeyi aşmasıdır. İki canlı gönderici yavaş yanıt beklerken ayrı taramaların küçük paketlere bölünmesi kapasiteyi tüketebilir. O andaki işçi durumunu tek örnekten kesinleştirmek mümkün değil.

| Yerel yavaş yanıt koşusu | Canlı | p95 ms | En kötü ms | En uzun kuyruk ms | Sınırı aşan |
|---|---:|---:|---:|---:|---:|
| Başlangıç |454|7556,806|9228,352|4015,749|0|
| İlk paketleme denemesi |454|8225,660|10259,767|3992,199|3|
| Uyarlamalı paketleme, eşzamanlı yoğun yük |475|9696,422|12065,822|5678,903|18|
| İzleme maliyeti azaltıldıktan sonra |576|7283,550|8599,852|2095,101|0|

Başlangıçta birebir tekrarlanmadı. Ara sürümlerde aynı sınıra takılan ölçümler üretildi. Arka plan yükleri farklı olduğundan iyileşmenin her değişikliğe düşen payı ölçülemedi. Son yavaş test 412,19 saniye, normal 3.500 mesaj testi 139,91 saniye sürdü. Kabul sınırı 10 saniye kaldı. 3.500 geçmiş kayıt, 50’lik paket, 2 saniye tarama, 2 canlı ve 1 geçmiş göndericisi, 3 bağlantı ve sıfır taşma, 4 bağlantı sınırlı rol ve 3/4/6 saniyelik yapay gecikmeler korundu.

- Gateway çoklu makine okumalarını kısa süreyle birleştiriyor. Yanıt süresi tarama aralığını geçtiğinde ve son canlı işçi meşgulken en fazla iki taramayı 2,1 saniyeyle sınırlı olarak grupluyor. Alarm, dolu paket ve tekrar denemeler bu beklemeye girmez. Başarı sonrası yeni iş hemen aranıyor. FIFO sırası, kayıt sahipliği ve onay koşulları korunuyor.
- İzleyici her saniye tüm satırların JSON içeriğini olay döngüsünde çözüyordu. Ara okumalar ayrı iş parçacığına alındı ve gereken olay alanlarıyla sınırlandı. Kimlik kümeleri ve tam son zamanlama denetimi korundu. Zamanlama ve simülatör dosyalarına eşdeğerlik dahil dört test eklendi.

## Yerel ortam ve dayanıklılık

PostgreSQL 17.12 ve Mosquitto yerel test dizininde geçici verilerle çalıştı. Gerçek ağ taşıması yalnızca geri döngü adreslerinde sınandı. PostgreSQL rol ve yetki, RLS, geçiş geri alma, kilit, havuz, zaman aşımı ve eşzamanlılık kontrolleri geçti.

- 10 dakika boyunca 900/900 kayıt tamamlandı. Kayıp, tekrar, yeniden deneme ve ret sıfırdı. p95 31,88 ms ve azami 45,58 ms idi. 600 mesajlık ani yük 0,528 saniyede tamamlandı. Ayrı 180 saniyelik sürekli Gateway testi de geçti.
- 120,16 saniyelik kesintide 177 çevrimdışı mesaj birikti. Ani kapanış ve aynı SQLite dosyasıyla açılış sonrasında 471/471 kayıt teslim edildi. Kuyruk 135,158 saniyede boşaldı. B senaryosunda 78 onay alındı. C senaryosunda kaybolan HTTP onayı sonrası aynı kimlikle yeniden gönderim tek satır ve tek alındı kaydı bıraktı. Geç gelen eski ölçüm güncel durumu bozmadı.
- MQTT üzerinde TLS, erişim reddi, 120 saniye kesinti, otomatik bağlantı, tekrar gönderim, kalıcı yazma gecikmesi ve commit sonrası ACK sınandı. İki taşıma testi 297,07 ve 263,54 saniyede geçti. Son kuyruk boştu.
- İlk denemelerde OpenSSL eksikliği, yerel test sertifikasında anahtar tanımlayıcısı eksikliği ve Windows’ta kapanan süreç SQLite dosyasını bırakmadan yeniden açma sorunu görüldü. Test sertifikası düzeltildi, çocuk sürecin bitmesi beklendi. İlk Mosquitto 2.1.4 denemelerinden sonra CI ile uyumlu 2.0.20 kullanıldı. TLS doğrulaması açık kaldı.
- Rol testi WinError 193 verdi. Bash seçimi düzeltildikten sonra tekrar geçti. Geçici dizini depo içinde seçen ilk denemede kanca yolu kontrolü takıldı. Varsayılan haricî geçici dizinle tam seri geçti. İki eşzamanlılık testi gecikme tetikleyicisi etkinleştirilerek tekrar çalıştırıldı.

## Alarm ayrımı ve önceki aşamanın kontrolü

Simülatörde `gas_pressure_alarm`, `motor_fault_alarm` ve `high_temperature_alarm` yalnızca yerel demo eşlemesine eklendi. Ortak PLC alarm biti korundu. API, ayrıntılı simülasyon sinyallerini Gaz basıncı, Motor arızası ve Yüksek sıcaklık adlarıyla ayrı olaylara dönüştürüyor. Aynı olay için ortak alarmın ikinci kez açılması önlendi. Genel FAULT ve mevcut PLC sözleşmesi korundu. Tür bilgisi içermeyen eski geçmiş satırları değiştirilmedi.

Arayüzde bağımsız seçimler ve senaryo temizleme kontrol edildi. Yerel homojenizasyon fırınında üç alarm birlikte açıldı, sırayla kapatıldı. Aktif sayıları 3, 2, 1, 0 olarak izlendi. Geçmişte üç ayrı başlangıç ve bitiş doğrulandı.

İlk aşamanın Windows geçici dizin, soket hatası, POSIX kontrolü, OPC UA yeniden bağlantı, demo izolasyonu ve yeniden başlatma, simülatör eski komutları ve Vite ile Supabase JS paket değişiklikleri incelendi. Python bağımlılık kontrolü, ön yüz derlemesi ve `node tests/cloud_playwright_regression.mjs` geçti. Kasıtlı API kesintisinde Vite bağlantı reddi kaydetti. Windows test yardımcısı çocuk süreçte SIGTERM işleyicisini tetikler. Unix işletim sistemi sinyal teslimi ayrıca Linux gerektirir. Windows kaynak sayacı açık tanıtıcıları ölçer. Test API’si boş port seçer. Broker kontrolü süreç ve yapılandırma yoluyla sınırlandırıldı.

## Önceki 50 testin dökümü

Yerel JUnit dosyaları verify, pgsuite, role2, backend9, recovery, latency, mqttdelay, mqtt200, mqtt201, cli ve finalslow isimleriyle test dizininde tutuldu. Ham çıktılar, sertifikalar, gizli dosyalar ve veritabanları dal kapsamına alınmadı.

### 27 atlanan

| No | Test | İlk çalışmama nedeni | Son durum |
|---:|---|---|---|
| 1 | `tests.integration.test_supabase_runtime_preflight::test_fastapi_runtime_dsn_reaches_only_the_authorized_supabase_project` | Yetkili gerçek Supabase projesi gerektirir, kullanıcı kapsam dışı tuttu | Atlandı |
| 2 | `test_release_symlink_rejected` | POSIX dosya sistemi gerekir | Atlandı |
| 3 | `test_service_credentials_bound_to_profile_and_project_no_environment_secret` | POSIX kimlik dosyası izinleri gerekir | Atlandı |
| 4 | `test_systemd_notify_datagram` | Linux systemd datagramı gerekir | Atlandı |
| 5 | `test_reject_insecure_directory_and_symlinks` | POSIX sahiplik ve izin kontrolü gerekir | Atlandı |
| 6 | `test_real_opcua_gateway_graceful_and_inflight_shutdown` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 7 | `test_connection_loss_preserves_sqlite_rows_restart_recovers_and_duplicate_is_idempotent` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 8 | `test_postgresql_former_lookup_pattern_vs_bulk_statements` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 9 | `test_postgresql_statement_counts_for_25_50_100_message_batches` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 10 | `test_postgresql_duplicate_receipt_conflict_and_transaction_failure_never_ack` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 11 | `test_postgresql_concurrent_old_sample_cannot_erase_snapshot_or_active_alarm` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 12 | `test_postgresql_gateway_authorization_and_http_ack_only_after_commit` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 13 | `test_postgresql_3500_history_messages_drain_while_live_batch_is_acked` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 14 | `test_postgresql_600_message_burst_collects_every_batch` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 15 | `test_postgresql_http_producer_preserves_schedule_and_measures_auth_roundtrips` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 16 | `test_postgresql_session_rollback_and_pooled_connection_reuse` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 17 | `test_postgresql_pool_acquisition_and_advisory_lock_wait_are_measured` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 18 | `test_postgresql_lock_timeout_returns_safe_http_diagnostic_and_rolls_back` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 19 | `test_postgresql_deadlock_is_reported_safely_over_http` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 20 | `test_postgresql_10min_normal_load_and_10msg_per_second_capacity` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 21 | `test_postgresql_artificial_50_150_250ms_per_statement_profiles` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 22 | `test_postgresql_http_burst_600_with_bounded_pool_and_worker_profiles[1]` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 23 | `test_postgresql_http_burst_600_with_bounded_pool_and_worker_profiles[2]` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 24 | `test_postgresql_http_burst_600_with_bounded_pool_and_worker_profiles[4]` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 25 | `test_postgresql_http_burst_600_with_bounded_pool_and_worker_profiles[6]` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 26 | `test_postgresql_bounded_pool_timeout_and_stale_connection_recovery` | Geçici PostgreSQL 17 etkin değildi | Geçti |
| 27 | `test_full_ci_cleanup_preflight_cli_benchmark_profile_and_fixture_isolation` | Geçici PostgreSQL rol testi etkin değildi | Geçti |

### 23 kapsam dışı

| No | Test | İlk çalışmama nedeni | Son durum |
|---:|---|---|---|
| 1 | `test_actual_runtime_readonly_evidence_and_stale_or_mismatching_rejection` | integration filtresi | Geçti |
| 2 | `test_real_pg_runtime_grants_bootstrap_and_rls` | integration filtresi | Geçti |
| 3 | `test_real_pg_refuses_excess_grant_and_rolls_back_atomic_permissions` | integration filtresi | Geçti |
| 4 | `test_real_runtime_activation_readonly_and_budget` | integration filtresi | Geçti |
| 5 | `test_real_isolated_frontend_build_with_public_values_only` | integration filtresi | Geçti |
| 6 | `test_real_candidate_registration_readonly_rollback_and_scoped_ingestion` | integration filtresi | Geçti |
| 7 | `test_real_postgres_plan_apply_repeat_and_no_active_engine` | integration filtresi | Geçti |
| 8 | `test_real_postgres_rejects_unrelated_schema` | integration filtresi | Geçti |
| 9 | `test_real_postgres_migrations_rollback_as_one_transaction` | integration filtresi | Geçti |
| 10 | `test_actual_gateway_sender_retries_same_id_partial_ack_and_latency_profiles` | integration filtresi | Geçti |
| 11 | `test_committed_ingest_with_lost_http_ack_retries_same_id_before_delete` | integration filtresi | Geçti |
| 12 | `test_production_gateway_120s_offline_and_abrupt_same_file_restart` | integration filtresi | Geçti |
| 13 | `test_shared_recovery_acceptance_all_a_b_c_on_disposable_postgres17` | integration filtresi | Geçti |
| 14 | `test_late_older_gateway_history_keeps_newer_machine_snapshot` | integration filtresi | Geçti |
| 15 | `test_phase252_concurrent_multimachine_batches_keep_ordered_snapshots` | integration filtresi | Geçti |
| 16 | `test_phase252_same_machine_trigger_transactions_overlap_before_snapshot_lock` | integration filtresi | Geçti |
| 17 | `test_phase242_short_real_gateway_soak_on_disposable_postgres` | integration filtresi | Geçti |
| 18 | `test_phase252_evidence_query_cost_is_measured_on_disposable_postgres` | integration filtresi | Geçti |
| 19 | `test_phase252_sustained_mqtt_persistence_delay_exposes_backlog_and_preserves_commit_ack_order` | integration filtresi | Geçti |
| 20 | `test_phase251_real_mqtt_postgres_transport_contract` | integration filtresi | Geçti |
| 21 | `test_phase252_mqtt_postgres_transport_contract` | integration filtresi | Geçti |
| 22 | `test_phase252_disposable_postgres_mqtt_acceptance` | integration filtresi, gerçek Actions çalıştırma kimliği ve Docker ortamı gerekir | Atlandı |
| 23 | `test_full_3500_gateway_backlog_with_live_sampling_and_restricted_postgres_role` | integration filtresi | Geçti |
