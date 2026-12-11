# Faz 2.5.2 — Yetkili bulut doğrulama önerisi (taslak)

**Bu bir öneridir; dispatch izni değildir.** Faz 2.5.1 PR'ı birleştirilmeden ve var olan korumalı GitHub Environment onayı alınmadan gerçek bulut workflow'u çalıştırılmamalıdır. Bu görevde workflow dispatch'i yapılmayacak, Supabase ayarı/rol/RLS/secret değiştirilmeyecek ve hosted broker kurulmayacaktır.

## Amaç

Faz 2.5.1'in gerçek TLS broker ve PostgreSQL 17 CI doğrulamasından sonra, sadece yetkili ve önceden ayrılmış bir cloud test fixture'ında MQTT ingest davranışını doğrulamak; HTTP varsayılanını ve önceki HTTP baseline'ını korumak. Bu koşu performans kazancı varsaymaz ve gerçek PLC yazımı içermez.

## Ön koşullar

1. PR #20 exact-final-SHA push ve PR CI tamamen başarılı olmalı; `Phase 2.5.1 MQTT PostgreSQL E2E` raporu bulunmalı ve fail-closed kabul kuralları sıfır hata vermeli.
2. Kod incelemesi, owner onayı ve mevcut korumalı GitHub Environment approval alınmalı.
3. Mevcut, ayrılmış test tenant/factory/Gateway ve mevcut secret-manager değerleri/ACL'leri yetkili operatörce doğrulanmalı. Bu öneri yeni secret istemez veya secret içeriği kaydetmez.
4. Gateway kimliği için dar MQTT ACL ve uygulama ACK anahtarı önceden yapılandırılmış olmalı; sertifika zinciri ve hostname doğrulaması geçmeli. Anonymous erişim veya tenant wildcard ACL kabul edilmez.
5. Faz 2.4.2'nin HTTP varsayılanı ve kullanıcı tarafından raporlanan bir saatlik baseline yalnızca karşılaştırma bağlamı olarak saklanmalı; fixture veya acceptance değerleri değiştirilmemeli.

## Güvenli çalışma profili

- Önce kısa, düşük hızlı smoke: az sayıda sentetik/izinli telemetri, normal reconcile, ACK sonrası SQLite temizliği.
- Ardından onaylı pencere içinde planlı broker/network kesintisi ve kurtarma. OPC UA sampling kesinti boyunca izlenir; broker session durumu kaybedilse bile SQLite aynı kimliklerle kaynak-gerçeği olarak kalır.
- Ayrı doğrulamalar: PUBACK DB commit'ten önce; DB commit var ama uygulama ACK'i kayıp; aynı message ID retry; duplicate idempotency; timestamp sırası/latest snapshot; yanlış topic/payload identity, forged ACK, hatalı kimlik bilgisi/CA, retained telemetry/ACK redleri.
- Gateway en fazla 4 veritabanı bağlantısı toplam sınırına yaklaşmamalı; Gateway'in DB istemcisi olmamalı. Runtime API havuzu 3, overflow 0, reserve 1 olarak raporlanır.
- Herhangi bir beklenmeyen tenant çaprazlaması, PLC write, credential leak, TLS/ACL ihlali, DB limit ihlali, eksik ID, duplicate persistence veya bounded shutdown ihlalinde koşu derhal durdurulur; kayıtlar/fixture kapsamı onaylı cleanup prosedürüyle ele alınır.

## Raporlanacak sonuçlar

Kaynak → SQLite enqueue/claim → publish/HTTP request → broker PUBACK → API/DB commit → uygulama ACK aşamaları bounded ve sanitized ölçülür. HTTP'nun legacy metrik tanımları korunur; backlog'suz sağlıklı kayıtlar, recovery sırasında yeni kayıtlar ve kesinti-origin backlog kayıtları ayrı ayrı raporlanır. HTTP/MQTT eşdeğer koşu ancak aynı kaynak popülasyonu, machine seti, poll cadence'i, API/DB pool'u ve pencereyle karşılaştırılabilir. Her iki taşıma için P50/P95/max, retry, request/publish frequency, in-flight, CPU/RSS ve DB bağlantıları yayımlanır; farklar ölçüm belirsizliğiyle raporlanır, "MQTT daha hızlı" sonucu ancak veri desteklerse ifade edilir.

Rapor sanitizasyonu test başlamadan doğrulanır. Kaynak/message ID listeleri, parolalar, ACK anahtarları, sertifika private key'leri ve DB URL'leri artifact/log içine yazılmaz. Başarısız/engellenmiş koşu raporu da credential-free olmalıdır.

## Yetki sınırı

Bu belge yalnızca owner review için plan sunar. Gerçek cloud workflow dispatch'i, test tenant hazırlığı veya Supabase üzerinde herhangi bir işlem için ayrı ve açık kullanıcı/owner yetkisi gerekir. PR #20 CI ve merge sonucu, bu cloud koşusuna otomatik yetki vermez.
