# Güvenlik durumu ve gereksinimler

Bu repository ilk güven sınırlarını kurar ancak üretim güvenliği tamamlanmamıştır.

## Mevcut kod kontrolleri

- Gateway bearer token'ı demo identity allowlist ile tenant/factory/gateway üçlüsüne bağlanır.
- Read endpoints viewer/operator/admin demo bearer token ister ve demo tenant'a scope eder.
- Telemetry Pydantic schema doğrulaması, kaynak enum'u, UUID, max-length, JSON NaN engeli ve unique message_id var.
- Gateway SQLite WAL + synchronous FULL queue; backend commit sonrası application ack; MQTT QoS1 QoS broker teslimini veri commit'i saymaz.
- Fiziksel PLC output/write/control API yoktur. Simulator control API simüle edilen state içindir.

## Tamamlanmadan gerçek kullanım yok

- Demo bearer token'ları parolalı kullanıcı/session değildir; Argon2id/OIDC, MFA, expiry, rotation, CSRF koruması yoktur.
- `DEMO_USERS` sabit demo tenantı kullanır. Kalıcı organization/factory/machine grants, RBAC matrix, PostgreSQL RLS, cross-tenant tam izolasyon ve admin audit yoktur.
- HTTP API TLS'yi kendi başına sonlandırmaz; reverse proxy/HSTS/CORS policy/rate limiting/abuse control yoktur.
- Demo broker anonymous; prod broker için TLS, device identity, per-topic ACL ve credential revocation şart.
- OPC UA client demo'da cert validation ve user auth yapılandırmaz. Gerçek PLC'ye bağlanmak uygun değildir.
- Secrets `.env`/secret manager ile enjekte edilmeli, kaynakta gerçek secret bulunmamalı.
- Backup/restore, dependency scanning/SBOM, penetration test ve IEC/NIST uygunluk değerlendirmesi yok.

NIST SP 800-82 / IEC 62443 OT güvenlik tasarımına referanstır, bu ürünün sertifikalı ya da uyumlu olduğuna dair iddia değildir. PLC'yi public internet'e açmayın; OT/IT segmentasyonunu uzmanla doğrulayın. Güvenlik sistemleri ve lokal PLC otomasyonu ERP'den bağımsız kalmalıdır.
