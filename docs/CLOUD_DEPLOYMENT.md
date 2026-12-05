# Pilot bulut dağıtım notları

`docker-compose.yml` bir geliştirme/pilot iskeletidir; varsayılan şifre ve anonymous MQTT ile internete açılmamalıdır. Gerçek dağıtım öncesi aşağıdakiler tamamlanmalı:

- Secret manager/.env deployment secrets; demo credentials rotate; API yalnızca TLS reverse proxy arkasında.
- MQTT listener TLS, client certificate/password auth, per-gateway ACL (`v1/<tenant>/<factory>/<gateway>/telemetry` publish; yalnızca kendi `ingestion-ack` subscribe); anonymous listener yok.
- API OIDC/MFA, rate limit, authorization policies, audit logging, tenant-scoped DB queries/RLS.
- PostgreSQL migration, backup encryption, off-host backup, recovery exercise, retention plan, monitoring/alerts.
- Network policies: PostgreSQL/private bridge'de kalır, public port açılmaz; OPC UA sadece site LAN/OT segmentinde kalır.
- Image scan, pinned base image update process, TLS cert renewals, health checks, logging/rotation, resource limits.

## Compose ile yerel pilot test

`.env.example` kopyalayıp yerel demo parolalarını yalnızca izole ortamda kullanın: `docker compose up --build`. Compose host portlarını API/OPC/simulator için loopback'e bağlar; UI 5173'te görünür. Compose DB kalıcı volume'dadır; henüz migration/backup job yok.

Compose simulator container içinde OPC UA'da, browser'a Simulator API proxy `/simulator/api/...` şeklinde gider. Gateway host kurulumunda `gateway/config.example.json` adresleri `localhost` olmalıdır; Docker içinde çalışan gateway olsaydı servis DNS'i `mqtt` ve `simulator` olmalıydı. Compose içinde Gateway process yoktur; Gateway host'ta ayrıca başlatılır. Demo anonymous broker sadece lokal geliştirme içindir.

DNS/domain, HTTPS reverse proxy, certificate authority, bulut/VPS hesabı ve dış ağ kurulumu kullanıcı/saha yetkilileri tarafından sağlanmalıdır. Hiçbir canlı deployment bu repository çalışması kapsamında yapılmamıştır.
