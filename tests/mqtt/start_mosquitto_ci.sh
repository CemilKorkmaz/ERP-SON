#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="${RUNNER_TEMP:-/tmp}/erp-son-mqtt-ci"
IMAGE="eclipse-mosquitto:2.0.20"
NAME="erp-son-mqtt-ci"
mkdir -p "$WORK/data"
rm -f "$WORK"/{ca.key,ca.crt,server.key,server.crt,server.csr,server.ext,passwords,acl,mqtt.conf}
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$WORK/ca.key" -out "$WORK/ca.crt" \
  -days 2 -subj "/CN=ERP-SON CI MQTT Test CA" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$WORK/server.key" -out "$WORK/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1
cat > "$WORK/server.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
keyUsage=digitalSignature,keyEncipherment
EOF
openssl x509 -req -in "$WORK/server.csr" -CA "$WORK/ca.crt" -CAkey "$WORK/ca.key" \
  -CAcreateserial -out "$WORK/server.crt" -days 2 -sha256 -extfile "$WORK/server.ext" >/dev/null 2>&1
chmod 600 "$WORK/ca.key"
chmod 755 "$WORK"
docker run --rm --user 0:0 --entrypoint sh -v "$WORK:/work" "$IMAGE" -c \
  'chown 1883:1883 /work/server.key /work/server.crt /work/ca.crt /work/data && chmod 600 /work/server.key && chmod 644 /work/server.crt /work/ca.crt && chmod 777 /work/data && mosquitto_passwd -c -b /work/passwords gw-demo gw-demo-ci-password && mosquitto_passwd -b /work/passwords gw-other gw-other-ci-password && mosquitto_passwd -b /work/passwords ingestion ingestion-ci-password && chown 1883:1883 /work/passwords && chmod 644 /work/passwords'
cat > "$WORK/acl" <<'EOF'
user gw-demo
topic write v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/telemetry
topic write v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/health
topic read v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/ingestion-ack
user gw-other
topic write v1/other-tenant/other-factory/other-gateway/telemetry
topic write v1/other-tenant/other-factory/other-gateway/health
topic read v1/other-tenant/other-factory/other-gateway/ingestion-ack
user ingestion
topic read v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/telemetry
topic write v1/phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a/ingestion-ack
topic read v1/other-tenant/other-factory/other-gateway/telemetry
topic write v1/other-tenant/other-factory/other-gateway/ingestion-ack
EOF
cat > "$WORK/mqtt.conf" <<'EOF'
per_listener_settings true
listener 8883 0.0.0.0
allow_anonymous false
password_file /mosquitto/config/passwords
acl_file /mosquitto/config/acl
cafile /mosquitto/config/ca.crt
certfile /mosquitto/config/server.crt
keyfile /mosquitto/config/server.key
persistence true
persistence_location /mosquitto/data/
autosave_interval 1
max_inflight_messages 32
max_queued_messages 64
retain_available false
max_packet_size 262144
EOF
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --restart=no -p 127.0.0.1:18883:8883 \
  -v "$WORK:/mosquitto/config:ro" -v "$WORK/data:/mosquitto/data" "$IMAGE" \
  mosquitto -c /mosquitto/config/mqtt.conf >/dev/null
for _ in $(seq 1 60); do
  if openssl s_client -connect 127.0.0.1:18883 -CAfile "$WORK/ca.crt" -verify_hostname localhost </dev/null >/dev/null 2>&1; then
    printf 'MQTT_HOST=127.0.0.1\nMQTT_PORT=18883\nMQTT_TLS_CA=%s/ca.crt\nMQTT_DATA_DIR=%s/data\nMQTT_USERNAME=gw-demo\nMQTT_PASSWORD=gw-demo-ci-password\n' "$WORK" "$WORK"
    exit 0
  fi
  sleep 1
done
docker logs "$NAME" >&2 || true
exit 1
