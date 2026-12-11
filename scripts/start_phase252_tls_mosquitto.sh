#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNNER_TEMP="${RUNNER_TEMP:-/tmp}"
WORK="$RUNNER_TEMP/erp-son-phase252-mqtt"
ENV_FILE="$RUNNER_TEMP/cloud-mqtt-env.sh"
IMAGE="eclipse-mosquitto:2.0.20"
CONTAINER="erp-son-phase252-mqtt"
PORT="18884"
IDENTITY="phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a"
OTHER_IDENTITY="other-tenant/other-factory/other-gateway"

mkdir -p "$WORK/data" "$RUNNER_TEMP/phase252-mqtt-control"
chmod 700 "$WORK" "$RUNNER_TEMP/phase252-mqtt-control"
rm -f "$WORK"/{ca.key,ca.crt,server.key,server.crt,server.csr,server.ext,passwords,acl,mqtt.conf}

openssl req -x509 -newkey rsa:2048 -nodes -keyout "$WORK/ca.key" -out "$WORK/ca.crt" \
  -days 2 -subj "/CN=ERP-SON Phase 2.5.2 ephemeral test CA" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$WORK/server.key" -out "$WORK/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1
cat > "$WORK/server.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
keyUsage=digitalSignature,keyEncipherment
EOF
openssl x509 -req -in "$WORK/server.csr" -CA "$WORK/ca.crt" -CAkey "$WORK/ca.key" \
  -CAcreateserial -out "$WORK/server.crt" -days 2 -sha256 -extfile "$WORK/server.ext" >/dev/null 2>&1
chmod 600 "$WORK/ca.key" "$WORK/server.key"
chmod 644 "$WORK/ca.crt" "$WORK/server.crt"
chmod 777 "$WORK/data"
# Mosquitto runs as UID 1883 in the container. Permit path traversal to the mounted
# config files while keeping credential/key file modes private and non-listable.
chmod 711 "$WORK"

GW_USER="gw_$(openssl rand -hex 4)"
GW_PASS="$(openssl rand -hex 24)"
CONSUMER_USER="ingest_$(openssl rand -hex 4)"
CONSUMER_PASS="$(openssl rand -hex 24)"
OTHER_USER="gwother_$(openssl rand -hex 4)"
OTHER_PASS="$(openssl rand -hex 24)"
ACK_SECRET="$(openssl rand -hex 32)"

# These names and paths are repository-fixed synthetic identities only; they do not grant
# access to any external broker. Every password, ACK key, CA, and certificate is runner-ephemeral.
cat > "$WORK/acl" <<EOF
user $GW_USER
topic write v1/$IDENTITY/telemetry
topic write v1/$IDENTITY/health
topic read v1/$IDENTITY/ingestion-ack
user $OTHER_USER
topic write v1/$OTHER_IDENTITY/telemetry
topic write v1/$OTHER_IDENTITY/health
topic read v1/$OTHER_IDENTITY/ingestion-ack
user $CONSUMER_USER
topic read v1/$IDENTITY/telemetry
topic write v1/$IDENTITY/ingestion-ack
EOF
chmod 600 "$WORK/acl"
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
chmod 600 "$WORK/mqtt.conf"

docker run --rm --user 0:0 --entrypoint sh -v "$WORK:/work" \
  -e "PHASE252_GW_USER=$GW_USER" -e "PHASE252_GW_PASS=$GW_PASS" \
  -e "PHASE252_CONSUMER_USER=$CONSUMER_USER" -e "PHASE252_CONSUMER_PASS=$CONSUMER_PASS" \
  -e "PHASE252_OTHER_USER=$OTHER_USER" -e "PHASE252_OTHER_PASS=$OTHER_PASS" \
  "$IMAGE" -c 'set -eu; mosquitto_passwd -c -b /work/passwords "$PHASE252_GW_USER" "$PHASE252_GW_PASS"; mosquitto_passwd -b /work/passwords "$PHASE252_CONSUMER_USER" "$PHASE252_CONSUMER_PASS"; mosquitto_passwd -b /work/passwords "$PHASE252_OTHER_USER" "$PHASE252_OTHER_PASS"; chown 1883:1883 /work/server.key /work/server.crt /work/ca.crt /work/passwords /work/acl /work/mqtt.conf /work/data; chmod 600 /work/server.key /work/passwords /work/acl /work/mqtt.conf; chmod 644 /work/server.crt /work/ca.crt; chmod 777 /work/data'

docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
docker run -d --name "$CONTAINER" --restart=no -p "127.0.0.1:$PORT:8883" \
  -v "$WORK:/mosquitto/config:ro" -v "$WORK/data:/mosquitto/data" "$IMAGE" \
  mosquitto -c /mosquitto/config/mqtt.conf >/dev/null

export PHASE252_ENV_FILE="$ENV_FILE"
export PHASE252_WORK="$WORK"
export PHASE252_CONTAINER="$CONTAINER"
export PHASE252_PORT="$PORT"
export PHASE252_GW_USER="$GW_USER"
export PHASE252_GW_PASS="$GW_PASS"
export PHASE252_CONSUMER_USER="$CONSUMER_USER"
export PHASE252_CONSUMER_PASS="$CONSUMER_PASS"
export PHASE252_OTHER_USER="$OTHER_USER"
export PHASE252_OTHER_PASS="$OTHER_PASS"
export PHASE252_ACK_SECRET="$ACK_SECRET"
python - <<'PY'
import json
import os
import shlex
from pathlib import Path

root = Path(os.environ["PHASE252_WORK"])
env = {
    "MQTT_HOST": "localhost",
    "MQTT_PORT": os.environ["PHASE252_PORT"],
    "MQTT_TLS_CA": str(root / "ca.crt"),
    "MQTT_DATA_DIR": str(root / "data"),
    "MQTT_USERNAME": os.environ["PHASE252_GW_USER"],
    "MQTT_PASSWORD": os.environ["PHASE252_GW_PASS"],
    "ERPSON_MQTT_TEST_CONTAINER": os.environ["PHASE252_CONTAINER"],
    "ERPSON_MQTT_GATEWAY_USERNAME": os.environ["PHASE252_GW_USER"],
    "ERPSON_MQTT_GATEWAY_PASSWORD": os.environ["PHASE252_GW_PASS"],
    "ERPSON_MQTT_CONSUMER_USERNAME": os.environ["PHASE252_CONSUMER_USER"],
    "ERPSON_MQTT_CONSUMER_PASSWORD": os.environ["PHASE252_CONSUMER_PASS"],
    "ERPSON_MQTT_OTHER_USERNAME": os.environ["PHASE252_OTHER_USER"],
    "ERPSON_MQTT_OTHER_PASSWORD": os.environ["PHASE252_OTHER_PASS"],
    "ERPSON_MQTT_ACK_SECRET": os.environ["PHASE252_ACK_SECRET"],
    "MQTT_ACK_SECRET": os.environ["PHASE252_ACK_SECRET"],
    "AUTHORIZED_GATEWAYS": json.dumps({"phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a": "ephemeral"}, separators=(",", ":")),
    "MQTT_ACK_SECRETS": json.dumps({"phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a": os.environ["PHASE252_ACK_SECRET"]}, separators=(",", ":")),
    "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED": "true",
    "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR": str(Path(os.environ["RUNNER_TEMP"]) / "phase252-mqtt-control"),
}
path = Path(os.environ["PHASE252_ENV_FILE"])
path.write_text("".join(f"export {key}={shlex.quote(value)}\n" for key, value in env.items()), encoding="utf-8")
path.chmod(0o600)
PY

for _ in $(seq 1 60); do
  if openssl s_client -connect "localhost:$PORT" -CAfile "$WORK/ca.crt" \
      -verify_hostname localhost </dev/null >/dev/null 2>&1; then
    printf 'Runner-local TLS Mosquitto is ready; credentials and keys were written only to mode-0600 runner-temp files.\n'
    exit 0
  fi
  sleep 1
done
container_state="$(docker inspect --format '{{.State.Status}}' "$CONTAINER" 2>/dev/null || printf unknown)"
container_exit="$(docker inspect --format '{{.State.ExitCode}}' "$CONTAINER" 2>/dev/null || printf unknown)"
printf 'Runner-local MQTT broker failed TLS readiness (container_state=%s, exit_code=%s).\n' \
  "$container_state" "$container_exit" >&2
exit 1
