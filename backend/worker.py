"""MQTT ingestion worker. ACK is published only after the database commit succeeds."""
import hashlib, hmac, json, os
import paho.mqtt.client as mqtt
from app.main import TelemetryIn, persist_sync

BROKER = os.getenv("MQTT_HOST", "127.0.0.1")
PORT = int(os.getenv("MQTT_PORT", "1883"))
# Local-demo allowlist. Production deployments should derive this from the gateway registry
# and enforce matching topic ACLs on the broker; no wildcard tenant authorization is used.
APP_ENV = os.getenv("APP_ENV", "local").lower()
try:
    _default_allowlist = '{"demo-tenant/demo-factory/demo-gateway":"demo-gateway-token"}' if APP_ENV in {"local", "demo", "test"} else "{}"
    ALLOWED = json.loads(os.getenv("AUTHORIZED_GATEWAYS") or _default_allowlist)
except json.JSONDecodeError as exc:
    raise RuntimeError("AUTHORIZED_GATEWAYS must be JSON object") from exc
_DEFAULT_ACK_SECRET = "local-demo-only-mqtt-ack-key-change-before-deployment"
try:
    _default_ack_secrets = json.dumps({"demo-tenant/demo-factory/demo-gateway": _DEFAULT_ACK_SECRET}) if APP_ENV in {"local", "demo", "test"} else "{}"
    ACK_SECRETS = json.loads(os.getenv("MQTT_ACK_SECRETS") or _default_ack_secrets)
except json.JSONDecodeError as exc:
    raise RuntimeError("MQTT_ACK_SECRETS must be a JSON object keyed by tenant/factory/gateway") from exc
if APP_ENV not in {"local", "demo", "test"}:
    if not all(os.getenv(key) for key in ("MQTT_USERNAME", "MQTT_PASSWORD", "MQTT_TLS_CA")):
        raise RuntimeError("Production MQTT requires broker credentials and TLS CA; refusing anonymous ingestion")
    if not ALLOWED or not set(ALLOWED).issubset(ACK_SECRETS):
        raise RuntimeError("Production MQTT requires allowlisted gateways and a per-gateway ACK secret")
if any(not isinstance(secret, str) or len(secret) < 32 for secret in ACK_SECRETS.values()):
    raise RuntimeError("MQTT ACK secrets must be at least 32 characters")

def ack_signature(secret, body):
    fields=(body.get("tenant_id"),body.get("factory_id"),body.get("gateway_id"),
            body.get("message_id"),body.get("accepted"),body.get("duplicate"))
    canonical="\n".join(str(value).lower() if isinstance(value,bool) else str(value or "") for value in fields)
    return hmac.new(secret.encode(),canonical.encode(),hashlib.sha256).hexdigest()

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="erp-ingestion-worker")
if os.getenv("MQTT_USERNAME"): client.username_pw_set(os.environ["MQTT_USERNAME"], os.getenv("MQTT_PASSWORD"))
if os.getenv("MQTT_TLS_CA"): client.tls_set(ca_certs=os.environ["MQTT_TLS_CA"])

def on_connect(client, _userdata, _flags, reason_code, _properties):
    if reason_code == 0: client.subscribe("v1/+/+/+/telemetry", qos=1)
    else: print(f"MQTT connection rejected: {reason_code}")

def on_message(client, _userdata, message):
    try:
        parts = message.topic.split("/")
        if len(parts) != 5 or parts[0] != "v1" or parts[4] != "telemetry": return
        _version, tenant_id, factory_id, gateway_id, _kind = parts
        if f"{tenant_id}/{factory_id}/{gateway_id}" not in ALLOWED: return
        raw = json.loads(message.payload)
        if (raw.get("tenant_id"), raw.get("factory_id"), raw.get("gateway_id")) != (tenant_id, factory_id, gateway_id): return
        payload = TelemetryIn.model_validate(raw)
        created = persist_sync(payload)
        # Idempotent duplicates also get a signed ACK: the durable row already exists.
        identity=f"{tenant_id}/{factory_id}/{gateway_id}"
        secret=ACK_SECRETS.get(identity)
        if not secret: return
        result = {"accepted": True, "duplicate": not created, "message_id": str(payload.message_id),
                 "tenant_id":tenant_id,"factory_id":factory_id,"gateway_id":gateway_id}
        result["signature"]=ack_signature(secret,result)
        ack_topic = f"v1/{tenant_id}/{factory_id}/{gateway_id}/ingestion-ack"
        client.publish(ack_topic, json.dumps(result), qos=1)
    except Exception as exc:
        print(f"Rejected MQTT telemetry ({message.topic}): {exc}")

client.on_connect = on_connect
client.on_message = on_message
if __name__ == "__main__":
    client.connect(BROKER, PORT, 30)
    print(f"Ingestion worker connected to {BROKER}:{PORT}")
    client.loop_forever()
