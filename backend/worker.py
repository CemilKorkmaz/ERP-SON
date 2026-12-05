"""MQTT ingestion worker. ACK is published only after the database commit succeeds."""
import asyncio, json, os
import paho.mqtt.client as mqtt
from app.main import TelemetryIn, ingest

BROKER = os.getenv("MQTT_HOST", "127.0.0.1")
PORT = int(os.getenv("MQTT_PORT", "1883"))
# Local-demo allowlist. Production deployments should derive this from the gateway registry
# and enforce matching topic ACLs on the broker; no wildcard tenant authorization is used.
try:
    ALLOWED = json.loads(os.getenv("AUTHORIZED_GATEWAYS", '{"demo-tenant/demo-factory/demo-gateway":"demo-gateway-token"}'))
except json.JSONDecodeError as exc:
    raise RuntimeError("AUTHORIZED_GATEWAYS must be JSON object") from exc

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
        result = asyncio.run(ingest(payload))
        # Idempotent duplicates also get ACK: durable row already exists.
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
