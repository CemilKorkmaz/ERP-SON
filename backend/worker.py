"""Optional standalone MQTT consumer entrypoint; production uses the API's shared DB pool."""
from __future__ import annotations

import json
import os


def main() -> None:
    app_env = os.getenv("APP_ENV", "local").lower()
    if app_env not in {"local", "demo", "test"}:
        raise RuntimeError("Standalone MQTT consumer is disabled in production; enable the API-embedded consumer to share its pool")
    # Delayed imports keep the API's default HTTP-only process independent of MQTT setup.
    from app.main import TelemetryIn, persist_batch_sync, persist_sync
    from app.mqtt_ingestion import MqttIngestionConsumer

    allowed_default = {"demo-tenant/demo-factory/demo-gateway": "local-demo-only"}
    secret_default = {"demo-tenant/demo-factory/demo-gateway": "local-demo-only-mqtt-ack-key-change-before-deployment"}
    allowed = json.loads(os.getenv("AUTHORIZED_GATEWAYS") or json.dumps(allowed_default))
    secrets = json.loads(os.getenv("MQTT_ACK_SECRETS") or json.dumps(secret_default))
    consumer = MqttIngestionConsumer(persist=persist_sync, persist_batch=persist_batch_sync,
        telemetry_model=TelemetryIn,
        allowed_gateways=allowed, ack_secrets=secrets,
        host=os.getenv("MQTT_HOST", "127.0.0.1"), port=int(os.getenv("MQTT_PORT", "1883")),
        username=os.getenv("MQTT_USERNAME"), password=os.getenv("MQTT_PASSWORD"),
        tls_ca_file=os.getenv("MQTT_TLS_CA"), tls_cert_file=os.getenv("MQTT_TLS_CERT"),
        tls_key_file=os.getenv("MQTT_TLS_KEY"), app_env=app_env)
    consumer.start()
    try:
        consumer._worker.join()
    except KeyboardInterrupt:
        consumer.close()


if __name__ == "__main__":
    main()
