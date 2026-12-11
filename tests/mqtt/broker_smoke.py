"""Fast, credential-free-logging smoke probe for the disposable CI MQTT listener."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from backend.app.mqtt_ingestion import MqttIngestionConsumer


class _NoopTelemetry:
    @classmethod
    def model_validate(cls, payload):
        return payload


def main() -> int:
    identity = "phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a"
    consumer = MqttIngestionConsumer(
        persist=lambda _payload: True,
        telemetry_model=_NoopTelemetry,
        allowed_gateways={identity: "gw-demo"},
        ack_secrets={identity: os.environ["ERPSON_MQTT_ACK_SECRET"]},
        host=os.environ["MQTT_HOST"], port=int(os.environ["MQTT_PORT"]),
        username=os.environ["ERPSON_MQTT_CONSUMER_USERNAME"],
        password=os.environ["ERPSON_MQTT_CONSUMER_PASSWORD"],
        tls_ca_file=os.environ["MQTT_TLS_CA"], app_env="cloud_test",
    )
    consumer.start()
    try:
        if not consumer.connected.wait(10):
            details = {
                "network_error": consumer.network.last_error_category,
                "connect_reason": consumer._connect_reason_code,
                "subscribe_reasons": consumer._subscribe_reason_codes,
                "subscribe_error": consumer._subscribe_error_category,
                "metrics": consumer.metrics,
            }
            print("::error title=MQTT broker smoke::" + repr(details))
            print("MQTT broker smoke failed: " + repr(details), file=sys.stderr)
            return 1
        print("MQTT TLS/authentication/exact-topic SUBACK smoke passed")
        return 0
    finally:
        consumer.close(drain_timeout=2)


if __name__ == "__main__":
    raise SystemExit(main())
