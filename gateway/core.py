"""OPC UA polling plus durable SQLite store-and-forward delivery."""
from __future__ import annotations
import hashlib, hmac, json, os, sqlite3, time, uuid, threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx

class StoreAndForward:
    def __init__(self, path: str = "gateway.sqlite3"):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.RLock()
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS outbound (
            message_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT)""")
        self.db.commit()
    def enqueue(self, payload: dict[str, Any]) -> str:
        message_id = payload.get("message_id") or str(uuid.uuid4())
        payload["message_id"] = message_id
        with self.lock:
            self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at) VALUES(?,?,?)",
                            (message_id, json.dumps(payload, allow_nan=False), datetime.now(timezone.utc).isoformat()))
            self.db.commit()
        return message_id
    def pending(self, limit: int = 100) -> list[tuple[str, dict[str, Any]]]:
        with self.lock:
            rows = self.db.execute("SELECT message_id,payload FROM outbound ORDER BY created_at LIMIT ?", (limit,)).fetchall()
        return [(r[0], json.loads(r[1])) for r in rows]
    def acknowledged(self, message_id: str) -> None:
        with self.lock:
            self.db.execute("DELETE FROM outbound WHERE message_id=?", (message_id,)); self.db.commit()
    def failed(self, message_id: str, error: str) -> None:
        with self.lock:
            self.db.execute("UPDATE outbound SET attempts=attempts+1,last_error=? WHERE message_id=?", (error[:500], message_id)); self.db.commit()
    def count(self) -> int:
        with self.lock: return int(self.db.execute("SELECT count(*) FROM outbound").fetchone()[0])
    def contains(self, message_id: str) -> bool:
        with self.lock:
            return self.db.execute("SELECT 1 FROM outbound WHERE message_id=?", (message_id,)).fetchone() is not None
    def close(self):
        with self.lock: self.db.close()

def _ack_signature(secret: str, body: dict[str, Any]) -> str:
    fields = (body.get("tenant_id"), body.get("factory_id"), body.get("gateway_id"),
              body.get("message_id"), body.get("accepted"), body.get("duplicate"))
    canonical = "\n".join(str(value).lower() if isinstance(value, bool) else str(value or "") for value in fields)
    return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()

class MqttDelivery:
    """QoS 1 publisher; signed backend ACK after DB commit removes only pending rows."""
    def __init__(self, store: StoreAndForward, config: dict[str, Any]):
        import paho.mqtt.client as mqtt
        self.store, self.config = store, config
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=config.get("gateway_id", "factory-gateway"))
        if config.get("username"): self.client.username_pw_set(config["username"], config.get("password"))
        if config.get("tls_ca_file"): self.client.tls_set(ca_certs=config["tls_ca_file"])
        self.topic_prefix = config["topic_prefix"].rstrip("/")
        topic_parts = self.topic_prefix.split("/")
        if len(topic_parts) != 4 or topic_parts[0] != "v1":
            raise ValueError("topic_prefix must be v1/{tenant}/{factory}/{gateway}")
        self.ack_topic = self.topic_prefix + "/ingestion-ack"
        self.telemetry_topic = self.topic_prefix + "/telemetry"
        self.ack_secret = config.get("ack_secret") or os.getenv("MQTT_ACK_SECRET")
        if not self.ack_secret:
            if os.getenv("APP_ENV", "local").lower() not in {"local", "demo", "test"}:
                raise RuntimeError("MQTT_ACK_SECRET is required for production ACK verification")
            self.ack_secret = "local-demo-only-mqtt-ack-key-change-before-deployment"
        self.client.on_message = self._on_message
        self.client.connect(config.get("mqtt_host", "127.0.0.1"), int(config.get("mqtt_port", 1883)), 30)
        self.client.loop_start()
        self.client.subscribe(self.ack_topic, qos=1)
    def _on_message(self, _client, _userdata, message):
        try:
            if message.topic != self.ack_topic: return
            body = json.loads(message.payload)
            tenant, factory, gateway = self.topic_prefix.split("/")[1:]
            if (body.get("tenant_id"), body.get("factory_id"), body.get("gateway_id")) != (tenant, factory, gateway): return
            message_id = str(body.get("message_id") or "")
            if body.get("accepted") is not True or not message_id or not self.store.contains(message_id): return
            received = str(body.get("signature") or "")
            expected = _ack_signature(self.ack_secret, body)
            if not hmac.compare_digest(received, expected): return
            self.store.acknowledged(message_id)
        except (ValueError, KeyError, TypeError): pass
    def flush_once(self) -> int:
        sent = 0
        for message_id, payload in self.store.pending(100):
            try:
                info = self.client.publish(self.telemetry_topic, json.dumps(payload), qos=1)
                info.wait_for_publish(timeout=5)
                if info.is_published(): sent += 1
                else: self.store.failed(message_id, "MQTT broker did not confirm QoS 1 publish")
            except Exception as exc: self.store.failed(message_id, str(exc))
        return sent
    def close(self): self.client.loop_stop(); self.client.disconnect()

class HttpDelivery:
    """Local/demo transport. Deletes queue entries only after backend DB-commit ACK."""
    def __init__(self, store: StoreAndForward, api_url: str, token: str):
        self.store, self.api_url, self.token = store, api_url.rstrip("/"), token
    def flush_once(self) -> int:
        sent = 0
        with httpx.Client(timeout=4) as client:
            for message_id, payload in self.store.pending(100):
                try:
                    response = client.post(self.api_url + "/api/telemetry/ingest", json=payload,
                                           headers={"X-Gateway-Token": self.token})
                    response.raise_for_status()
                    body = response.json()
                    if body.get("accepted") and body.get("message_id") == message_id:
                        self.store.acknowledged(message_id); sent += 1
                    else: self.store.failed(message_id, "Missing application acknowledgement")
                except Exception as exc: self.store.failed(message_id, str(exc))
        return sent

async def poll_opcua(config: dict[str, Any], store: StoreAndForward) -> None:
    """Read configured nodes and retry endpoint connections without dropping queued data."""
    import asyncio
    from asyncua import Client
    endpoint = config["endpoint"]
    tenant_id, factory_id, gateway_id = config["tenant_id"], config["factory_id"], config["gateway_id"]
    interval = float(config.get("poll_interval_seconds", 2))
    while True:
        try:
            async with Client(url=endpoint, timeout=float(config.get("timeout_seconds", 5))) as client:
                while True:
                    for machine in config["machines"]:
                        values, source_ts, quality = {}, None, "GOOD"
                        for tag in machine["tags"]:
                            try:
                                dv = await client.get_node(tag["node_id"]).read_data_value()
                                values[tag["name"]] = dv.Value.Value
                                if dv.SourceTimestamp:
                                    stamp = dv.SourceTimestamp.astimezone(timezone.utc)
                                    source_ts = max(source_ts, stamp) if source_ts else stamp
                                if not dv.StatusCode.is_good(): quality = "UNCERTAIN"
                            except Exception:
                                quality = "BAD"
                        if values:
                            if values.get("sensor_quality") == "BAD": quality = "BAD"
                            elif values.get("sensor_quality") == "UNCERTAIN" and quality == "GOOD": quality = "UNCERTAIN"
                            store.enqueue({"schema_version": 1, "message_id": str(uuid.uuid4()),
                                "tenant_id": tenant_id, "factory_id": factory_id, "gateway_id": gateway_id,
                                "machine_id": machine["machine_id"], "timestamp": (source_ts or datetime.now(timezone.utc)).isoformat(),
                                "gateway_received_at": datetime.now(timezone.utc).isoformat(),
                                "source": "simulation" if config.get("source") == "simulation" else "opcua",
                                "values": values, "quality": quality})
                    await asyncio.sleep(interval)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"OPC UA unavailable ({endpoint}): {exc}; retrying")
            await asyncio.sleep(float(config.get("reconnect_delay_seconds", 5)))


def run_http_gateway(config_path: str) -> None:
    import asyncio
    config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    transport = config.get("transport", "mqtt")
    token = None
    if transport != "mqtt":
        token = os.getenv("GATEWAY_TOKEN")
        if not token:
            if os.getenv("APP_ENV", "local").lower() not in {"local", "demo", "test"}:
                raise RuntimeError("GATEWAY_TOKEN is required outside local/demo/test mode")
            token = "demo-gateway-token"
    store = StoreAndForward(config.get("sqlite_path", "gateway-data/gateway.sqlite3"))
    if transport == "mqtt":
        delivery = MqttDelivery(store, config)
    else:
        delivery = HttpDelivery(store, config["backend_url"], token)
    async def run():
        # Poll and drain independently so a cloud outage never stops PLC sampling.
        polling = asyncio.create_task(poll_opcua(config, store))
        try:
            while True:
                await asyncio.to_thread(delivery.flush_once)
                await asyncio.sleep(1)
        finally:
            polling.cancel()
            if hasattr(delivery, "close"): delivery.close()
            store.close()
    asyncio.run(run())

if __name__ == "__main__":
    import argparse
    p=argparse.ArgumentParser(description="OPC UA Factory Gateway (read-only)")
    p.add_argument("--config", default="gateway/config.json"); args=p.parse_args()
    run_http_gateway(args.config)
