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
        # Additive-only migration: retain all existing rows and IDs in the historic outbound queue.
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(outbound)")}
        for name, ddl in (("retry_after", "REAL NOT NULL DEFAULT 0"), ("lane", "TEXT NOT NULL DEFAULT 'history'"),
                          ("last_attempt_at", "REAL")):
            if name not in columns: self.db.execute(f"ALTER TABLE outbound ADD COLUMN {name} {ddl}")
        self.db.execute("""CREATE TABLE IF NOT EXISTS error_queue (
            message_id TEXT PRIMARY KEY, payload TEXT NOT NULL, created_at TEXT NOT NULL,
            moved_at TEXT NOT NULL, attempts INTEGER NOT NULL, last_error TEXT NOT NULL)""")
        self.db.commit()
    def enqueue(self, payload: dict[str, Any]) -> str:
        message_id = payload.get("message_id") or str(uuid.uuid4())
        payload["message_id"] = message_id
        with self.lock:
            try: sample_time = datetime.fromisoformat(str(payload.get("timestamp", "")).replace("Z", "+00:00"))
            except ValueError: sample_time = datetime.now(timezone.utc)
            age = (datetime.now(timezone.utc) - (sample_time if sample_time.tzinfo else sample_time.replace(tzinfo=timezone.utc))).total_seconds()
            lane = "history" if age > 60 else "live"
            self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at,lane) VALUES(?,?,?,?)",
                            (message_id, json.dumps(payload, allow_nan=False), datetime.now(timezone.utc).isoformat(), lane))
            self.db.commit()
        return message_id
    def pending(self, limit: int = 100) -> list[tuple[str, dict[str, Any]]]:
        with self.lock:
            rows = self.db.execute("SELECT message_id,payload FROM outbound WHERE retry_after<=? ORDER BY CASE lane WHEN 'live' THEN 0 ELSE 1 END, created_at LIMIT ?", (time.time(), limit)).fetchall()
        return [(r[0], json.loads(r[1])) for r in rows]
    def pending_lanes(self, limit: int = 100) -> list[list[tuple[str, dict[str, Any]]]]:
        """Alternating bounded live/history slices prevent a live backlog from starving old rows."""
        with self.lock:
            live = self.db.execute("SELECT message_id,payload FROM outbound WHERE lane='live' AND retry_after<=? ORDER BY created_at LIMIT ?", (time.time(), max(1, limit // 2))).fetchall()
            history = self.db.execute("SELECT message_id,payload FROM outbound WHERE lane='history' AND retry_after<=? ORDER BY created_at LIMIT ?", (time.time(), max(1, limit // 2))).fetchall()
        convert = lambda rows: [(r[0], json.loads(r[1])) for r in rows]
        return [convert(live), convert(history)]
    def pending_fair(self, limit: int = 100) -> list[tuple[str, dict[str, Any]]]:
        live, history = self.pending_lanes(limit * 2)
        result = []
        for i in range(max(len(live), len(history))):
            if i < len(live): result.append(live[i])
            if i < len(history): result.append(history[i])
        return result[:limit]
    def failed(self, message_id: str, error: str, permanent: bool = False, max_attempts: int = 20) -> None:
        with self.lock:
            row = self.db.execute("SELECT payload,created_at,attempts FROM outbound WHERE message_id=?", (message_id,)).fetchone()
            if not row: return
            attempts = row[2] + 1
            if permanent or attempts >= max_attempts:
                self.db.execute("INSERT OR REPLACE INTO error_queue(message_id,payload,created_at,moved_at,attempts,last_error) VALUES(?,?,?,?,?,?)",
                    (message_id,row[0],row[1],datetime.now(timezone.utc).isoformat(),attempts,error[:500]))
                self.db.execute("DELETE FROM outbound WHERE message_id=?", (message_id,))
            else:
                jittered = 0.5 * (2 ** min(attempts, 9)) * (0.8 + (uuid.uuid4().int % 4000) / 10000)
                delay = min(300.0, jittered)
                self.db.execute("UPDATE outbound SET attempts=?,last_error=?,retry_after=?,last_attempt_at=? WHERE message_id=?",
                    (attempts,error[:500],time.time()+delay,time.time(),message_id))
            self.db.commit()
    def requeue_errors(self, limit: int = 100) -> int:
        with self.lock:
            rows=self.db.execute("SELECT message_id,payload,created_at FROM error_queue ORDER BY moved_at LIMIT ?",(limit,)).fetchall()
            for mid,payload,created in rows:
                self.db.execute("INSERT OR IGNORE INTO outbound(message_id,payload,created_at,lane) VALUES(?,?,?,'history')",(mid,payload,created))
                self.db.execute("DELETE FROM error_queue WHERE message_id=?",(mid,))
            self.db.commit()
            return len(rows)
    def metrics(self) -> dict[str, int]:
        with self.lock:
            return {"pending": int(self.db.execute("SELECT count(*) FROM outbound").fetchone()[0]),
                    "live_pending": int(self.db.execute("SELECT count(*) FROM outbound WHERE lane='live'").fetchone()[0]),
                    "history_pending": int(self.db.execute("SELECT count(*) FROM outbound WHERE lane='history'").fetchone()[0]),
                    "error_queue": int(self.db.execute("SELECT count(*) FROM error_queue").fetchone()[0])}
    def acknowledged(self, message_id: str) -> None:
        with self.lock:
            self.db.execute("DELETE FROM outbound WHERE message_id=?", (message_id,)); self.db.commit()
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
        for message_id, payload in self.store.pending_fair(100):
            try:
                info = self.client.publish(self.telemetry_topic, json.dumps(payload), qos=1)
                info.wait_for_publish(timeout=5)
                if info.is_published(): sent += 1
                else: self.store.failed(message_id, "MQTT broker did not confirm QoS 1 publish")
            except Exception as exc: self.store.failed(message_id, str(exc))
        return sent
    def close(self): self.client.loop_stop(); self.client.disconnect()

class HttpDelivery:
    """Batched HTTP transfer; only per-message post-commit ACKs remove durable queue rows."""
    def __init__(self, store: StoreAndForward, api_url: str, token: str, timeout: float = 8,
                 batch_size: int = 100, max_concurrency: int = 2, identity: dict[str, str] | None = None):
        self.store, self.api_url, self.token = store, api_url.rstrip("/"), token
        self.timeout, self.batch_size, self.max_concurrency = timeout, max(1, min(500, batch_size)), max(1, min(8, max_concurrency))
        self.identity = identity or {}
    def heartbeat(self, metrics: dict[str, int]) -> bool:
        if not all(self.identity.get(key) for key in ("tenant_id", "factory_id", "gateway_id")): return False
        body = {**self.identity, "pending_count": metrics.get("pending", 0),
                "live_pending": metrics.get("live_pending", 0), "history_pending": metrics.get("history_pending", 0),
                "error_queue": metrics.get("error_queue", 0)}
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(self.api_url + "/api/gateway/heartbeat", json=body,
                    headers={"X-Gateway-Token": self.token})
            response.raise_for_status()
            return bool(response.json().get("accepted"))
        except Exception as exc:
            print(f"Gateway heartbeat failed ({type(exc).__name__})")
            return False
    def _send_batch(self, batch: list[tuple[str, dict[str, Any]]]) -> int:
        try:
            with httpx.Client(timeout=self.timeout) as client:
                response = client.post(self.api_url + "/api/telemetry/ingest/batch",
                    json={"messages": [payload for _, payload in batch]}, headers={"X-Gateway-Token": self.token})
            response.raise_for_status()
            outcomes = {str(item.get("message_id")): item for item in response.json().get("results", [])}
            sent = 0
            for mid, _ in batch:
                result = outcomes.get(mid)
                if result and result.get("accepted") is True:
                    self.store.acknowledged(mid); sent += 1
                elif result and result.get("status") == "rejected":
                    self.store.failed(mid, str(result.get("error", "Permanent backend rejection")), permanent=True)
                else:
                    self.store.failed(mid, str((result or {}).get("error", "Missing per-message ACK")))
            return sent
        except httpx.HTTPStatusError as exc:
            permanent = 400 <= exc.response.status_code < 500 and exc.response.status_code not in (408, 429)
            for mid, _ in batch: self.store.failed(mid, f"HTTP {exc.response.status_code}", permanent=permanent)
            return 0
        except Exception as exc:
            # Persist only exception class; request exceptions can contain URLs or credentials.
            for mid, _ in batch: self.store.failed(mid, type(exc).__name__)
            return 0
    def flush_once(self) -> int:
        from concurrent.futures import ThreadPoolExecutor
        lanes = self.store.pending_lanes(self.batch_size * self.max_concurrency)
        batches = []
        # Round-robin slices enforce service for historical backlog while preserving live latency.
        for pair in zip(*[iter(lanes)] * 2):
            for lane in pair:
                for start in range(0, len(lane), self.batch_size): batches.append(lane[start:start + self.batch_size])
        # Include rows if one lane had no counterpart.
        for lane in lanes:
            for start in range(0, len(lane), self.batch_size):
                candidate = lane[start:start + self.batch_size]
                if candidate and candidate not in batches: batches.append(candidate)
        batches = batches[:self.max_concurrency]
        if not batches: return 0
        with ThreadPoolExecutor(max_workers=self.max_concurrency) as pool:
            return sum(pool.map(self._send_batch, batches))

async def poll_opcua(config: dict[str, Any], store: StoreAndForward) -> None:
    """Read configured nodes and retry endpoint connections without dropping queued data."""
    import asyncio
    from asyncua import Client
    endpoint = config["endpoint"]
    tenant_id, factory_id, gateway_id = config["tenant_id"], config["factory_id"], config["gateway_id"]
    interval = float(config.get("poll_interval_seconds", 2))
    reconnect_attempt = 0
    while True:
        try:
            async with Client(url=endpoint, timeout=float(config.get("timeout_seconds", 5))) as client:
                reconnect_attempt = 0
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
            reconnect_attempt += 1
            base = float(config.get("reconnect_delay_seconds", 1))
            delay = min(float(config.get("reconnect_max_seconds", 60)), base * (2 ** min(reconnect_attempt - 1, 8)))
            jittered = min(float(config.get("reconnect_max_seconds", 60)), delay * (0.8 + (uuid.uuid4().int % 4000) / 10000))
            print(f"OPC UA unavailable ({type(exc).__name__}); retry in {jittered:.1f}s")
            await asyncio.sleep(jittered)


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
        delivery = HttpDelivery(store, config["backend_url"], token,
            timeout=float(config.get("http_timeout_seconds", 8)),
            batch_size=int(config.get("batch_size", 100)),
            max_concurrency=int(config.get("max_concurrency", 2)),
            identity={key: str(config[key]) for key in ("tenant_id", "factory_id", "gateway_id")})
    async def run():
        # Poll and drain independently so a cloud outage never stops PLC sampling.
        polling = asyncio.create_task(poll_opcua(config, store))
        try:
            last_report = 0.0
            last_heartbeat = 0.0
            while True:
                # Keep polling independent; delivery and heartbeat failures never block OPC UA sampling.
                await asyncio.to_thread(delivery.flush_once)
                now = time.monotonic()
                if transport != "mqtt" and now - last_heartbeat >= float(config.get("heartbeat_interval_seconds", 30)):
                    await asyncio.to_thread(delivery.heartbeat, store.metrics())
                    last_heartbeat = now
                if now - last_report >= 30:
                    print(f"Gateway health transport={transport} queue={store.metrics()}")
                    last_report = now
                await asyncio.sleep(float(config.get("flush_interval_seconds", 1)))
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
