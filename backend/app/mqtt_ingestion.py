"""Bounded MQTT ingestion consumer. Calls the canonical DB ingestion service before ACKing."""
from __future__ import annotations

import json
import os
import queue
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from mqtt_protocol import (make_application_ack, parse_topic, topic_for,
                           validate_telemetry_envelope)
from mqtt_runtime import ReconnectingMqttLoop, configure_client

MAX_TELEMETRY_BYTES = 128 * 1024


@dataclass(frozen=True)
class _WorkItem:
    identity: tuple[str, str, str]
    batch_id: str
    message_id: str
    payload: Any


class MqttIngestionConsumer:
    """One bounded subscriber sharing the API process's existing SQLAlchemy engine/pool."""
    def __init__(self, *, persist: Callable[[Any], bool], telemetry_model: Any,
                 allowed_gateways: dict[str, Any], ack_secrets: dict[str, str],
                 host: str, port: int, username: str | None, password: str | None,
                 tls_ca_file: str | None, app_env: str, tls_cert_file: str | None = None,
                 tls_key_file: str | None = None, queue_size: int = 32,
                 max_inflight: int = 16, worker_count: int = 2,
                 session_expiry_seconds: int = 3600,
                 on_committed: Callable[[Any, bool], None] | None = None,
                 before_persist: Callable[[str, str], None] | None = None,
                 before_ack_publish: Callable[[str], None] | None = None,
                 persist_batch: Callable[[list[Any]], list[dict[str, Any]]] | None = None,
                 batch_size: int = 32):
        import paho.mqtt.client as mqtt
        if not 1 <= queue_size <= 128:
            raise ValueError("MQTT ingestion queue must be bounded to 1..128 messages")
        if (isinstance(worker_count, bool) or not isinstance(worker_count, int)
                or not 1 <= worker_count <= 2):
            raise ValueError("MQTT ingestion worker count must fit the reserved API pool budget (1..2)")
        if not isinstance(allowed_gateways, dict) or not allowed_gateways:
            raise RuntimeError("MQTT ingestion requires an explicit Gateway allowlist")
        if not isinstance(ack_secrets, dict) or set(allowed_gateways) - set(ack_secrets):
            raise RuntimeError("Every authorized MQTT Gateway requires its own application ACK secret")
        if any(not isinstance(secret, str) or len(secret) < 32 for secret in ack_secrets.values()):
            raise RuntimeError("MQTT application ACK secrets must be at least 32 characters")
        if not 1 <= batch_size <= 50:
            raise ValueError("MQTT ingestion batch size must be bounded to 1..50 messages")
        self.persist, self.persist_batch, self.batch_size = persist, persist_batch, batch_size
        self.telemetry_model = telemetry_model
        self.allowed_gateways = allowed_gateways
        self.telemetry_topics = []
        for identity_key in sorted(allowed_gateways):
            parts = identity_key.split("/") if isinstance(identity_key, str) else []
            if len(parts) != 3:
                raise RuntimeError("MQTT allowlist keys must be tenant/factory/Gateway identities")
            self.telemetry_topics.append(topic_for(*parts, "telemetry"))
        self.ack_secrets = ack_secrets
        self.on_committed = on_committed
        self.before_persist = before_persist
        self.before_ack_publish = before_ack_publish
        self._queue: queue.Queue[_WorkItem | None] = queue.Queue(maxsize=queue_size)
        self.connected = threading.Event()
        self._connect_reason_code: int | None = None
        self._subscribe_reason_codes: tuple[int, ...] = ()
        self._subscribe_error_category: str | None = None
        self._accepting = threading.Event(); self._accepting.set()
        self._stopping = threading.Event()
        self._drain_after_stop = False
        self.metrics = {"received": 0, "accepted": 0, "duplicates": 0, "rejected": 0,
                        "queue_full": 0, "ack_published": 0, "ack_publish_error": 0,
                        "connect_rejected": 0, "subscribe_rejected": 0,
                        "worker_count": worker_count}
        self._metrics_lock = threading.Lock()
        self._workers = [threading.Thread(target=self._consume,
            name=f"mqtt-ingestion-db-worker-{index + 1}", daemon=True)
            for index in range(worker_count)]
        for worker in self._workers:
            worker.start()
        client_id = f"erp-ingest-{os.getpid()}"
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5)
        configure_client(self.client, app_env=app_env, username=username, password=password,
            tls_ca_file=tls_ca_file, tls_cert_file=tls_cert_file, tls_key_file=tls_key_file,
            max_inflight=max_inflight, max_queued=max(32, max_inflight))
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.network = ReconnectingMqttLoop(self.client, host, port,
            session_expiry_seconds=session_expiry_seconds)

    def _increment_metric(self, name: str, amount: int = 1) -> None:
        with self._metrics_lock:
            self.metrics[name] += amount

    @staticmethod
    def _identity_key(identity: tuple[str, str, str]) -> str:
        return "/".join(identity)

    def start(self) -> None:
        self.network.start()

    def _on_connect(self, client, _userdata, _flags, reason_code, _properties):
        self.connected.clear()
        reason_value = int(getattr(reason_code, "value", reason_code))
        self._connect_reason_code = reason_value
        if reason_value != 0:
            self._increment_metric("connect_rejected")
        if reason_value == 0:
            subscriptions = [(topic, 1) for topic in self.telemetry_topics]
            try:
                result, mid = client.subscribe(subscriptions)
                if result == 0: self._subscribe_mid = mid
                else: self._subscribe_error_category = "subscribe_enqueue_rejected"
            except Exception as exc:
                self._subscribe_error_category = type(exc).__name__[:64]

    def _on_subscribe(self, _client, _userdata, mid, reason_codes, _properties):
        if mid != getattr(self, "_subscribe_mid", None): return
        self._subscribe_reason_codes = tuple(int(getattr(code, "value", code)) for code in (reason_codes or ()))
        if self._subscribe_reason_codes and all(code < 0x80 for code in self._subscribe_reason_codes):
            self.connected.set()
        else:
            self._increment_metric("subscribe_rejected")

    def _on_disconnect(self, _client, _userdata, _disconnect_flags, _reason_code, _properties):
        self.connected.clear()

    def _on_message(self, _client, _userdata, message):
        from mqtt_protocol import parse_topic
        try:
            if (not self._accepting.is_set() or message.retain or message.qos != 1
                    or len(message.payload) > MAX_TELEMETRY_BYTES):
                self._increment_metric("rejected")
                return
            identity = parse_topic(message.topic, "telemetry")
            identity_key = self._identity_key(identity)
            if identity_key not in self.allowed_gateways:
                self._increment_metric("rejected")
                return
            envelope = json.loads(message.payload)
            batch_id, message_id, raw_payload = validate_telemetry_envelope(envelope)
            if (raw_payload.get("tenant_id"), raw_payload.get("factory_id"), raw_payload.get("gateway_id")) != identity:
                self._increment_metric("rejected")
                return
            payload = self.telemetry_model.model_validate(raw_payload)
            item = _WorkItem(identity, batch_id, message_id, payload)
            self._queue.put_nowait(item)
            self._increment_metric("received")
        except (ValueError, TypeError, KeyError, json.JSONDecodeError):
            self._increment_metric("rejected")
        except queue.Full:
            # Paho's QoS 1 receipt is only broker transport evidence; no application ACK is emitted.
            # The Gateway retains and retries the stable SQLite message ID.
            self._increment_metric("queue_full")

    def _consume(self) -> None:
        while not self._stopping.is_set() or (self._drain_after_stop and not self._queue.empty()):
            try:
                first = self._queue.get(timeout=.2)
            except queue.Empty:
                continue
            items = [first]
            if self.persist_batch:
                collect_until = time.monotonic() + .01
                while len(items) < self.batch_size:
                    remaining = collect_until - time.monotonic()
                    if remaining <= 0:
                        break
                    try:
                        items.append(self._queue.get(timeout=remaining))
                    except queue.Empty:
                        break
            outcomes: list[dict[str, Any] | None] = [None] * len(items)
            try:
                for item in items:
                    if self.before_persist:
                        self.before_persist(item.message_id, item.batch_id)
            except Exception:
                # A failed hook is never acknowledged; SQLite keeps the stable IDs for retry.
                self._increment_metric("rejected", len(items))
            else:
                if self.persist_batch:
                    grouped: dict[tuple[str, str, str], list[int]] = {}
                    for index, item in enumerate(items):
                        grouped.setdefault(item.identity, []).append(index)
                    for indexes in grouped.values():
                        try:
                            result = self.persist_batch([items[index].payload for index in indexes])
                            if not isinstance(result, list) or len(result) != len(indexes):
                                raise RuntimeError("MQTT batch persistence returned an invalid outcome set")
                            for index, outcome in zip(indexes, result):
                                outcomes[index] = outcome
                        except Exception:
                            # Keep independent Gateway scopes moving; failed groups remain retryable.
                            self._increment_metric("rejected", len(indexes))
                else:
                    for index, item in enumerate(items):
                        try:
                            created = self.persist(item.payload)
                            outcomes[index] = {"accepted": True, "duplicate": not created}
                        except Exception:
                            self._increment_metric("rejected")
            try:
                for item, outcome in zip(items, outcomes):
                    if outcome is None:
                        continue
                    if not outcome.get("accepted"):
                        self._increment_metric("rejected")
                        continue
                    duplicate = bool(outcome.get("duplicate"))
                    try:
                        # persist_batch returns only after its shared transaction commits.
                        if self.on_committed and not duplicate:
                            self.on_committed(item.payload, True)
                        if self.before_ack_publish:
                            self.before_ack_publish(item.message_id)
                        key = self._identity_key(item.identity)
                        ack = make_application_ack(secret=self.ack_secrets[key], identity=item.identity,
                            message_id=item.message_id, batch_id=item.batch_id, duplicate=duplicate)
                        topic = topic_for(*item.identity, "ingestion-ack")
                        info = self.client.publish(topic, json.dumps(ack, separators=(",", ":"), allow_nan=False),
                                                   qos=1, retain=False)
                        if info.rc == 0:
                            self._increment_metric("ack_published")
                        else:
                            self._increment_metric("ack_publish_error")
                        self._increment_metric("accepted")
                        if duplicate: self._increment_metric("duplicates")
                    except Exception:
                        # Do not log payloads, message IDs, topics, secrets, SQL, or exception text.
                        self._increment_metric("rejected")
            finally:
                for _item in items:
                    self._queue.task_done()

    def close(self, drain_timeout: float = 5.0) -> None:
        self._accepting.clear()
        # Wait for in-progress DB work for a bounded interval. Missing app ACKs are retried from SQLite.
        if any(worker.is_alive() for worker in self._workers):
            join_thread = threading.Thread(target=self._queue.join, daemon=True)
            join_thread.start(); join_thread.join(max(0.0, min(drain_timeout, 30.0)))
            drained = not join_thread.is_alive()
            self._drain_after_stop = drained
            self._stopping.set()
            if not drained:
                # Bound shutdown; discard uncommitted in-memory work so its sender retries from SQLite.
                while True:
                    try: self._queue.get_nowait()
                    except queue.Empty: break
                    else: self._queue.task_done()
            for worker in self._workers:
                worker.join(timeout=max(.1, min(drain_timeout, 5.0)))
        self.network.close(timeout=3)
