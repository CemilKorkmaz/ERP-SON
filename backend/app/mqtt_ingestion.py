"""Bounded MQTT ingestion consumer. Calls the canonical DB ingestion service before ACKing."""
from __future__ import annotations

import hashlib
import json
import os
import queue
import re
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable

from mqtt_protocol import (make_application_ack, parse_topic, topic_for,
                           validate_telemetry_envelope)
from mqtt_runtime import ReconnectingMqttLoop, configure_client

MAX_TELEMETRY_BYTES = 128 * 1024
SYNTHETIC_ACK_STAGE_TRACE_LIMIT = 128
SYNTHETIC_ACK_STAGE_EVENTS_PER_ID = 12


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
                 persist_metrics_context: Callable[[], Any] | None = None,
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
        self.persist_metrics_context = persist_metrics_context
        self._persistence_timings: list[dict[str, float | None]] = []
        self._worker_activity = {"batches_started": 0, "batches_completed": 0,
            "active_workers": 0, "last_batch_started_monotonic": None,
            "last_batch_completed_monotonic": None}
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
                        "worker_count": worker_count, "worker_active": 0,
                        "worker_batches_started": 0, "worker_batches_completed": 0,
                        "persist_batch_count": 0, "persist_message_count": 0,
                        "persist_failure_count": 0}
        self._metrics_lock = threading.Lock()
        self._synthetic_ack_stage_trace_enabled = (
            app_env == "cloud_test" and
            os.getenv("ERPSON_MQTT_SYNTHETIC_ACK_TRACE_ENABLED", "0") == "1")
        self._synthetic_ack_stage_trace: dict[str, list[dict[str, Any]]] = {}
        self._synthetic_ack_stage_trace_order: list[str] = []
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

    def _record_synthetic_ack_stage(self, item: _WorkItem, event: str, *,
                                    monotonic_ns: int | None = None,
                                    sampled_unix_seconds: float | None = None,
                                    duration_ms: float | None = None,
                                    paho_return_code: int | None = None,
                                    exception: BaseException | None = None) -> None:
        allowed_events = {"consumer_database_commit_returned", "consumer_duplicate_confirmed",
            "consumer_ack_publish_called", "consumer_ack_publish_returned",
            "consumer_ack_publish_exception"}
        payload = item.payload
        payload_source = (payload.get("source") if isinstance(payload, dict)
            else getattr(payload, "source", None))
        payload_message_id = (payload.get("message_id") if isinstance(payload, dict)
            else getattr(payload, "message_id", None))
        if (not isinstance(payload_message_id, str) and payload_message_id is not None):
            payload_message_id = str(payload_message_id)
        if (not self._synthetic_ack_stage_trace_enabled or event not in allowed_events
                or payload_source != "simulation" or payload_message_id != item.message_id):
            return
        try:
            if str(uuid.UUID(item.message_id)) != item.message_id:
                return
        except (ValueError, TypeError, AttributeError):
            return
        fingerprint = hashlib.sha256(item.message_id.encode("utf-8")).hexdigest()
        event_record: dict[str, Any] = {
            "event": event,
            "monotonic_ns": monotonic_ns if type(monotonic_ns) is int and monotonic_ns >= 0 else time.monotonic_ns(),
            "sampled_unix_seconds": (sampled_unix_seconds if isinstance(sampled_unix_seconds, (int, float))
                and not isinstance(sampled_unix_seconds, bool) and sampled_unix_seconds >= 0 else time.time()),
        }
        if isinstance(duration_ms, (int, float)) and not isinstance(duration_ms, bool) \
                and 0 <= duration_ms < 3_600_000:
            event_record["duration_ms"] = round(float(duration_ms), 3)
        if type(paho_return_code) is int and -255 <= paho_return_code <= 255:
            event_record["paho_return_code"] = paho_return_code
        if exception is not None:
            name = type(exception).__name__
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", name):
                event_record["exception_class"] = name
        with self._metrics_lock:
            events = self._synthetic_ack_stage_trace.get(fingerprint)
            if events is None:
                if len(self._synthetic_ack_stage_trace) >= SYNTHETIC_ACK_STAGE_TRACE_LIMIT:
                    return
                events = []
                self._synthetic_ack_stage_trace[fingerprint] = events
                self._synthetic_ack_stage_trace_order.append(fingerprint)
            if len(events) < SYNTHETIC_ACK_STAGE_EVENTS_PER_ID:
                events.append(event_record)

    def _synthetic_ack_stage_trace_snapshot(self) -> dict[str, Any]:
        with self._metrics_lock:
            records = [{"message_id_sha256": fingerprint,
                "events": [dict(event) for event in self._synthetic_ack_stage_trace[fingerprint]]}
                for fingerprint in self._synthetic_ack_stage_trace_order
                if fingerprint in self._synthetic_ack_stage_trace]
        return {"enabled": self._synthetic_ack_stage_trace_enabled,
            "message_limit": SYNTHETIC_ACK_STAGE_TRACE_LIMIT,
            "event_limit_per_message": SYNTHETIC_ACK_STAGE_EVENTS_PER_ID,
            "captured_message_count": len(records), "records": records}

    def reset_synthetic_ack_stage_trace(self) -> dict[str, Any]:
        """Clear only the bounded synthetic trace before a separately measured test window."""
        with self._metrics_lock:
            cleared_message_count = len(self._synthetic_ack_stage_trace)
            cleared_event_count = sum(len(events)
                for events in self._synthetic_ack_stage_trace.values())
            self._synthetic_ack_stage_trace.clear()
            self._synthetic_ack_stage_trace_order.clear()
        return {"enabled": self._synthetic_ack_stage_trace_enabled,
            "message_limit": SYNTHETIC_ACK_STAGE_TRACE_LIMIT,
            "event_limit_per_message": SYNTHETIC_ACK_STAGE_EVENTS_PER_ID,
            "cleared_message_count": cleared_message_count,
            "cleared_event_count": cleared_event_count}

    def _worker_batch_started(self) -> None:
        now = time.monotonic()
        with self._metrics_lock:
            self.metrics["worker_active"] += 1
            self.metrics["worker_batches_started"] += 1
            self._worker_activity["active_workers"] = self.metrics["worker_active"]
            self._worker_activity["batches_started"] += 1
            self._worker_activity["last_batch_started_monotonic"] = now

    def _worker_batch_completed(self) -> None:
        now = time.monotonic()
        with self._metrics_lock:
            self.metrics["worker_active"] = max(0, self.metrics["worker_active"] - 1)
            self.metrics["worker_batches_completed"] += 1
            self._worker_activity["active_workers"] = self.metrics["worker_active"]
            self._worker_activity["batches_completed"] += 1
            self._worker_activity["last_batch_completed_monotonic"] = now

    def _record_persistence_timing(self, metrics: dict[str, Any] | None,
                                   wall_ms: float, message_count: int,
                                   succeeded: bool) -> None:
        def finite(value: Any) -> float | None:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return None
            value = float(value)
            return round(value, 3) if 0 <= value < 3_600_000 else None

        measured_transaction = bool(metrics and metrics.get("transaction_started") is True)
        row = {
            "batch_wall_ms": finite(wall_ms),
            "db_transaction_ms": finite(metrics.get("db_transaction_ms"))
                if measured_transaction else None,
            "transaction_execution_ms": finite(metrics.get("transaction_execution_ms"))
                if measured_transaction else None,
            "commit_ms": finite(metrics.get("commit_ms"))
                if measured_transaction and metrics.get("commit_observed") is True else None,
            "pool_acquisition_ms": finite(metrics.get("pool_acquisition_ms"))
                if measured_transaction else None,
            "advisory_lock_wait_ms": finite(metrics.get("advisory_lock_wait_ms"))
                if measured_transaction else None,
            "snapshot_lock_wait_ms": finite(metrics.get("snapshot_lock_wait_ms"))
                if measured_transaction else None,
        }
        with self._metrics_lock:
            self.metrics["persist_batch_count"] += 1
            self.metrics["persist_message_count"] += max(0, int(message_count))
            if not succeeded:
                self.metrics["persist_failure_count"] += 1
            self._persistence_timings.append(row)
            if len(self._persistence_timings) > 512:
                del self._persistence_timings[:len(self._persistence_timings) - 512]

    @staticmethod
    def _timing_summary(values: list[float]) -> dict[str, float | int | None]:
        ordered = sorted(values)
        if not ordered:
            return {"count": 0, "total": None, "p50": None, "p95": None, "max": None}
        return {"count": len(ordered), "total": round(sum(ordered), 3),
            "p50": round(ordered[int((len(ordered) - 1) * .5)], 3),
            "p95": round(ordered[int((len(ordered) - 1) * .95)], 3),
            "max": round(ordered[-1], 3)}

    def diagnostic_snapshot(self) -> dict[str, Any]:
        """Return bounded worker/depth/transaction evidence for the protected cloud-test route."""
        now = time.monotonic()
        sampled_unix_seconds = time.time()
        with self._metrics_lock:
            activity = dict(self._worker_activity)
            metrics = {key: value for key, value in self.metrics.items()
                if isinstance(value, int) and not isinstance(value, bool)}
            rows = list(self._persistence_timings)
        worker_activity = {
            "batches_started": int(activity["batches_started"]),
            "batches_completed": int(activity["batches_completed"]),
            "active_workers": int(activity["active_workers"]),
            "seconds_since_last_batch_started": (round(max(0.0,
                now - activity["last_batch_started_monotonic"]), 3)
                if isinstance(activity.get("last_batch_started_monotonic"), (int, float)) else None),
            "seconds_since_last_batch_completed": (round(max(0.0,
                now - activity["last_batch_completed_monotonic"]), 3)
                if isinstance(activity.get("last_batch_completed_monotonic"), (int, float)) else None),
        }
        timing = {}
        for key in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                    "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                    "snapshot_lock_wait_ms"):
            timing[key] = self._timing_summary([float(row[key]) for row in rows
                if isinstance(row.get(key), (int, float)) and not isinstance(row.get(key), bool)])
        return {"sampled_unix_seconds": sampled_unix_seconds,
            "metrics": metrics, "worker_activity": worker_activity,
            "persistence_timing": timing, "persistence_timing_window_batches": len(rows),
            "synthetic_ack_stage_trace": self._synthetic_ack_stage_trace_snapshot()}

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

    def _persist_batch_observed(self, payloads: list[Any]) -> list[dict[str, Any]]:
        started = time.perf_counter()
        metrics: dict[str, Any] | None = None
        succeeded = False
        try:
            if self.persist_metrics_context is None:
                result = self.persist_batch(payloads)
            else:
                with self.persist_metrics_context() as context_metrics:
                    metrics = context_metrics if isinstance(context_metrics, dict) else None
                    result = self.persist_batch(payloads)
            if not isinstance(result, list) or len(result) != len(payloads):
                raise RuntimeError("MQTT batch persistence returned an invalid outcome set")
            succeeded = True
            return result
        finally:
            self._record_persistence_timing(metrics,
                (time.perf_counter() - started) * 1000, len(payloads), succeeded)

    def _consume(self) -> None:
        while not self._stopping.is_set() or (self._drain_after_stop and not self._queue.empty()):
            try:
                first = self._queue.get(timeout=.2)
            except queue.Empty:
                continue
            self._worker_batch_started()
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
                            result = self._persist_batch_observed(
                                [items[index].payload for index in indexes])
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
                    ack_publish_started_ns = None
                    try:
                        # persist_batch returns only after its shared transaction commits.
                        if not duplicate:
                            self._record_synthetic_ack_stage(item, "consumer_database_commit_returned",
                                monotonic_ns=time.monotonic_ns(), sampled_unix_seconds=time.time())
                        else:
                            self._record_synthetic_ack_stage(item, "consumer_duplicate_confirmed",
                                monotonic_ns=time.monotonic_ns(), sampled_unix_seconds=time.time())
                        if self.on_committed and not duplicate:
                            self.on_committed(item.payload, True)
                        if self.before_ack_publish:
                            self.before_ack_publish(item.message_id)
                        key = self._identity_key(item.identity)
                        ack = make_application_ack(secret=self.ack_secrets[key], identity=item.identity,
                            message_id=item.message_id, batch_id=item.batch_id, duplicate=duplicate)
                        topic = topic_for(*item.identity, "ingestion-ack")
                        serialized_ack = json.dumps(ack, separators=(",", ":"), allow_nan=False)
                        ack_publish_started_ns = time.monotonic_ns()
                        ack_publish_started_epoch = time.time()
                        self._record_synthetic_ack_stage(item, "consumer_ack_publish_called",
                            monotonic_ns=ack_publish_started_ns,
                            sampled_unix_seconds=ack_publish_started_epoch)
                        info = self.client.publish(topic, serialized_ack, qos=1, retain=False)
                        ack_publish_returned_ns = time.monotonic_ns()
                        ack_publish_returned_epoch = time.time()
                        return_code = (int(info.rc)
                            if isinstance(info.rc, int) and not isinstance(info.rc, bool) else None)
                        self._record_synthetic_ack_stage(item, "consumer_ack_publish_returned",
                            monotonic_ns=ack_publish_returned_ns,
                            sampled_unix_seconds=ack_publish_returned_epoch,
                            duration_ms=(ack_publish_returned_ns - ack_publish_started_ns) / 1_000_000,
                            paho_return_code=return_code)
                        if info.rc == 0:
                            self._increment_metric("ack_published")
                        else:
                            self._increment_metric("ack_publish_error")
                        self._increment_metric("accepted")
                        if duplicate: self._increment_metric("duplicates")
                    except Exception as publish_exc:
                        if ack_publish_started_ns is not None:
                            exception_monotonic_ns = time.monotonic_ns()
                            self._record_synthetic_ack_stage(item, "consumer_ack_publish_exception",
                                monotonic_ns=exception_monotonic_ns,
                                sampled_unix_seconds=time.time(),
                                duration_ms=(exception_monotonic_ns - ack_publish_started_ns) / 1_000_000,
                                exception=publish_exc)
                        # Do not log payloads, message IDs, topics, secrets, SQL, or exception text.
                        self._increment_metric("rejected")
            finally:
                for _item in items:
                    self._queue.task_done()
                self._worker_batch_completed()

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
