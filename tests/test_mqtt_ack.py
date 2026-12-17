import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from gateway.core import MqttDelivery
from mqtt_protocol import make_application_ack, topic_for


class MemoryStore:
    def __init__(self):
        self.pending_ids = {str(uuid4())}
        self.acknowledged_rows = []
    def acknowledged(self, message_id, worker_id=None, duplicate=False):
        if message_id not in self.pending_ids:
            return False
        self.acknowledged_rows.append((message_id, worker_id, duplicate))
        self.pending_ids.discard(message_id)
        return True
    def contains(self, message_id):
        return message_id in self.pending_ids


def make_delivery():
    delivery = MqttDelivery.__new__(MqttDelivery)
    delivery.store = MemoryStore()
    delivery.identity = ("tenant-a", "factory-a", "gateway-a")
    delivery.ack_topic = topic_for(*delivery.identity, "ingestion-ack")
    delivery.ack_secret = "unit-test-ack-secret-at-least-32-characters"
    import threading
    message_id = next(iter(delivery.store.pending_ids))
    batch_id = str(uuid4())
    delivery._condition = threading.Condition()
    delivery._active = {message_id: {"batch_id": batch_id, "ack": None, "worker_id": "owner-1"}}
    delivery.metrics = {key: 0 for key in (
        "application_ack_callback_received", "application_ack_callback_valid",
        "application_ack_callback_unmatched", "application_ack_callback_batch_mismatch",
        "application_ack_callback_invalid", "application_ack_callback_late",
        "application_ack_callback_duplicate")}
    return delivery, message_id, batch_id


def _message(delivery, body, **changes):
    values = {"topic": delivery.ack_topic, "payload": json.dumps(body).encode(), "qos": 1, "retain": False}
    values.update(changes)
    return SimpleNamespace(**values)


def test_gateway_persists_batch_of_valid_application_acks_before_counting_them():
    import threading
    class BatchStore:
        audit_enabled = False
        def __init__(self):
            self.rows = [(str(uuid4()), {"message_id": str(uuid4()), "tenant_id": "tenant-a",
                "factory_id": "factory-a", "gateway_id": "gateway-a", "machine_id": "machine-a",
                "timestamp": "2026-12-05T00:00:00Z", "source": "opcua", "quality": "GOOD",
                "values": {"temperature_actual": 700.0}}) for _ in range(2)]
            for mid, payload in self.rows:
                payload["message_id"] = mid
            self.deleted = set()
            self.claimed = set()
        def claim(self, lane, limit, worker_id, lease_seconds, *, active_lease_cap=None):
            if active_lease_cap is not None:
                limit = max(0, min(limit, active_lease_cap - len(self.claimed - self.deleted)))
            selected = [row for row in self.rows
                if row[0] not in self.deleted and row[0] not in self.claimed][:limit]
            self.claimed.update(mid for mid, _payload in selected)
            return selected
        def acknowledged_batch(self, acknowledgements, worker_id):
            self.deleted.update(mid for mid, _evidence in acknowledgements)
            return set(mid for mid, _evidence in acknowledgements)
        def failed(self, *args, **kwargs): raise AssertionError("valid ACK was retried")

    class Info:
        rc = 0
        def wait_for_publish(self, timeout=None): pass
        def is_published(self): return True

    delivery = MqttDelivery.__new__(MqttDelivery)
    delivery.store = BatchStore()
    delivery.identity = ("tenant-a", "factory-a", "gateway-a")
    delivery.telemetry_topic = topic_for(*delivery.identity, "telemetry")
    delivery.ack_topic = topic_for(*delivery.identity, "ingestion-ack")
    delivery.ack_secret = "unit-test-ack-secret-at-least-32-characters"
    delivery.max_inflight = 2
    delivery.lease_seconds = 8
    delivery.puback_timeout = 1
    delivery.app_ack_timeout = 1
    delivery._condition = threading.Condition()
    delivery._send_lock = threading.Lock()
    delivery._active = {}
    delivery._connected = threading.Event(); delivery._connected.set()
    delivery.metrics = {"published": 0, "broker_puback": 0, "application_ack": 0,
        "application_ack_duplicate": 0, "application_ack_timeout": 0, "publish_error": 0,
        "inflight_max_observed": 0, "send_calls": 0, "busy_skips": 0,
        "disconnected_skips": 0, "empty_claims": 0, "claimed_batches": 0,
        "claimed_messages": 0, "transport_latency_ms": [], "application_ack_latency_ms": []}

    class Publisher:
        def publish(self, topic, payload, qos, retain):
            envelope = json.loads(payload)
            ack = make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
                message_id=envelope["message_id"], batch_id=envelope["batch_id"], duplicate=False)
            delivery._on_message(None, None, _message(delivery, ack))
            return Info()
    delivery.client = Publisher()
    assert delivery._send_batch_once(worker_id="batch-owner") == 2
    assert delivery.store.deleted == {mid for mid, _payload in delivery.store.rows}
    assert delivery.metrics["application_ack"] == 2
    assert delivery.metrics["application_ack_timeout"] == 0


def test_gateway_accepts_only_valid_commit_ack_correlated_to_pending_inflight_message():
    delivery, message_id, batch_id = make_delivery()
    ack = make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
        message_id=message_id, batch_id=batch_id, duplicate=False)
    delivery._on_message(None, None, _message(delivery, ack))
    assert delivery._active[message_id]["ack"]["message_id"] == message_id
    assert delivery.store.pending_ids == {message_id}  # callback never deletes queue rows itself


@pytest.mark.parametrize("changes", [
    {"topic": "v1/other/factory-a/gateway-a/ingestion-ack"},
    {"retain": True}, {"qos": 0},
])
def test_gateway_rejects_wrong_topic_retained_or_qos0_ack(changes):
    delivery, message_id, batch_id = make_delivery()
    ack = make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
        message_id=message_id, batch_id=batch_id, duplicate=False)
    delivery._on_message(None, None, _message(delivery, ack, **changes))
    assert delivery._active[message_id]["ack"] is None


def test_gateway_rejects_forged_wrong_identity_and_wrong_batch_ack():
    delivery, message_id, batch_id = make_delivery()
    valid = make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
        message_id=message_id, batch_id=batch_id, duplicate=False)
    for ack in (
        {**valid, "signature": "0" * 64},
        make_application_ack(secret=delivery.ack_secret,
            identity=("tenant-b", "factory-a", "gateway-a"), message_id=message_id,
            batch_id=batch_id, duplicate=False),
        make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
            message_id=message_id, batch_id=str(uuid4()), duplicate=False),
        {**valid, "database_commit": "pending"},
    ):
        delivery._on_message(None, None, _message(delivery, ack))
        assert delivery._active[message_id]["ack"] is None
    delivery._on_message(None, None, _message(delivery, valid))
    assert delivery._active[message_id]["ack"]["batch_id"] == batch_id
    assert delivery.store.pending_ids == {message_id}


def test_ack_schema_rejects_extra_or_missing_fields_and_bad_timestamp():
    delivery, message_id, batch_id = make_delivery()
    valid = make_application_ack(secret=delivery.ack_secret, identity=delivery.identity,
        message_id=message_id, batch_id=batch_id, duplicate=True)
    for bad in ({**valid, "extra": "not allowed"}, {k: v for k, v in valid.items() if k != "signature"},
                {**valid, "committed_at": "not-a-time"}):
        delivery._on_message(None, None, _message(delivery, bad))
        assert delivery._active[message_id]["ack"] is None
