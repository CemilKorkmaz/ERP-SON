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
    return delivery, message_id, batch_id


def _message(delivery, body, **changes):
    values = {"topic": delivery.ack_topic, "payload": json.dumps(body).encode(), "qos": 1, "retain": False}
    values.update(changes)
    return SimpleNamespace(**values)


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
