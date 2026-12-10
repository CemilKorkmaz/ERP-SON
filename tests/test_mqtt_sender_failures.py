import asyncio
import json
import sqlite3
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from gateway.core import (MqttDelivery, MqttPublishFailure, StoreAndForward,
    _run_mqtt_sender_loop)
from mqtt_protocol import make_application_ack, topic_for

IDENTITY = ("tenant-a", "factory-a", "gateway-a")
SECRET = "unit-test-ack-secret-at-least-32-characters"


def _payload(message_id=None):
    return {"message_id": message_id or str(uuid4()), "tenant_id": IDENTITY[0],
        "factory_id": IDENTITY[1], "gateway_id": IDENTITY[2], "machine_id": "machine-a",
        "timestamp": "2026-12-05T00:00:00+00:00", "source": "opcua", "quality": "GOOD",
        "values": {"temperature_actual": 700.0}}


class MemoryStore:
    audit_enabled = False
    def __init__(self, count=1):
        self.rows = {}
        self.leases = {}
        self.retry_after = {}
        self.attempts = {}
        self.failed_ids = []
        self.lock = threading.RLock()
        for _ in range(count):
            body = _payload()
            self.rows[body["message_id"]] = body

    def claim(self, lane, limit, worker_id, lease_seconds):
        selected = []
        for message_id, payload in self.rows.items():
            if message_id in self.leases or self.retry_after.get(message_id, 0) > time.time():
                continue
            self.leases[message_id] = worker_id
            selected.append((message_id, payload))
            if len(selected) >= limit:
                break
        return selected

    def acknowledged_batch(self, acknowledgements, worker_id):
        deleted = set()
        for message_id, _evidence in acknowledgements:
            if self.leases.get(message_id) == worker_id:
                deleted.add(message_id)
        for message_id in deleted:
            self.rows.pop(message_id, None)
            self.leases.pop(message_id, None)
        return deleted

    def failed(self, message_id, error, worker_id=None):
        if message_id not in self.rows or self.leases.get(message_id) != worker_id:
            return
        self.failed_ids.append((message_id, error))
        self.attempts[message_id] = self.attempts.get(message_id, 0) + 1
        self.leases.pop(message_id, None)
        self.retry_after[message_id] = time.time() + min(300, .5 * (2 ** self.attempts[message_id]))

    def contains(self, message_id):
        return message_id in self.rows

    def metrics(self):
        return {"pending": len(self.rows)}

    def make_ready(self):
        self.retry_after = {}


class PublishInfo:
    def __init__(self, rc=0, published=True):
        self.rc = rc
        self._published = published

    def wait_for_publish(self, timeout=None):
        return None

    def is_published(self):
        return self._published


class ScriptedPublisher:
    def __init__(self, delivery, outcomes=(), acknowledge=False):
        self.delivery = delivery
        self.outcomes = list(outcomes)
        self.acknowledge = acknowledge
        self.attempted_ids = []

    def publish(self, _topic, raw, qos=1, retain=False):
        envelope = json.loads(raw)
        message_id = envelope["message_id"]
        self.attempted_ids.append(message_id)
        outcome = self.outcomes.pop(0) if self.outcomes else 0
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, int) and outcome != 0:
            return PublishInfo(outcome, published=False)
        if self.acknowledge:
            ack = make_application_ack(secret=SECRET, identity=IDENTITY,
                message_id=message_id, batch_id=envelope["batch_id"], duplicate=False)
            message = SimpleNamespace(topic=topic_for(*IDENTITY, "ingestion-ack"),
                payload=json.dumps(ack).encode(), qos=1, retain=False)
            self.delivery._on_message(None, None, message)
        return PublishInfo()


def make_delivery(store=None, client=None, *, max_inflight=3, app_ack_timeout=0.005):
    store = store or MemoryStore()
    delivery = MqttDelivery.__new__(MqttDelivery)
    delivery.store = store
    delivery.identity = IDENTITY
    delivery.telemetry_topic = topic_for(*IDENTITY, "telemetry")
    delivery.ack_topic = topic_for(*IDENTITY, "ingestion-ack")
    delivery.health_topic = topic_for(*IDENTITY, "health")
    delivery.ack_secret = SECRET
    delivery.max_inflight = max_inflight
    delivery.max_queued = max(32, max_inflight)
    delivery.lease_seconds = 8
    delivery.puback_timeout = 0.005
    delivery.app_ack_timeout = app_ack_timeout
    delivery._condition = threading.Condition()
    delivery._send_lock = threading.Lock()
    delivery._active = {}
    delivery._connected = threading.Event()
    delivery._connected.set()
    delivery.metrics = {"published": 0, "broker_puback": 0, "application_ack": 0,
        "application_ack_duplicate": 0, "application_ack_timeout": 0, "publish_error": 0,
        "inflight_max_observed": 0, "send_calls": 0, "busy_skips": 0,
        "disconnected_skips": 0, "empty_claims": 0, "claimed_batches": 0,
        "claimed_messages": 0, "transport_latency_ms": [], "application_ack_latency_ms": []}
    delivery.client = client or ScriptedPublisher(delivery)
    if isinstance(delivery.client, ScriptedPublisher):
        delivery.client.delivery = delivery
    return delivery


def test_reproduces_uninitialized_acknowledged_after_first_publish_raises():
    """Before the fix this exact deterministic path raised UnboundLocalError on return."""
    store = MemoryStore(1)
    delivery = make_delivery(store, ScriptedPublisher(None,
        outcomes=[OSError("synthetic disconnected broker")]))
    delivery.client.delivery = delivery
    # The fixed contract is zero acknowledged, one stable row still queued, and a released lease.
    assert delivery.send_lane_once(worker_id="test-owner") == 0
    message_id = next(iter(store.rows))
    assert store.contains(message_id)
    assert store.leases == {}
    assert store.attempts[message_id] == 1
    assert delivery.metrics["publish_error"] == 1
    assert delivery._active == {}
    assert not delivery._send_lock.locked()


def test_committed_partial_ack_count_survives_later_bookkeeping_error():
    store = MemoryStore(2)
    delivery = make_delivery(store, max_inflight=2)
    class OneAckPublisher(ScriptedPublisher):
        def publish(self, topic, raw, qos=1, retain=False):
            envelope = json.loads(raw)
            self.attempted_ids.append(envelope["message_id"])
            if len(self.attempted_ids) == 1:
                ack = make_application_ack(secret=SECRET, identity=IDENTITY,
                    message_id=envelope["message_id"], batch_id=envelope["batch_id"], duplicate=False)
                message = SimpleNamespace(topic=topic_for(*IDENTITY, "ingestion-ack"),
                    payload=json.dumps(ack).encode(), qos=1, retain=False)
                self.delivery._on_message(None, None, message)
            return PublishInfo(published=False)
    delivery.client = OneAckPublisher(delivery)
    delivery._record_sample = lambda *_args: (_ for _ in ()).throw(OSError("injected metrics failure"))
    assert delivery.send_lane_once(worker_id="partial-ack-owner") == 1
    committed = delivery.client.attempted_ids[0]
    unresolved = delivery.client.attempted_ids[1]
    assert committed not in store.rows
    assert unresolved in store.rows and unresolved not in store.leases
    assert delivery._active == {}
    assert not delivery._send_lock.locked()


def test_partial_batch_publish_failure_retries_stable_ids_without_fabricating_acks():
    store = MemoryStore(3)
    delivery = make_delivery(store, max_inflight=3)
    delivery.client = ScriptedPublisher(delivery, outcomes=[0, 15], acknowledge=True)
    original_ids = set(store.rows)
    assert delivery.send_lane_once(worker_id="test-owner") == 0
    assert len(delivery.client.attempted_ids) == 2
    assert set(store.rows) == original_ids
    assert set(delivery.client.attempted_ids) <= original_ids
    assert store.leases == {}
    assert delivery._active == {}
    assert not delivery._send_lock.locked()
    store.make_ready()
    delivery.client = ScriptedPublisher(delivery, acknowledge=True)
    assert delivery.send_lane_once(worker_id="test-owner-2") == 3
    assert set(delivery.client.attempted_ids) == original_ids
    assert store.rows == {}


def test_temporary_disconnection_does_not_claim_and_recovers_after_reconnect():
    store = MemoryStore(1)
    delivery = make_delivery(store)
    delivery._connected.clear()
    assert delivery.send_lane_once() == 0
    assert store.leases == {}
    delivery._connected.set()
    delivery.client = ScriptedPublisher(delivery, acknowledge=True)
    assert delivery.send_lane_once() == 1
    assert store.rows == {}


@pytest.mark.parametrize(("return_code", "symbol"), [(15, "QUEUE_SIZE"), (4, "NO_CONN")])
def test_paho_bounded_queue_or_no_connection_is_recoverable_and_keeps_stable_id(return_code, symbol):
    store = MemoryStore(1)
    delivery = make_delivery(store)
    delivery.client = ScriptedPublisher(delivery, outcomes=[return_code])
    message_id = next(iter(store.rows))
    assert delivery.send_lane_once() == 0
    failure = delivery.metrics["last_failure"]
    assert failure["exception_class"] == "MqttPublishFailure"
    assert failure["paho_return_code"] == return_code
    assert failure["paho_return_symbol"] == symbol
    assert store.contains(message_id) and store.leases == {}
    store.make_ready()
    delivery.client = ScriptedPublisher(delivery, acknowledge=True)
    assert delivery.send_lane_once() == 1
    assert not store.contains(message_id)


def test_lost_application_ack_retries_same_id_then_accepts_only_signed_ack():
    store = MemoryStore(1)
    delivery = make_delivery(store)
    message_id = next(iter(store.rows))
    delivery.client = ScriptedPublisher(delivery, acknowledge=False)
    assert delivery.send_lane_once() == 0
    assert store.contains(message_id)
    assert delivery.client.attempted_ids == [message_id]
    store.make_ready()
    delivery.client = ScriptedPublisher(delivery, acknowledge=True)
    assert delivery.send_lane_once() == 1
    assert delivery.client.attempted_ids == [message_id]
    assert not store.contains(message_id)


def test_secondary_ack_completion_audit_failure_preserves_committed_ack_count(tmp_path, caplog):
    store = StoreAndForward(str(tmp_path / "ack-audit.sqlite"), audit_enabled=True)
    payload = _payload()
    message_id = store.enqueue(payload)
    owner = "ack-owner"
    lane = store.db.execute("SELECT lane FROM outbound WHERE message_id=?", (message_id,)).fetchone()[0]
    assert store.claim(lane, 1, owner, 8)[0][0] == message_id
    original_audit = store._audit_locked
    def fail_completion_audit(event, *args, **kwargs):
        if event == "sqlite_ack_commit_complete":
            raise sqlite3.OperationalError("injected secondary audit failure")
        return original_audit(event, *args, **kwargs)
    store._audit_locked = fail_completion_audit
    try:
        deleted = store.acknowledged_batch([(message_id, {"duplicate": False})], worker_id=owner)
        assert deleted == {message_id}
        assert store.db.execute("SELECT 1 FROM outbound WHERE message_id=?", (message_id,)).fetchone() is None
        events = {row[0] for row in store.db.execute(
            "SELECT event FROM gateway_audit WHERE message_id=?", (message_id,)).fetchall()}
        assert "valid_ack_received" in events
        assert "sqlite_ack_commit_complete" not in events
        assert "gateway_mqtt_failure" in caplog.text
        assert "injected secondary audit failure" not in caplog.text
    finally:
        store.close()


def test_transient_sqlite_audit_error_rolls_back_and_releases_retry_lease(tmp_path):
    store = StoreAndForward(str(tmp_path / "sender.sqlite"), audit_enabled=True)
    payload = _payload()
    message_id = store.enqueue(payload)
    delivery = make_delivery(store, max_inflight=1)
    original_audit = store._audit_locked
    raised = {"done": False}
    def fail_one_publish_audit(event, *args, **kwargs):
        if event == "mqtt_publish_started" and not raised["done"]:
            raised["done"] = True
            raise sqlite3.OperationalError("injected transient SQLite lock")
        return original_audit(event, *args, **kwargs)
    store._audit_locked = fail_one_publish_audit
    try:
        assert delivery.send_lane_once(worker_id="sqlite-owner") == 0
        row = store.db.execute("SELECT lease_owner,attempts,last_error FROM outbound WHERE message_id=?",
            (message_id,)).fetchone()
        assert row[0] is None and row[1] == 1
        assert row[2] == "operationalerror"
        assert store.db.in_transaction is False
        assert store.contains(message_id)
        assert delivery._active == {}
    finally:
        store.close()


def test_sender_supervisor_makes_progress_after_recoverable_exception():
    class Delivery:
        def __init__(self): self.calls = 0
        def send_lane_once(self):
            self.calls += 1
            if self.calls == 1:
                raise MqttPublishFailure(15, "QUEUE_SIZE", "PahoReturnCode", True)
            stop.set()
            return 1
        store = SimpleNamespace(metrics=lambda: {"pending": 0})
    async def scenario():
        nonlocal_delivery = Delivery()
        scheduler = {"loop_iterations": 0, "send_calls": 0, "in_send_call": False,
            "last_send_duration_ms": None, "last_send_exception_class": None,
            "zero_ack_returns": 0, "acknowledged_messages": 0}
        lifecycle = {"healthy": True, "successful_send_calls": 0, "last_ack_count": 0,
            "last_success_monotonic": None, "consecutive_recoverable_failures": 0}
        await _run_mqtt_sender_loop(nonlocal_delivery, stop, scheduler, lifecycle,
            interval=0.001, drain_complete=lambda: True, on_fatal=lambda _e: pytest.fail("fatal"))
        assert nonlocal_delivery.calls == 2
        assert lifecycle["healthy"] is True
        assert lifecycle["successful_send_calls"] == 1
        assert lifecycle["consecutive_recoverable_failures"] == 0
        assert scheduler["acknowledged_messages"] == 1
    stop = asyncio.Event()
    asyncio.run(scenario())


def test_fatal_sender_failure_sets_unhealthy_health_and_stops_without_restart_loop():
    class Delivery:
        def send_lane_once(self): raise KeyError("untrusted secret must not be logged")
    async def scenario():
        stop = asyncio.Event()
        scheduler = {"loop_iterations": 0, "send_calls": 0, "in_send_call": False,
            "last_send_duration_ms": None, "last_send_exception_class": None,
            "zero_ack_returns": 0, "acknowledged_messages": 0}
        lifecycle = {"healthy": True, "successful_send_calls": 0}
        fatal_events = []
        await _run_mqtt_sender_loop(Delivery(), stop, scheduler, lifecycle,
            interval=0.001, drain_complete=lambda: False, on_fatal=lambda event: (fatal_events.append(event), stop.set()))
        assert stop.is_set()
        assert lifecycle["healthy"] is False
        assert lifecycle["fatal_exception_class"] == "KeyError"
        assert len(fatal_events) == 1
        assert fatal_events[0]["exception_class"] == "KeyError"
        assert "untrusted secret" not in json.dumps(fatal_events)
    asyncio.run(scenario())


def test_sender_task_cancellation_propagates_and_preserves_durable_record():
    store = MemoryStore(1)
    message_id = next(iter(store.rows))
    started = threading.Event()
    release = threading.Event()
    class BlockingDelivery:
        def send_lane_once(self):
            started.set()
            release.wait(2)
            return 0
    async def scenario():
        stop = asyncio.Event()
        scheduler = {"loop_iterations": 0, "send_calls": 0, "in_send_call": False,
            "last_send_duration_ms": None, "last_send_exception_class": None,
            "zero_ack_returns": 0, "acknowledged_messages": 0}
        lifecycle = {"healthy": True, "successful_send_calls": 0}
        task = asyncio.create_task(_run_mqtt_sender_loop(BlockingDelivery(), stop, scheduler,
            lifecycle, interval=0.001, drain_complete=lambda: False,
            on_fatal=lambda _e: pytest.fail("unexpected fatal")))
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await asyncio.sleep(0.02)
    asyncio.run(scenario())
    assert message_id in store.rows
    assert store.leases == {}


def test_graceful_sender_stop_keeps_unacked_durable_record_and_releases_lease():
    store = MemoryStore(1)
    delivery = make_delivery(store, app_ack_timeout=0.001)
    message_id = next(iter(store.rows))
    async def scenario():
        stop = asyncio.Event()
        scheduler = {"loop_iterations": 0, "send_calls": 0, "in_send_call": False,
            "last_send_duration_ms": None, "last_send_exception_class": None,
            "zero_ack_returns": 0, "acknowledged_messages": 0}
        lifecycle = {"healthy": True, "successful_send_calls": 0, "last_ack_count": 0}
        # Begin in a live run; stop after the delivery attempt returns without a signed ACK.
        original = delivery.send_lane_once
        def send_then_stop():
            result = original()
            stop.set()
            return result
        delivery.send_lane_once = send_then_stop
        await _run_mqtt_sender_loop(delivery, stop, scheduler, lifecycle,
            interval=0.001, drain_complete=lambda: True, on_fatal=lambda _e: pytest.fail("fatal"))
    asyncio.run(scenario())
    assert store.contains(message_id)
    assert store.leases == {}
    assert store.attempts[message_id] == 1
    assert delivery._active == {}
    assert not delivery._send_lock.locked()
