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


def _payload(message_id=None, *, source="opcua"):
    return {"message_id": message_id or str(uuid4()), "tenant_id": IDENTITY[0],
        "factory_id": IDENTITY[1], "gateway_id": IDENTITY[2], "machine_id": "machine-a",
        "timestamp": "2026-12-05T00:00:00+00:00", "source": source, "quality": "GOOD",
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

    def claim(self, lane, limit, worker_id, lease_seconds, *, active_lease_cap=None):
        if active_lease_cap is not None:
            limit = max(0, min(limit, active_lease_cap - len(self.leases)))
        if limit <= 0:
            return []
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
        "application_ack_duplicate": 0, "application_ack_timeout": 0,
        "application_ack_callback_received": 0, "application_ack_callback_valid": 0,
        "application_ack_callback_unmatched": 0, "application_ack_callback_batch_mismatch": 0,
        "application_ack_callback_invalid": 0, "application_ack_callback_late": 0,
        "application_ack_callback_duplicate": 0, "publish_error": 0,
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


def test_valid_signed_acks_commit_before_missing_batch_ack_times_out(tmp_path):
    """A missing peer ACK must not delay durable deletion of independently valid IDs."""
    from concurrent.futures import ThreadPoolExecutor

    store = StoreAndForward(str(tmp_path / "batch-ack-barrier.sqlite3"), audit_enabled=True,
        synthetic_stage_diagnostics=True)
    message_ids = [store.enqueue(_payload(source="simulation")) for _ in range(3)]
    delivery = make_delivery(store, max_inflight=3, app_ack_timeout=0.8)
    acknowledged_ids = set(message_ids[:2])
    first_valid_ack_at = []
    first_valid_ack = threading.Event()
    durable_ack_at = []
    durable_ack_committed = threading.Event()
    original_on_message = delivery._on_message
    original_acknowledged_batch = store.acknowledged_batch

    def observe_ack_callback(client, userdata, message):
        original_on_message(client, userdata, message)
        try:
            message_id = json.loads(message.payload).get("message_id")
        except (TypeError, ValueError):
            return
        with delivery._condition:
            active = delivery._active.get(message_id)
            valid = bool(active and active.get("ack"))
        if valid:
            if not first_valid_ack_at:
                first_valid_ack_at.append(time.monotonic())
            if acknowledged_ids.issubset({
                    key for key, state in delivery._active.items() if state.get("ack")}):
                first_valid_ack.set()

    def observe_durable_ack(acknowledgements, worker_id):
        deleted = original_acknowledged_batch(acknowledgements, worker_id)
        durable_ack_at.append(time.monotonic())
        durable_ack_committed.set()
        return deleted

    delivery._on_message = observe_ack_callback
    store.acknowledged_batch = observe_durable_ack

    class OneMissingAckPublisher:
        def __init__(self):
            self.attempted_ids = []

        def publish(self, _topic, raw, qos=1, retain=False):
            envelope = json.loads(raw)
            message_id = envelope["message_id"]
            self.attempted_ids.append(message_id)
            if message_id in acknowledged_ids:
                ack = make_application_ack(secret=SECRET, identity=IDENTITY,
                    message_id=message_id, batch_id=envelope["batch_id"], duplicate=False)
                message = SimpleNamespace(topic=topic_for(*IDENTITY, "ingestion-ack"),
                    payload=json.dumps(ack).encode(), qos=1, retain=False)
                delivery._on_message(None, None, message)
            return PublishInfo()

    publisher = OneMissingAckPublisher()
    delivery.client = publisher
    started = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(delivery.send_lane_once, worker_id="batch-ack-owner")
            assert first_valid_ack.wait(timeout=1)
            assert durable_ack_committed.wait(timeout=0.35)
            # Two valid signed ACKs are durable while the sender is still waiting for the
            # third message's bounded application-ACK timeout.
            assert store.count() == 1
            assert result.done() is False
            assert durable_ack_at[0] - first_valid_ack_at[0] < 0.35
            assert result.result(timeout=2) == 2
        assert set(publisher.attempted_ids) == set(message_ids)
        assert store.count() == 1
        assert len(durable_ack_at) == 1
        remaining = store.db.execute(
            "SELECT message_id,attempts,last_error,lease_owner,retry_after FROM outbound").fetchone()
        assert remaining[0] == next(message_id for message_id in message_ids
            if message_id not in acknowledged_ids)
        assert remaining[1] == 1 and remaining[2] == "application_ack_timeout"
        assert remaining[3] is None and remaining[4] > time.time()
        assert store._synthetic_stage_trace_ids == set(message_ids)
        for acknowledged_id in acknowledged_ids:
            stage_events = [row[0] for row in store.db.execute(
                "SELECT event FROM gateway_audit WHERE message_id=? ORDER BY event_id",
                (acknowledged_id,)).fetchall()]
            assert {"mqtt_ack_slot_registered", "mqtt_publish_called", "mqtt_publish_returned",
                "mqtt_application_ack_wait_started", "mqtt_application_ack_received",
                "sqlite_ack_commit_started", "sqlite_ack_commit_complete"} <= set(stage_events)
        missing_events = [row[0] for row in store.db.execute(
            "SELECT event FROM gateway_audit WHERE message_id=? ORDER BY event_id",
            (remaining[0],)).fetchall()]
        assert {"mqtt_application_ack_timeout", "retry"} <= set(missing_events)
        audit_context = " ".join(row[0] or "" for row in store.db.execute(
            "SELECT context_json FROM gateway_audit WHERE message_id IN (?, ?, ?)", message_ids).fetchall())
        assert SECRET not in audit_context and "signature" not in audit_context

        # A timeout preserves the stable ID and lease/backoff rules; a later correctly
        # signed duplicate delivery is still the only action that removes the row.
        with store.lock:
            store.db.execute("UPDATE outbound SET retry_after=0 WHERE message_id=?", (remaining[0],))
            store.db.commit()
        retry_publisher = ScriptedPublisher(delivery, acknowledge=True)
        delivery.client = retry_publisher
        assert delivery.send_lane_once(worker_id="batch-ack-retry") == 1
        assert retry_publisher.attempted_ids == [remaining[0]]
        assert store.count() == 0
        from gateway_mqtt_harness import sqlite_mqtt_synthetic_stage_trace
        stage_trace = sqlite_mqtt_synthetic_stage_trace(
            tmp_path / "batch-ack-barrier.sqlite3", max_messages=999)
        assert stage_trace["available"] is True
        assert stage_trace["message_limit"] == 128
        assert stage_trace["captured_message_count"] == 3
        stage_by_id = {item["message_id"]: {event["event"] for event in item["events"]}
            for item in stage_trace["records"]}
        assert stage_by_id[remaining[0]] >= {"mqtt_application_ack_timeout", "retry",
            "mqtt_application_ack_received", "sqlite_ack_commit_complete"}
        assert delivery.metrics["application_ack_timeout"] == 1
        assert delivery._active == {}
        assert not delivery._send_lock.locked()
        assert time.monotonic() - started < 2
    finally:
        store.close()


def test_synthetic_stage_trace_excludes_non_simulation_batch_peers(tmp_path):
    store = StoreAndForward(str(tmp_path / "mixed-synthetic-trace.sqlite3"), audit_enabled=True,
        synthetic_stage_diagnostics=True)
    selected_id = store.enqueue(_payload(source="simulation"))
    nonselected_id = store.enqueue(_payload(source="opcua"))
    delivery = make_delivery(store, max_inflight=2)
    delivery.client = ScriptedPublisher(delivery, acknowledge=True)
    try:
        assert delivery.send_lane_once(worker_id="mixed-source-owner") == 2
        assert store._synthetic_stage_trace_ids == {selected_id}
        nonselected_events = {row[0] for row in store.db.execute(
            "SELECT event FROM gateway_audit WHERE message_id=?", (nonselected_id,)).fetchall()}
        assert {"mqtt_publish_started", "mqtt_application_ack_received"} <= nonselected_events
        assert "mqtt_ack_slot_registered" not in nonselected_events
        from gateway_mqtt_harness import sqlite_mqtt_synthetic_stage_trace
        trace = sqlite_mqtt_synthetic_stage_trace(
            tmp_path / "mixed-synthetic-trace.sqlite3", max_messages=999)
        assert trace["captured_message_count"] == 1
        assert [item["message_id"] for item in trace["records"]] == [selected_id]
        encoded_trace = json.dumps(trace)
        assert nonselected_id not in encoded_trace
    finally:
        store.close()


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


def test_mqtt_partial_claim_failure_preserves_durable_global_inflight_cap(tmp_path, monkeypatch):
    """A previous batch's committed lease must consume capacity after a recoverable failure."""
    store = StoreAndForward(str(tmp_path / "partial-claim.sqlite3"))
    try:
        from datetime import datetime, timezone
        for _ in range(6):
            live = _payload()
            live["timestamp"] = datetime.now(timezone.utc).isoformat()
            store.enqueue(live)
        for _ in range(6):
            store.enqueue(_payload())
        delivery = make_delivery(store, max_inflight=4)
        real_claim = store.claim
        calls = 0

        def interrupted_claim(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise sqlite3.OperationalError("synthetic second lane claim failure")
            return real_claim(*args, **kwargs)

        monkeypatch.setattr(store, "claim", interrupted_claim)
        with pytest.raises(sqlite3.OperationalError, match="second lane claim"):
            delivery._claim_fair("abandoned")
        # The first lane transaction really committed before the second failed.
        assert store.metrics()["in_flight"] == 2
        monkeypatch.setattr(store, "claim", real_claim)
        recovered = delivery._claim_fair("recovery")
        assert len(recovered) == 2
        assert store.metrics()["in_flight"] == 4
        assert delivery._claim_fair("no-capacity") == []
        assert store.count() == 12

        # Simulate expiration, not deletion; stable IDs become eligible again.
        with store.lock:
            store.db.execute("UPDATE outbound SET lease_until=? WHERE lease_owner=?",
                             (time.time() - 1, "abandoned"))
            store.db.commit()
        retried = delivery._claim_fair("after-expiry")
        assert len(retried) == 2
        assert store.metrics()["in_flight"] == 4
        assert store.count() == 12
    finally:
        store.close()
