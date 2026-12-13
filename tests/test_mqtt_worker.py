import hashlib
import json
import threading
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

from backend.app.mqtt_ingestion import MqttIngestionConsumer
from mqtt_protocol import parse_topic, topic_for, validate_application_ack, validate_telemetry_envelope

IDENTITY = ("demo-tenant", "demo-factory", "demo-gateway")
ACK_SECRET = "unit-test-mqtt-application-ack-key-32-bytes"


class FakeInfo:
    rc = 0


class FakeMqttClient:
    def __init__(self): self.published = []; self.subscriptions = []
    def subscribe(self, subscriptions):
        self.subscriptions = list(subscriptions)
        return 0, 19
    def publish(self, topic, payload, qos, retain):
        self.published.append((topic, json.loads(payload), qos, retain))
        return FakeInfo()


def make_payload(message_id=None, identity=IDENTITY, *, source="simulation"):
    return {"schema_version": 1, "message_id": message_id or str(uuid4()),
        "tenant_id": identity[0], "factory_id": identity[1], "gateway_id": identity[2],
        "machine_id": "furnace-melt-01", "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source, "quality": "GOOD", "values": {"temperature_actual": 700.0}}


def make_consumer(persist, **kwargs):
    allowed = {"/".join(IDENTITY): "gw-demo"}
    consumer = MqttIngestionConsumer(persist=persist, telemetry_model=kwargs.pop("telemetry_model"),
        allowed_gateways=allowed, ack_secrets={"/".join(IDENTITY): ACK_SECRET}, host="localhost", port=18883,
        username="consumer", password="consumer-test-password", tls_ca_file=None,
        app_env=kwargs.pop("app_env", "test"), **kwargs)
    fake = FakeMqttClient()
    consumer.client = fake
    return consumer, fake


def send(consumer, body, *, topic=None, qos=1, retain=False):
    envelope = {"schema_version": 1, "batch_id": str(uuid4()),
        "message_id": body["message_id"], "telemetry": body}
    msg = SimpleNamespace(topic=topic or topic_for(*IDENTITY, "telemetry"),
        payload=json.dumps(envelope).encode(), qos=qos, retain=retain)
    consumer._on_message(None, None, msg)
    return envelope


def test_consumer_persistence_timing_reports_transaction_lock_waits():
    from backend.app.main import TelemetryIn

    consumer, _client = make_consumer(lambda _payload: True,
        telemetry_model=TelemetryIn, worker_count=1)
    try:
        consumer._record_persistence_timing({
            "transaction_started": True, "commit_observed": True,
            "db_transaction_ms": 2400.0, "transaction_execution_ms": 2398.0,
            "commit_ms": 1.0, "pool_acquisition_ms": 0.5,
            "advisory_lock_wait_ms": 120.0, "snapshot_lock_wait_ms": 8.0,
        }, 2401.0, 3, True)
        timing = consumer.diagnostic_snapshot()["persistence_timing"]
        assert timing["advisory_lock_wait_ms"] == {
            "count": 1, "total": 120.0, "p50": 120.0, "p95": 120.0, "max": 120.0}
        assert timing["snapshot_lock_wait_ms"]["max"] == 8.0
    finally:
        consumer.close()


def test_consumer_subscribes_only_to_explicitly_allowlisted_gateway_topics():
    from backend.app.main import TelemetryIn
    consumer, client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn)
    from paho.mqtt.packettypes import PacketTypes
    from paho.mqtt.reasoncodes import ReasonCode
    consumer._on_connect(client, None, None, ReasonCode(PacketTypes.CONNACK, "Success"), None)
    assert client.subscriptions == [(topic_for(*IDENTITY, "telemetry"), 1)]
    assert "v1/+/+/+/telemetry" not in {topic for topic, _qos in client.subscriptions}
    consumer._on_subscribe(client, None, 19,
        [ReasonCode(PacketTypes.SUBACK, "Granted QoS 1")], None)
    assert consumer.connected.is_set()
    consumer.close()


def test_consumer_commits_before_signed_qos1_nonretained_application_ack():
    from backend.app.main import TelemetryIn
    committed = []
    consumer, client = make_consumer(lambda payload: committed.append(str(payload.message_id)) or True,
                                      telemetry_model=TelemetryIn)
    body = make_payload()
    envelope = send(consumer, body)
    consumer._queue.join()
    assert committed == [body["message_id"]]
    topic, ack, qos, retain = client.published[0]
    assert topic == topic_for(*IDENTITY, "ingestion-ack")
    assert qos == 1 and retain is False and ack["accepted"] is True
    assert ack["database_commit"] == "committed"
    verified = validate_application_ack(ack, secret=ACK_SECRET, identity=IDENTITY,
        message_id=body["message_id"], batch_id=envelope["batch_id"])
    assert verified["duplicate"] is False
    consumer.close()


def test_consumer_synthetic_ack_stage_trace_is_hash_only_bounded_and_semantically_distinct(monkeypatch):
    from backend.app.main import TelemetryIn
    monkeypatch.setenv("ERPSON_MQTT_SYNTHETIC_ACK_TRACE_ENABLED", "1")
    consumer, client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn)
    # Exercise the trace writer directly; production enables this only for cloud_test plus
    # the explicit runner flag, while unit tests use the in-memory Paho client.
    assert consumer._synthetic_ack_stage_trace_enabled is False
    consumer._synthetic_ack_stage_trace_enabled = True
    body = make_payload()
    send(consumer, body)
    consumer._queue.join()
    trace = consumer.diagnostic_snapshot()["synthetic_ack_stage_trace"]
    assert trace["enabled"] is True and trace["message_limit"] == 128
    assert trace["captured_message_count"] == 1
    record = trace["records"][0]
    assert record["message_id_sha256"] == hashlib.sha256(
        body["message_id"].encode()).hexdigest()
    event_names = [item["event"] for item in record["events"]]
    assert event_names == ["consumer_database_commit_returned",
        "consumer_ack_publish_called", "consumer_ack_publish_returned"]
    returned = record["events"][-1]
    assert returned["paho_return_code"] == 0
    assert "broker_puback" not in returned and "gateway_validated" not in returned
    assert body["message_id"] not in json.dumps(trace)
    assert ACK_SECRET not in json.dumps(trace) and "signature" not in json.dumps(trace)

    send(consumer, make_payload(source="opcua"))
    consumer._queue.join()
    assert consumer.diagnostic_snapshot()["synthetic_ack_stage_trace"]["captured_message_count"] == 1
    consumer.close()


def test_consumer_synthetic_ack_trace_reset_is_bounded_and_starts_a_fresh_window(monkeypatch):
    from backend.app.main import TelemetryIn
    monkeypatch.setenv("ERPSON_MQTT_SYNTHETIC_ACK_TRACE_ENABLED", "1")
    consumer, _client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn)
    consumer._synthetic_ack_stage_trace_enabled = True
    try:
        send(consumer, make_payload())
        consumer._queue.join()
        before = consumer.diagnostic_snapshot()["synthetic_ack_stage_trace"]
        assert before["captured_message_count"] == 1
        assert len(before["records"][0]["events"]) == 3

        reset = consumer.reset_synthetic_ack_stage_trace()
        assert reset == {"enabled": True, "message_limit": 128,
            "event_limit_per_message": 12, "cleared_message_count": 1,
            "cleared_event_count": 3}
        after = consumer.diagnostic_snapshot()["synthetic_ack_stage_trace"]
        assert after["captured_message_count"] == 0
        assert after["records"] == []

        send(consumer, make_payload())
        consumer._queue.join()
        fresh = consumer.diagnostic_snapshot()["synthetic_ack_stage_trace"]
        assert fresh["captured_message_count"] == 1
        assert len(fresh["records"][0]["events"]) == 3
    finally:
        consumer.close()


def test_consumer_acknowledges_idempotent_duplicate_but_not_failed_database_commit():
    from backend.app.main import TelemetryIn
    consumer, client = make_consumer(lambda _payload: False, telemetry_model=TelemetryIn)
    body = make_payload()
    send(consumer, body); consumer._queue.join()
    assert client.published[0][1]["duplicate"] is True
    consumer.close()

    def failed(_payload): raise RuntimeError("private database details are not logged")
    consumer, client = make_consumer(failed, telemetry_model=TelemetryIn)
    send(consumer, make_payload()); consumer._queue.join()
    assert client.published == []
    consumer.close()


def test_consumer_rejects_scope_mismatch_wrong_topic_retained_and_qos0():
    from backend.app.main import TelemetryIn
    consumer, client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn)
    body = make_payload()
    send(consumer, body, topic=topic_for("other-tenant", "other-factory", "other-gateway", "telemetry"))
    send(consumer, make_payload(identity=("other-tenant", "other-factory", "other-gateway")))
    send(consumer, make_payload(), retain=True)
    send(consumer, make_payload(), qos=0)
    consumer._queue.join()
    assert client.published == []
    assert consumer.metrics["rejected"] == 4
    consumer.close()


def test_commit_can_succeed_while_application_ack_is_withheld():
    from backend.app.main import TelemetryIn
    release = threading.Event()
    persisted = []
    def before_ack(_message_id): release.wait(2)
    consumer, client = make_consumer(lambda payload: persisted.append(str(payload.message_id)) or True,
        telemetry_model=TelemetryIn, before_ack_publish=before_ack)
    body = make_payload()
    send(consumer, body)
    deadline = time.monotonic() + 1
    while not persisted and time.monotonic() < deadline: time.sleep(.01)
    assert persisted == [body["message_id"]]
    assert client.published == []
    release.set(); consumer._queue.join()
    assert len(client.published) == 1
    consumer.close()


def test_consumer_batches_database_commit_before_per_message_application_acks():
    from backend.app.main import TelemetryIn
    batches = []
    committed = []
    bodies = [make_payload() for _ in range(3)]

    def persist_batch(payloads):
        batches.append([str(payload.message_id) for payload in payloads])
        return [{"accepted": True, "duplicate": index == 1}
                for index, _payload in enumerate(payloads)]

    consumer, client = make_consumer(lambda _payload: (_ for _ in ()).throw(AssertionError("single persist used")),
        telemetry_model=TelemetryIn, persist_batch=persist_batch, worker_count=1,
        on_committed=lambda payload, created: committed.append((str(payload.message_id), created)))
    # Hold the worker's idle loop until the bounded test batch has been queued.
    consumer._stopping.set()
    consumer._drain_after_stop = True
    for body in bodies:
        send(consumer, body)
    consumer._queue.join()

    assert batches == [[body["message_id"] for body in bodies]]
    assert committed == [(bodies[0]["message_id"], True), (bodies[2]["message_id"], True)]
    assert [item[1]["duplicate"] for item in client.published] == [False, True, False]
    assert consumer.metrics["accepted"] == consumer.metrics["ack_published"] == 3
    consumer.close()


def test_delayed_cloud_test_persistence_stays_visible_as_active_worker_until_application_ack(tmp_path):
    import hashlib
    from backend.app.main import TelemetryIn
    from backend.app.mqtt_test_faults import MqttTestFaults

    body = make_payload()
    message_id = body["message_id"]
    fingerprint = hashlib.sha256(message_id.encode()).hexdigest()
    (tmp_path / "fault-plan.json").write_text(json.dumps({
        "delay_before_persist_sha256": fingerprint,
        "delay_before_persist_ms": 2000,
    }), encoding="utf-8")
    faults = MqttTestFaults(tmp_path)
    persistence_started = threading.Event()

    def persist_batch(payloads):
        persistence_started.set()
        return [{"accepted": True, "duplicate": False} for _payload in payloads]

    consumer, client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn,
        persist_batch=persist_batch, before_persist=faults.before_persist, worker_count=1)
    send(consumer, body)
    entered_path = tmp_path / "persist-delay-entered.json"
    deadline = time.monotonic() + 2
    while not entered_path.is_file() and time.monotonic() < deadline:
        time.sleep(.01)
    assert entered_path.is_file()
    entered = json.loads(entered_path.read_text(encoding="utf-8"))
    assert entered["message_id_sha256"] == fingerprint
    assert entered["requested_delay_ms"] == 2000
    assert message_id not in json.dumps(entered)

    # A two-second pre-persistence delay spans several 500 ms health-sampler ticks.
    samples = []
    while not persistence_started.is_set():
        sample = consumer.diagnostic_snapshot()
        samples.append(sample)
        if persistence_started.wait(.4):
            break
    active_samples = [sample for sample in samples
        if sample["metrics"]["worker_active"] == 1
        and sample["worker_activity"]["active_workers"] == 1]
    assert len(active_samples) >= 3
    assert all(sample["metrics"]["persist_batch_count"] == 0
        and sample["metrics"]["accepted"] == 0
        and sample["metrics"]["ack_published"] == 0
        and sample["worker_activity"]["batches_completed"] == 0
        for sample in active_samples)

    applied_path = tmp_path / "persist-delay-applied.json"
    deadline = time.monotonic() + 2
    while not applied_path.is_file() and time.monotonic() < deadline:
        time.sleep(.01)
    assert applied_path.is_file()
    applied = json.loads(applied_path.read_text(encoding="utf-8"))
    assert applied["message_id_sha256"] == fingerprint
    assert applied["requested_delay_ms"] == 2000
    assert applied["observed_delay_ms"] >= 1900
    assert message_id not in json.dumps(applied)

    consumer._queue.join()
    final = consumer.diagnostic_snapshot()
    assert len(client.published) == 1
    assert client.published[0][1]["accepted"] is True
    assert final["metrics"]["accepted"] == final["metrics"]["ack_published"] == 1
    assert final["metrics"]["persist_batch_count"] == 1
    assert final["worker_activity"]["active_workers"] == 0
    assert final["persistence_timing"]["batch_wall_ms"]["count"] == 1
    assert final["persistence_timing"]["db_transaction_ms"]["count"] == 0
    assert final["persistence_timing"]["db_transaction_ms"]["p50"] is None
    consumer.close()


def test_consumer_keeps_batched_persistence_scoped_to_one_gateway():
    from backend.app.main import TelemetryIn
    second_identity = ("demo-tenant", "other-factory", "other-gateway")
    allowed = {"/".join(IDENTITY): "gw-one", "/".join(second_identity): "gw-two"}
    secrets = {key: ACK_SECRET for key in allowed}
    persisted_scopes = []
    consumer = MqttIngestionConsumer(persist=lambda _payload: True, telemetry_model=TelemetryIn,
        allowed_gateways=allowed, ack_secrets=secrets, host="localhost", port=18883,
        username="consumer", password="consumer-test-password", tls_ca_file=None, app_env="test",
        persist_batch=lambda payloads: (persisted_scopes.append({
            (p.tenant_id, p.factory_id, p.gateway_id) for p in payloads}) or
            [{"accepted": True, "duplicate": False} for _ in payloads]), worker_count=1)
    consumer.client = FakeMqttClient()
    consumer._stopping.set()
    consumer._drain_after_stop = True
    send(consumer, make_payload())
    send(consumer, make_payload(identity=second_identity),
        topic=topic_for(*second_identity, "telemetry"))
    consumer._queue.join()
    assert persisted_scopes == [{IDENTITY}, {second_identity}]
    assert len(consumer.client.published) == 2
    consumer.close()


def test_consumer_does_not_ack_failed_batch_items():
    from backend.app.main import TelemetryIn
    consumer, client = make_consumer(lambda _payload: True, telemetry_model=TelemetryIn,
        persist_batch=lambda payloads: [{"accepted": False, "duplicate": False} for _ in payloads])
    consumer._stopping.set()
    consumer._drain_after_stop = True
    send(consumer, make_payload())
    consumer._queue.join()
    assert client.published == []
    assert consumer.metrics["rejected"] == 1
    consumer.close()


def test_consumer_uses_bounded_parallel_db_workers_for_backlog_recovery():
    from backend.app.main import TelemetryIn
    rendezvous = threading.Barrier(2)
    processed = []
    consumer, client = make_consumer(
        lambda payload: (rendezvous.wait(timeout=3), processed.append(str(payload.message_id)), True)[-1],
        telemetry_model=TelemetryIn, worker_count=2)
    bodies = [make_payload() for _ in range(2)]
    for body in bodies:
        send(consumer, body)
    consumer._queue.join()
    assert {mid for mid in processed} == {body["message_id"] for body in bodies}
    assert consumer.metrics["worker_count"] == 2
    assert consumer.metrics["accepted"] == consumer.metrics["ack_published"] == 2
    assert len(client.published) == 2
    consumer.close()


def test_api_worker_count_reserves_pool_capacity_for_request_path(monkeypatch):
    from backend.app import main
    monkeypatch.setattr(main, "POOL_SIZE", 3)
    monkeypatch.delenv("MQTT_INGESTION_WORKERS", raising=False)
    assert main._mqtt_ingestion_worker_count() == 2
    monkeypatch.setattr(main, "POOL_SIZE", 1)
    assert main._mqtt_ingestion_worker_count() == 1
    monkeypatch.setenv("MQTT_INGESTION_WORKERS", "2")
    try:
        main._mqtt_ingestion_worker_count()
    except RuntimeError as exc:
        assert "reserved API database pool budget" in str(exc)
    else:
        raise AssertionError("worker configuration exceeded the available API pool budget")


def test_consumer_rejects_worker_count_above_shared_api_pool_budget():
    from backend.app.main import TelemetryIn
    try:
        make_consumer(lambda _payload: True, telemetry_model=TelemetryIn, worker_count=3)
    except ValueError as exc:
        assert "reserved API pool budget" in str(exc)
    else:
        raise AssertionError("unbounded MQTT worker count unexpectedly accepted")


def test_wire_schema_scopes_topics_and_requires_stable_message_and_batch_ids():
    body = make_payload()
    batch_id = str(uuid4())
    envelope = {"schema_version": 1, "batch_id": batch_id,
        "message_id": body["message_id"], "telemetry": body}
    parsed_batch, parsed_mid, parsed_payload = validate_telemetry_envelope(envelope)
    assert (parsed_batch, parsed_mid, parsed_payload) == (batch_id, body["message_id"], body)
    assert parse_topic(topic_for(*IDENTITY, "telemetry"), "telemetry") == IDENTITY
    for malformed in ({**envelope, "message_id": str(uuid4())}, {**envelope, "unexpected": True},
                      {**envelope, "schema_version": True}):
        try: validate_telemetry_envelope(malformed)
        except ValueError: pass
        else: raise AssertionError("malformed envelope unexpectedly accepted")
