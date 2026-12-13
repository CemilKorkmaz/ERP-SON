from __future__ import annotations

import hashlib
import json
import queue
import threading
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest
from pydantic import ValidationError
from sqlalchemy import delete

from backend.app import main


IDENTITY = {"tenant_id": "demo-tenant", "factory_id": "demo-factory", "gateway_id": "demo-gateway"}
OTHER_IDENTITY = {
    "tenant_id": "other-demo-tenant",
    "factory_id": "other-demo-factory",
    "gateway_id": "other-demo-gateway",
}


class _Alive:
    def is_alive(self) -> bool:
        return True


def _evidence_payload(message_ids: list[str], **overrides) -> dict:
    body = {**IDENTITY, "message_ids": message_ids}
    body.update(overrides)
    return body


def test_mqtt_health_route_is_cloud_test_only_and_reports_bounded_consumer(monkeypatch):
    client = TestClient(main.app)
    reset_path = "/health/mqtt-ingestion/synthetic-ack-trace/reset"
    assert client.get("/health/mqtt-ingestion").status_code == 404
    assert client.post(reset_path).status_code == 404

    token = "phase252-health-route-token-that-is-long-enough"
    monkeypatch.setenv("ERPSON_MQTT_TEST_EVIDENCE_TOKEN", token)
    monkeypatch.setattr(main, "APP_ENV", "cloud_test")
    assert client.get("/health/mqtt-ingestion").status_code == 404
    assert client.get("/health/mqtt-ingestion",
        headers={"X-ERPSON-MQTT-Test-Token": "wrong-token"}).status_code == 404
    assert client.post(reset_path).status_code == 404
    assert client.post(reset_path,
        headers={"X-ERPSON-MQTT-Test-Token": "wrong-token"}).status_code == 404
    monkeypatch.setattr(main, "_current_runtime_role_session_count", lambda connection=None: 2)
    work_queue = queue.Queue()
    work_queue.put(object())
    consumer = SimpleNamespace(
        _metrics_lock=threading.Lock(),
        metrics={"received": 4, "accepted": 3, "worker_count": 2, "test_boolean": True},
        connected=threading.Event(),
        _queue=work_queue,
        _workers=[_Alive(), _Alive()],
        network=SimpleNamespace(thread=_Alive()),
        _connect_reason_code=0,
        _subscribe_reason_codes=(0,),
        persist_batch=main.persist_batch_sync,
        diagnostic_snapshot=lambda: {
            "sampled_unix_seconds": 1_800_000_000.0,
            "synthetic_ack_stage_trace": {"enabled": True, "message_limit": 128,
                "event_limit_per_message": 12, "captured_message_count": 1,
                "records": [{"message_id_sha256": "a" * 64, "events": [
                    {"event": "consumer_ack_publish_returned", "monotonic_ns": 1,
                        "sampled_unix_seconds": 1_800_000_000.0, "paho_return_code": 0}]}]},
            "metrics": {"received": 4, "accepted": 3, "worker_count": 2,
                "worker_active": 0, "worker_batches_started": 0,
                "worker_batches_completed": 0, "persist_batch_count": 0,
                "persist_message_count": 0, "persist_failure_count": 0},
            "worker_activity": {"batches_started": 0, "batches_completed": 0,
                "active_workers": 0, "seconds_since_last_batch_started": None,
                "seconds_since_last_batch_completed": None},
            "persistence_timing": {"batch_wall_ms": {"count": 0,
                "total": None, "p50": None, "p95": None, "max": None}},
            "persistence_timing_window_batches": 0,
        },
        reset_synthetic_ack_stage_trace=lambda: {"enabled": True,
            "message_limit": 128, "event_limit_per_message": 12,
            "cleared_message_count": 1, "cleared_event_count": 3},
    )
    consumer.connected.set()
    monkeypatch.setattr(main, "mqtt_ingestion_consumer", consumer)

    response = client.get("/health/mqtt-ingestion",
        headers={"X-ERPSON-MQTT-Test-Token": token})
    assert response.status_code == 200
    evidence = response.json()
    assert evidence["enabled"] is True
    assert evidence["connected"] is True
    assert evidence["queue_size"] == 1
    assert evidence["unfinished_tasks"] == 1
    assert evidence["worker_count"] == evidence["workers_alive"] == 2
    assert evidence["network_loop_alive"] is True
    assert evidence["shared_api_mqtt_engine"] is True
    assert evidence["current_runtime_role_sessions"] == 2
    assert evidence["sampled_unix_seconds"] == 1_800_000_000.0
    assert evidence["synthetic_ack_stage_trace"]["captured_message_count"] == 1
    assert evidence["synthetic_ack_stage_trace"]["records"][0]["message_id_sha256"] == "a" * 64
    assert evidence["pool_size"] == main.POOL_SIZE
    assert evidence["max_overflow"] == main.MAX_OVERFLOW
    assert evidence["metrics"] == {"received": 4, "accepted": 3, "worker_count": 2,
        "worker_active": 0, "worker_batches_started": 0,
        "worker_batches_completed": 0, "persist_batch_count": 0,
        "persist_message_count": 0, "persist_failure_count": 0}
    assert evidence["worker_activity"]["active_workers"] == 0
    assert evidence["persistence_timing"]["batch_wall_ms"]["p50"] is None
    assert evidence["persistence_timing_window_batches"] == 0

    reset_response = client.post(reset_path,
        headers={"X-ERPSON-MQTT-Test-Token": token})
    assert reset_response.status_code == 200
    assert reset_response.json() == {"enabled": True, "message_limit": 128,
        "event_limit_per_message": 12, "cleared_message_count": 1,
        "cleared_event_count": 3}
    consumer.reset_synthetic_ack_stage_trace = lambda: {"enabled": False,
        "message_limit": 128, "event_limit_per_message": 12,
        "cleared_message_count": 0, "cleared_event_count": 0}
    assert client.post(reset_path,
        headers={"X-ERPSON-MQTT-Test-Token": token}).status_code == 503


def test_mqtt_evidence_request_keeps_batch_bound_below_postgres_parameter_limit():
    valid_ids = [str(uuid.uuid4()) for _ in range(main.MQTT_EVIDENCE_MAX_IDS)]
    request = main.MqttEvidenceRequest.model_validate({**IDENTITY, "message_ids": valid_ids})
    assert len(request.message_ids) == main.MQTT_EVIDENCE_MAX_IDS

    with pytest.raises(ValidationError):
        main.MqttEvidenceRequest.model_validate({**IDENTITY,
            "message_ids": valid_ids + [str(uuid.uuid4())]})


def test_mqtt_evidence_route_gates_access_and_returns_scoped_hash_only_evidence(monkeypatch):
    client = TestClient(main.app)
    message_id = str(uuid.uuid4())
    other_message_id = str(uuid.uuid4())
    machine_id = str(uuid.uuid4())
    token = "phase252-route-test-token-that-is-long-enough"
    values = {"private_route_test_value": 98765.4321}
    now = datetime.now(timezone.utc)
    since = (now - timedelta(seconds=1)).isoformat()
    ids = [message_id, other_message_id]
    body = _evidence_payload(ids, include_snapshots=True,
        include_recent_identity_rows=True, since_utc=since)

    # Route remains hidden outside the cloud-test process, even with a token configured.
    monkeypatch.setenv("ERPSON_MQTT_TEST_EVIDENCE_TOKEN", token)
    assert client.post("/health/mqtt-ingestion/evidence", json=body).status_code == 404

    monkeypatch.setattr(main, "APP_ENV", "cloud_test")
    monkeypatch.setattr(main, "_mqtt_gateway_config", lambda: ({
        "demo-tenant/demo-factory/demo-gateway": "unused-test-token",
    }, {}))
    monkeypatch.setattr(main, "_current_runtime_role_session_count", lambda connection=None: 3)
    monkeypatch.setattr(main, "mqtt_ingestion_consumer", SimpleNamespace(
        persist_batch=main.persist_batch_sync))

    assert client.post("/health/mqtt-ingestion/evidence", json=body).status_code == 404
    assert client.post("/health/mqtt-ingestion/evidence", json=body,
        headers={"X-ERPSON-MQTT-Test-Token": "wrong-token"}).status_code == 404
    assert client.post("/health/mqtt-ingestion/evidence",
        json={**body, "tenant_id": OTHER_IDENTITY["tenant_id"],
              "factory_id": OTHER_IDENTITY["factory_id"],
              "gateway_id": OTHER_IDENTITY["gateway_id"]},
        headers={"X-ERPSON-MQTT-Test-Token": token}).status_code == 404
    assert client.post("/health/mqtt-ingestion/evidence",
        json=_evidence_payload([message_id, message_id]),
        headers={"X-ERPSON-MQTT-Test-Token": token}).status_code == 422
    assert client.post("/health/mqtt-ingestion/evidence",
        json=_evidence_payload([message_id], include_recent_identity_rows=True),
        headers={"X-ERPSON-MQTT-Test-Token": token}).status_code == 422

    own_machine = main.Machine(
        id=machine_id, tenant_id=IDENTITY["tenant_id"], factory_id=IDENTITY["factory_id"],
        gateway_id=IDENTITY["gateway_id"], name="Phase 2.5.2 API route test machine",
        machine_type="test",
    )
    own_telemetry = main.Telemetry(
        message_id=message_id, tenant_id=IDENTITY["tenant_id"],
        factory_id=IDENTITY["factory_id"], gateway_id=IDENTITY["gateway_id"],
        machine_id=machine_id, timestamp=now, gateway_received_at=now, received_at=now,
        source="simulation", quality="GOOD", values_json=values,
    )
    own_receipt = main.TelemetryIngestionReceipt(
        message_id=message_id, tenant_id=IDENTITY["tenant_id"],
        factory_id=IDENTITY["factory_id"], gateway_id=IDENTITY["gateway_id"],
        payload_hash=hashlib.sha256(b"route-test-payload").hexdigest(), disposition="inserted",
        accepted_at=now,
    )
    own_snapshot = main.MachineLatestValue(
        tenant_id=IDENTITY["tenant_id"], factory_id=IDENTITY["factory_id"],
        gateway_id=IDENTITY["gateway_id"], machine_id=machine_id, timestamp=now,
        message_id=message_id, quality="GOOD", source="simulation", values_json=values,
    )
    other_telemetry = main.Telemetry(
        message_id=other_message_id, tenant_id=OTHER_IDENTITY["tenant_id"],
        factory_id=OTHER_IDENTITY["factory_id"], gateway_id=OTHER_IDENTITY["gateway_id"],
        machine_id="other-furnace-01", timestamp=now, gateway_received_at=now, received_at=now,
        source="simulation", quality="GOOD", values_json={"foreign": "not returned"},
    )
    other_receipt = main.TelemetryIngestionReceipt(
        message_id=other_message_id, tenant_id=OTHER_IDENTITY["tenant_id"],
        factory_id=OTHER_IDENTITY["factory_id"], gateway_id=OTHER_IDENTITY["gateway_id"],
        payload_hash=hashlib.sha256(b"foreign-route-test-payload").hexdigest(),
        disposition="inserted", accepted_at=now,
    )

    try:
        with main.SessionLocal() as db:
            db.add(own_machine)
            db.add_all([own_telemetry, own_receipt, own_snapshot, other_telemetry, other_receipt])
            db.commit()

        response = client.post("/health/mqtt-ingestion/evidence", json=body,
            headers={"X-ERPSON-MQTT-Test-Token": token})
        assert response.status_code == 200, response.text
        result = response.json()
        own_hash = hashlib.sha256(message_id.encode()).hexdigest()
        other_hash = hashlib.sha256(other_message_id.encode()).hexdigest()
        values_hash = hashlib.sha256(json.dumps(values, sort_keys=True,
            separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        assert result["api_process_id"] > 0
        assert result["shared_api_mqtt_engine"] is True
        assert result["current_runtime_role_sessions"] == 3
        query_timing = result["database_evidence_query_ms"]
        assert set(query_timing) == {"telemetry", "receipts", "total"}
        assert all(isinstance(value, (int, float)) and not isinstance(value, bool)
            and value >= 0 for value in query_timing.values())
        assert query_timing["total"] == round(
            query_timing["telemetry"] + query_timing["receipts"], 3)
        assert result["records"] == {
            own_hash: {"telemetry_rows": 1, "receipt_rows": 1},
            other_hash: {"telemetry_rows": 0, "receipt_rows": 0},
        }
        assert result["snapshots"][machine_id] == {
            "message_id_sha256": own_hash,
            "timestamp": now.isoformat().replace("+00:00", "Z"),
            "values_sha256": values_hash,
        }
        assert own_hash in result["recent_telemetry_ids_sha256"]
        assert own_hash in result["recent_receipt_ids_sha256"]
        assert other_hash not in result["recent_telemetry_ids_sha256"]
        assert other_hash not in result["recent_receipt_ids_sha256"]
        rendered = response.text
        for private_value in (message_id, other_message_id, "98765.4321", "not returned"):
            assert private_value not in rendered
    finally:
        with main.SessionLocal() as db:
            db.execute(delete(main.MachineLatestValue).where(
                main.MachineLatestValue.tenant_id == IDENTITY["tenant_id"],
                main.MachineLatestValue.machine_id == machine_id))
            db.execute(delete(main.TelemetryIngestionReceipt).where(
                main.TelemetryIngestionReceipt.message_id.in_(ids)))
            db.execute(delete(main.Telemetry).where(main.Telemetry.message_id.in_(ids)))
            db.execute(delete(main.Machine).where(main.Machine.id == machine_id))
            db.commit()
