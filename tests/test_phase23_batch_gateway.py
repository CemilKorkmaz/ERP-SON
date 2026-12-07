import json
import sqlite3
import uuid
from datetime import datetime, timezone
from fastapi.testclient import TestClient

from backend.app.main import app, SessionLocal, Telemetry, MachineLatestValue
from gateway.core import StoreAndForward
from sqlalchemy import select

client = TestClient(app)
HEADERS = {"X-Gateway-Token": "demo-gateway-token"}

def item(mid=None, timestamp="2026-01-01T10:30:00Z", temp=741.0):
    return {"schema_version": 1, "message_id": mid or str(uuid.uuid4()), "tenant_id": "demo-tenant",
            "factory_id": "demo-factory", "gateway_id": "demo-gateway", "machine_id": "furnace-melt-01",
            "timestamp": timestamp, "source": "simulation", "quality": "GOOD",
            "values": {"temperature_actual": temp, "temperature_target": 750, "alarm_active": False}}

def test_a_batch_ack_exact_duplicate_and_conflicting_message_id():
    first = item()
    duplicate = dict(first)
    conflict = item(first["message_id"], temp=999)
    response = client.post("/api/telemetry/ingest/batch", json={"messages": [first, duplicate, conflict]}, headers=HEADERS)
    assert response.status_code == 200
    result = response.json()["results"]
    assert [r["status"] for r in result] == ["inserted", "duplicate", "rejected"]
    assert [r["accepted"] for r in result] == [True, True, False]
    with SessionLocal() as db:
        assert len(db.scalars(select(Telemetry).where(Telemetry.message_id == first["message_id"])).all()) == 1

def test_b_batch_scope_and_legacy_single_route_compatibility():
    a, b = item(), item()
    b["gateway_id"] = "some-other-gateway"
    assert client.post("/api/telemetry/ingest/batch", json={"messages": [a, b]}, headers=HEADERS).status_code == 422
    legacy = client.post("/api/telemetry/ingest", json=item(), headers=HEADERS)
    assert legacy.status_code == 200 and legacy.json()["accepted"] is True

def test_c_older_message_cannot_replace_machine_latest_snapshot():
    newer = item(timestamp="2026-12-01T10:00:00Z", temp=812)
    older = item(timestamp="2026-11-01T10:00:00Z", temp=500)
    assert client.post("/api/telemetry/ingest/batch", json={"messages": [newer, older]}, headers=HEADERS).status_code == 200
    with SessionLocal() as db:
        snapshot = db.get(MachineLatestValue, ("demo-tenant", "furnace-melt-01"))
        assert snapshot.message_id == newer["message_id"]
        assert snapshot.values_json["temperature_actual"] == 812

def test_d_old_gateway_sqlite_rows_survive_additive_migration(tmp_path):
    path = tmp_path / "old.sqlite3"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE outbound(message_id TEXT PRIMARY KEY,payload TEXT NOT NULL,created_at TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT)")
    payload = item()
    db.execute("INSERT INTO outbound(message_id,payload,created_at) VALUES(?,?,?)", (payload["message_id"], json.dumps(payload), datetime.now(timezone.utc).isoformat()))
    db.commit(); db.close()
    store = StoreAndForward(str(path))
    assert store.count() == 1 and store.pending()[0][0] == payload["message_id"]
    live = item(timestamp=datetime.now(timezone.utc).isoformat())
    live_id = store.enqueue(live)
    assert {mid for mid, _ in store.pending_fair(2)} == {payload["message_id"], live_id}
    store.close()

def test_e_permanent_rejection_is_retained_and_reprocessable(tmp_path):
    store = StoreAndForward(str(tmp_path / "queue.sqlite3"))
    payload = item(); mid = store.enqueue(payload)
    store.failed(mid, "temporary")
    assert store.count() == 1 and store.pending() == []  # backoff retains, but does not immediately resend
    store.failed(mid, "permanent", permanent=True)
    assert store.metrics()["error_queue"] == 1 and store.count() == 0
    assert store.requeue_errors() == 1 and store.count() == 1
    store.close()

def test_f_gateway_batch_requires_authentication():
    assert client.post("/api/telemetry/ingest/batch", json={"messages": [item()]}).status_code == 401

def test_g_batch_size_is_capped_at_500():
    response = client.post("/api/telemetry/ingest/batch", json={"messages": [item()] * 501}, headers=HEADERS)
    assert response.status_code == 422

def test_gateway_heartbeat_is_authenticated_and_dashboard_scoped():
    body = {"tenant_id": "demo-tenant", "factory_id": "demo-factory", "gateway_id": "demo-gateway",
            "pending_count": 12, "live_pending": 4, "history_pending": 7, "error_queue": 1}
    assert client.post("/api/gateway/heartbeat", json=body).status_code == 401
    assert client.post("/api/gateway/heartbeat", json=body, headers=HEADERS).json()["accepted"] is True
    result = client.get("/api/gateway/health", headers={"Authorization": "Bearer demo-viewer-token"})
    assert result.status_code == 200
    row = next(r for r in result.json() if r["gateway_id"] == "demo-gateway")
    assert row["pending_count"] == 12 and row["details"]["error_queue"] == 1
