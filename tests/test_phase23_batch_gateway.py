import json
import sqlite3
import uuid
from datetime import datetime, timezone, timedelta
from fastapi.testclient import TestClient

from backend.app import main
from backend.app.main import app, SessionLocal, Telemetry, MachineLatestValue, Hub
from gateway.core import StoreAndForward, HttpDelivery
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
import pytest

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

@pytest.fixture
def snapshot_sessions(tmp_path, monkeypatch):
    # Earlier tests can already have newer readings for the shared demo furnace.
    engine = create_engine(f"sqlite:///{(tmp_path / 'snapshot.db').as_posix()}")
    try:
        main.Base.metadata.create_all(engine)
        sessions = sessionmaker(bind=engine, expire_on_commit=False)
        monkeypatch.setattr(main, "SessionLocal", sessions)
        main.ensure_local_demo_seed()
        yield sessions
    finally:
        engine.dispose()


def test_c_older_message_cannot_replace_machine_latest_snapshot(snapshot_sessions):
    newer = item(timestamp="2026-12-01T10:00:00Z", temp=812)
    older = item(timestamp="2026-11-01T10:00:00Z", temp=500)
    assert client.post("/api/telemetry/ingest/batch", json={"messages": [newer, older]}, headers=HEADERS).status_code == 200
    with snapshot_sessions() as db:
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
    assert store.metrics()["error_queue"] == 1 and store.count() == 1  # retained, only blocked from automatic retry
    assert store.pending() == []
    assert store.requeue_errors() == 1 and store.count() == 1 and store.pending()
    store.close()

def test_f_gateway_batch_requires_authentication():
    assert client.post("/api/telemetry/ingest/batch", json={"messages": [item()]}).status_code == 401

def test_http_500_failure_is_categorized_without_echoing_database_error(caplog, monkeypatch):
    import logging
    class DriverError(Exception):
        sqlstate = "40P01"
    class DatabaseError(Exception):
        orig = DriverError("DSN=DO_NOT_LEAK secret=DO_NOT_LEAK")
    def fail_persist(_payloads):
        raise DatabaseError("request payload DO_NOT_LEAK")
    monkeypatch.setattr(main,"persist_batch_sync",fail_persist)
    caplog.set_level(logging.ERROR,logger="erp.telemetry.ingestion")
    response=client.post("/api/telemetry/ingest/batch",json={"messages":[item()]},headers=HEADERS)
    assert response.status_code==500
    detail=response.json()["detail"]
    assert detail["message"]=="Telemetry ingestion failed"
    assert detail["error_category"]=="deadlock"
    assert detail["failure_stage"]=="batch_persistence" and detail["sqlstate"]=="40P01"
    assert isinstance(detail["duration_ms"],(int,float))
    rendered="\n".join(record.message for record in caplog.records)
    assert "deadlock" in rendered and "40P01" in rendered
    assert "DO_NOT_LEAK" not in rendered+response.text


def test_g_batch_size_is_capped_at_500():
    response = client.post("/api/telemetry/ingest/batch", json={"messages": [item()] * 501}, headers=HEADERS)
    assert response.status_code == 422

def test_3500_history_rows_remain_while_latest_per_machine_is_claimed_once(tmp_path):
    store = StoreAndForward(str(tmp_path / "backlog.sqlite3"))
    base = datetime.now(timezone.utc) - timedelta(days=1)
    rows=[]
    for i in range(3500):
        row=item(timestamp=(base+timedelta(milliseconds=i)).isoformat())
        row["machine_id"]=["furnace-melt-01","furnace-hold-01","furnace-homo-01"][i%3]
        rows.append((row["message_id"],json.dumps(row),base.isoformat(),0,None,0.0,"history",None,None,0))
    with store.lock:
        store.db.executemany("INSERT INTO outbound(message_id,payload,created_at,attempts,last_error,retry_after,lane,lease_owner,lease_until,error_blocked) VALUES(?,?,?,?,?,?,?,?,?,?)",
            [(r[0],r[1],r[2],r[3],r[4],r[5],r[6],r[7],r[8],r[9]) for r in rows]);store.db.commit()
    live_ids=[]
    for machine in ("furnace-melt-01","furnace-hold-01","furnace-homo-01"):
        newest=item(timestamp=datetime.now(timezone.utc).isoformat());newest["machine_id"]=machine
        live_ids.append(store.enqueue(newest))
    live=store.claim("live",10,"live-1",lease_seconds=.05)
    assert {mid for mid,_ in live}==set(live_ids) and store.count()==3503
    assert store.claim("live",10,"live-2")==[]  # no duplicate concurrent claim
    import time as _time;_time.sleep(.06)
    recovered=store.claim("live",10,"live-2")
    assert {mid for mid,_ in recovered}==set(live_ids)
    assert not store.acknowledged(live_ids[0],worker_id="live-1")
    assert store.acknowledged(live_ids[0],worker_id="live-2")
    assert store.count()==3502 and len(store.claim("history",100,"history-1"))==100
    store.close()

def test_mqtt_batch_ack_durably_reconciles_valid_ids_with_ordered_audit(tmp_path):
    store = StoreAndForward(str(tmp_path / "mqtt-batch-ack.sqlite3"), audit_enabled=True)
    ids = [store.enqueue(item(timestamp=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat()))
           for _ in range(4)]
    claimed = store.claim("history", 4, "mqtt-owner")
    assert {mid for mid, _payload in claimed} == set(ids)
    evidence = [(mid, {"committed_at": datetime.now(timezone.utc).isoformat(),
        "application_ack_received_monotonic_ns": 123456789,
        "application_ack_latency_ms": 12.5, "duplicate": False}) for mid in ids]
    assert store.acknowledged_batch(evidence, worker_id="mqtt-owner") == set(ids)
    assert store.count() == 0
    events = store.db.execute(
        "SELECT event,message_id FROM gateway_audit WHERE message_id IN (%s) ORDER BY event_id" %
        ",".join("?" for _ in ids), ids).fetchall()
    for mid in ids:
        message_events = [event for event, event_mid in events if event_mid == mid]
        assert message_events.index("mqtt_application_ack_received") < message_events.index("sqlite_ack_commit_complete")
        assert message_events.index("acknowledged") < message_events.index("sqlite_ack_commit_complete")
    store.close()


def test_live_sender_finishes_while_history_http_request_is_slow(tmp_path):
    import time
    from concurrent.futures import ThreadPoolExecutor
    class Response:
        status_code=200;headers={}
        def __init__(self,ids):self.ids=ids
        def json(self):return {"results":[{"message_id":mid,"accepted":True,"duplicate":False,"status":"inserted"} for mid in self.ids],
            "accepted_count":len(self.ids),"rejected_count":0,"performance":{"persistence_ms":2,"db_execute_ms":1,"sql_statements":8}}
    class FakeClient:
        def post(self,url,json,headers):
            if json["messages"][0]["timestamp"] < (datetime.now(timezone.utc)-timedelta(seconds=30)).isoformat():time.sleep(.5)
            return Response([m["message_id"] for m in json["messages"]])
        def close(self):pass
    store=StoreAndForward(str(tmp_path/"independent.sqlite3"))
    old=item(timestamp=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat());store.enqueue(old)
    live=item(timestamp=datetime.now(timezone.utc).isoformat());store.enqueue(live)
    delivery=HttpDelivery(store,"http://example.invalid","test-token",max_concurrency=2)
    delivery.client=FakeClient()
    with ThreadPoolExecutor(max_workers=2) as pool:
        history=pool.submit(delivery.send_lane_once,"history")
        live_sender=pool.submit(delivery.send_lane_once,"live")
        assert live_sender.result(timeout=.25)==1
        assert history.result(timeout=2)==1
    assert store.count()==0
    store.close()

def test_transient_failures_never_drop_valid_queue_rows_after_attempt_limit(tmp_path):
    store=StoreAndForward(str(tmp_path/"retry.sqlite3"));mid=store.enqueue(item(timestamp=datetime.now(timezone.utc).isoformat()))
    for _ in range(25):store.failed(mid,"connection_reset",permanent=False)
    assert store.count()==1 and store.metrics()["error_queue"]==0
    store.close()

def test_batch_sql_statement_count_is_bounded_and_reports_timings():
    messages = [item(timestamp=f"2026-12-05T10:{i // 60:02d}:{i % 60:02d}Z", temp=700 + i) for i in range(40)]
    response = client.post("/api/telemetry/ingest/batch", json={"messages": messages}, headers=HEADERS)
    assert response.status_code == 200
    stats = response.json()["performance"]
    assert stats["sql_statements"] <= 10
    assert stats["executemany_calls"] == 2
    assert stats["db_transaction_ms"] >= 0 and stats["persistence_ms"] >= stats["db_transaction_ms"]

def test_websocket_fanout_rebinds_queue_when_embedded_event_loop_changes():
    import asyncio
    fanout=Hub();first_loop=None
    async def publish_and_yield(stop=False):
        nonlocal first_loop
        await fanout.publish({"type":"telemetry_batch","data":[]})
        await asyncio.sleep(0)
        if first_loop is None:first_loop=fanout.loop
        else:assert fanout.loop is not first_loop
        assert fanout.queue.qsize()==0 and fanout.worker is not None and not fanout.worker.done()
        if stop:await fanout.stop()
    asyncio.run(publish_and_yield())
    asyncio.run(publish_and_yield(stop=True))

def test_gateway_heartbeat_is_authenticated_and_dashboard_scoped():
    body = {"tenant_id": "demo-tenant", "factory_id": "demo-factory", "gateway_id": "demo-gateway",
            "pending_count": 12, "live_pending": 4, "history_pending": 7, "error_queue": 1}
    assert client.post("/api/gateway/heartbeat", json=body).status_code == 401
    assert client.post("/api/gateway/heartbeat", json=body, headers=HEADERS).json()["accepted"] is True
    result = client.get("/api/gateway/health", headers={"Authorization": "Bearer demo-viewer-token"})
    assert result.status_code == 200
    row = next(r for r in result.json() if r["gateway_id"] == "demo-gateway")
    assert row["pending_count"] == 12 and row["details"]["error_queue"] == 1
