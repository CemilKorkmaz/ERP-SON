import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from gateway.core import StoreAndForward
from gateway_backlog_harness import timing_aggregates


def test_audit_monotonic_migration_and_source_read_witness(tmp_path):
    path = tmp_path / "legacy-audit.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE gateway_audit (event_id INTEGER PRIMARY KEY AUTOINCREMENT, "
                   "event TEXT NOT NULL, message_id TEXT NOT NULL, recorded_at REAL NOT NULL)")
        db.execute("INSERT INTO gateway_audit(event,message_id,recorded_at) VALUES('old','private-old-id',1)")

    store = StoreAndForward(str(path), audit_enabled=True)
    try:
        payload = {"message_id": "private-live-id", "machine_id": "private-machine",
                   "timestamp": datetime.now(timezone.utc).isoformat()}
        store.source_read(payload)
        store.enqueue(payload)
        assert len(store.claim("live", 1, "test-worker")) == 1
        columns = {row[1] for row in store.db.execute("PRAGMA table_info(gateway_audit)")}
        assert "monotonic_ns" in columns
        rows = store.db.execute("SELECT event,monotonic_ns FROM gateway_audit WHERE message_id=?",
                                ("private-live-id",)).fetchall()
        assert {row[0] for row in rows} >= {"source_read", "generated", "lane_assigned_live", "claimed"}
        assert all(isinstance(row[1], int) and row[1] >= 0 for row in rows)
    finally:
        store.close()


def test_timing_aggregates_use_monotonic_stages_and_return_only_aggregates():
    message_id = "private-message-id"
    events = [
        ("source_read", 1_000_000_000),
        ("generated", 2_000_000_000),
        ("lane_transition_superseded_to_history", 3_000_000_000),
        ("claimed", 5_000_000_000),
        ("lane_claimed_history", 5_000_000_000),
        ("http_request_started", 6_000_000_000),
        ("http_response_received", 16_000_000_000),
        ("sqlite_ack_commit_complete", 17_000_000_000),
    ]
    snapshot = {"timing_audit": [{"event": event, "message_id": message_id,
                                  "recorded_at": 1.0,
                                  "monotonic_ns": stamp} for event, stamp in events]}
    report = timing_aggregates(snapshot)
    assert report["demoted_message_count"] == 1
    assert report["delivery_claimed_by_lane"] == {"live": 0, "history": 1}
    assert report["delays"]["over_10s"] == 1
    assert report["stages"]["source_to_ack_ms"]["max"] == 16_000.0
    assert message_id not in repr(report)
