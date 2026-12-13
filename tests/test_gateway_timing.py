import hashlib
import json
import sqlite3
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from gateway.core import HttpDelivery, StoreAndForward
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
        assert {"monotonic_ns", "duration_ms", "remote_utc"} <= columns
        rows = store.db.execute("SELECT event,monotonic_ns FROM gateway_audit WHERE message_id=?",
                                ("private-live-id",)).fetchall()
        assert {row[0] for row in rows} >= {"source_read", "generated", "lane_assigned_live", "claimed"}
        assert all(isinstance(row[1], int) and row[1] >= 0 for row in rows)
    finally:
        store.close()


def test_timing_aggregates_use_monotonic_stages_and_return_only_aggregates():
    message_id = "private-message-id"
    events = [
        ("source_sample_utc", 1_000_000_000),
        ("source_read", 1_000_000_000),
        ("gateway_received", 1_000_000_000),
        ("generated", 2_000_000_000),
        ("lane_transition_superseded_to_history", 3_000_000_000),
        ("claimed", 5_000_000_000),
        ("lane_claimed_history", 5_000_000_000),
        ("http_request_started", 6_000_000_000),
        ("http_response_received", 16_000_000_000),
        ("sqlite_ack_commit_complete", 17_000_000_000),
    ]
    snapshot = {"timing_audit": [{"event": event, "message_id": message_id,
                                  "recorded_at": 1.0, "remote_utc": "1969-12-31T23:59:45+00:00"
                                  if event == "source_sample_utc" else None,
                                  "monotonic_ns": stamp} for event, stamp in events]}
    report = timing_aggregates(snapshot)
    assert report["demoted_message_count"] == 1
    assert report["delivery_claimed_by_lane"] == {"live": 0, "history": 1}
    assert report["delays"]["over_10s"] == 1
    assert report["stages"]["gateway_source_read_to_ack_ms"]["max"] == 16_000.0
    assert report["stages"]["source_sample_to_ack_ms"]["max"] == 16_000.0
    assert message_id not in repr(report)


def test_recent_same_machine_events_keep_fifo_lane_and_active_lease(tmp_path):
    from datetime import timedelta
    from gateway.core import StoreAndForward
    from datetime import datetime, timezone
    import time

    store = StoreAndForward(str(tmp_path / "fifo-live.sqlite3"), audit_enabled=True)
    now = datetime.now(timezone.utc)
    first = {"message_id": "private-first", "machine_id": "private-machine",
             "timestamp": now.isoformat()}
    second = {"message_id": "private-second", "machine_id": "private-machine",
              "timestamp": (now + timedelta(seconds=1)).isoformat()}
    third = {"message_id": "private-third", "machine_id": "private-machine",
             "timestamp": (now + timedelta(seconds=2)).isoformat()}
    try:
        store.enqueue(first)
        time.sleep(.002)
        store.enqueue(second)
        assert [item[0] for item in store.pending_fair(10)] == ["private-first", "private-second"]
        claimed = store.claim("live", 1, "live-worker", lease_seconds=30)
        assert [item[0] for item in claimed] == ["private-first"]
        lease_before = store.db.execute("SELECT lease_owner,lease_until,lane FROM outbound WHERE message_id=?",
                                        ("private-first",)).fetchone()
        time.sleep(.002)
        store.enqueue(third)
        store.refresh_lanes(live_window_seconds=0)
        lease_after = store.db.execute("SELECT lease_owner,lease_until,lane FROM outbound WHERE message_id=?",
                                       ("private-first",)).fetchone()
        assert lease_after == lease_before
        assert store.metrics()["live_pending"] == 3
        assert [item[0] for item in store.pending_fair(10)] == ["private-second", "private-third"]
        assert [item[0] for item in store.claim("live", 10, "next-worker")] == ["private-second", "private-third"]
    finally:
        store.close()


def test_timing_aggregates_report_negative_cross_clock_stamps_without_clamping():
    events = [
        {"event": "source_sample_utc", "message_id": "private-clock-id", "recorded_at": 2.0,
         "monotonic_ns": 1_000_000_000, "remote_utc": "1970-01-01T00:00:03+00:00"},
        {"event": "gateway_received", "message_id": "private-clock-id", "recorded_at": 2.0,
         "monotonic_ns": 1_000_000_000},
        {"event": "source_read", "message_id": "private-clock-id", "recorded_at": 2.0,
         "monotonic_ns": 1_000_000_000},
    ]
    report = timing_aggregates({"timing_audit": events})
    assert report["clock_or_stamp_anomaly_count"] == 1
    assert report["stages"]["source_sample_to_gateway_receive_ms"]["count"] == 0
    assert report["clock_uncertainty_ms"] is None
    assert "private-clock-id" not in repr(report)


def test_source_read_manifest_is_independent_valid_jsonl_before_enqueue(tmp_path):
    manifest = tmp_path / "live-source-manifest.jsonl"
    queue = StoreAndForward(str(tmp_path / "live-source.sqlite3"), audit_enabled=True)
    try:
        values = {"temperature_actual": 735.4, "alarm_active": False}
        payload = {"message_id": "private-manifest-id", "machine_id": "private-machine",
                   "timestamp": datetime.now(timezone.utc).isoformat(), "values": values}
        queue.source_read(payload, str(manifest))
        records = [json.loads(line) for line in manifest.read_text().splitlines()]
        assert len(records) == 1
        assert records[0]["message_id"] == "private-manifest-id"
        expected_values = json.dumps(values, sort_keys=True, separators=(",", ":"), allow_nan=False)
        assert records[0]["values_sha256"] == hashlib.sha256(expected_values.encode()).hexdigest()
        assert queue.count() == 0  # manifest witness precedes durable enqueue
        queue.enqueue(payload)
        assert queue.count() == 1
    finally:
        queue.close()


def test_http_pool_sampler_records_a_contended_request_without_payloads(tmp_path):
    import time
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class SlowHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers.get("content-length", "0"))))
            time.sleep(0.5)
            body = json.dumps({"results": [{"message_id": item["message_id"], "accepted": True,
                "duplicate": False, "status": "inserted"} for item in request["messages"]],
                "performance": {}}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHandler)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    store = StoreAndForward(str(tmp_path / "pool-contention.sqlite3"), audit_enabled=True)
    delivery = HttpDelivery(store, f"http://127.0.0.1:{server.server_port}", "test-token",
        batch_size=1, max_concurrency=2, max_connections=1, keepalive_connections=1,
        run_id="0123456789ab")
    try:
        # Deliberately constrain the private test pool below the Gateway's normal minimum so
        # one real HTTP request must wait behind another and exercise the sampled queue path.
        delivery._pool_object()._max_connections = 1
        for message_id in ("private-pool-one", "private-pool-two"):
            store.enqueue({"message_id": message_id, "timestamp": datetime.now(timezone.utc).isoformat()})
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(delivery.send_lane_once, "live") for _ in range(2)]
            assert [future.result(timeout=3) for future in futures] == [1, 1]
        rows = store.db.execute("SELECT message_id,context_json FROM gateway_audit "
            "WHERE event='http_request_started'").fetchall()
        observations = {message_id: json.loads(context_json or "{}") for message_id, context_json in rows}
        assert len(observations) == 2
        queued = [item for item in observations.values()
                  if item.get("pool_wait_observation") in {
                      "queued_then_assigned", "queued_assignment_not_sampled"}]
        assert queued, observations
        assert max(item.get("pool_wait_upper_bound_ms") or 0 for item in queued) > 100
        encoded_contexts = json.dumps(list(observations.values()))
        assert "private-pool-one" not in encoded_contexts
        assert "private-pool-two" not in encoded_contexts
    finally:
        delivery.close()
        store.close()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=1)


def test_live_ack_turn_waits_for_older_claim_ticket():
    delivery = object.__new__(HttpDelivery)
    delivery._live_ack_condition = threading.Condition()
    delivery._live_ack_tickets = [("2026-12-05T00:00:00+00:00", "older"),
                                  ("2026-12-05T00:00:01+00:00", "newer")]
    newer_finished = threading.Event()
    newer_ticket = ("2026-12-05T00:00:01+00:00", "newer")

    def finish_newer():
        delivery._wait_live_ack_turn(newer_ticket)
        newer_finished.set()
        delivery._finish_live_ack_turn(newer_ticket)

    worker = threading.Thread(target=finish_newer)
    worker.start()
    assert not newer_finished.wait(0.05)
    delivery._finish_live_ack_turn(("2026-12-05T00:00:00+00:00", "older"))
    assert newer_finished.wait(1)
    worker.join(timeout=1)
    assert not worker.is_alive()
    assert delivery._live_ack_tickets == []
