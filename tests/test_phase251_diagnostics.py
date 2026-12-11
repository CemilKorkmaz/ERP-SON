from contextlib import closing
import json
import threading
import time

import pytest

from tests.integration.test_gateway_cloud_backlog import (
    _arm_control_fault,
    _control_fault_hold_count,
    _control_fault_snapshot,
    _hold_control_fault,
    _release_control_fault,
    _gateway_log_summary,
    _mqtt_summary_before_http,
    _mqtt_readonly_diagnostic_snapshot,
    _runtime_db_diagnostic_snapshot,
    _write_phase251_diagnostics,
)


@pytest.mark.parametrize("stage", ["persist", "ack"])
def test_targeted_fault_holds_retries_until_atomic_release_and_disarm(stage):
    lock = threading.Lock()
    control = {"pause_persist": False, "pause_ack": False,
        "persist_entered": threading.Event(), "persist_release": threading.Event(),
        "persist_target": None, "persist_hold_count": 0, "persist_batch_target": None,
        "ack_entered": threading.Event(), "ack_release": threading.Event(),
        "ack_target": None, "ack_hold_count": 0}
    completed = []
    done_events = [threading.Event(), threading.Event()]

    def run_targeted_delivery(index, batch_id=None):
        held = _hold_control_fault(control, lock, stage, "same-message-id", batch_id)
        completed.append(held)
        done_events[index].set()

    _arm_control_fault(control, lock, stage)
    try:
        first = threading.Thread(target=run_targeted_delivery, args=(0, "batch-a"), daemon=True)
        first.start()
        assert control[f"{stage}_entered"].wait(2)
        second = threading.Thread(target=run_targeted_delivery, args=(1, "batch-b"), daemon=True)
        second.start()
        deadline = time.monotonic() + 2
        while _control_fault_hold_count(control, lock, stage) < 2 and time.monotonic() < deadline:
            time.sleep(.005)
        assert _control_fault_hold_count(control, lock, stage) == 2
        assert not done_events[0].is_set() and not done_events[1].is_set()
        assert not _hold_control_fault(control, lock, stage, "unrelated-message-id")
        assert control[f"{stage}_target"] == "same-message-id"
        _release_control_fault(control, lock, stage)
        first.join(timeout=2); second.join(timeout=2)
        assert not first.is_alive() and not second.is_alive()
        assert completed == [True, True]
        assert control[f"pause_{stage}"] is False
        assert control[f"{stage}_release"].is_set()
        assert _control_fault_snapshot(control, lock)[stage] == {
            "armed": False, "target_hold_count": 2, "release_set": True}
        assert not _hold_control_fault(control, lock, stage, "same-message-id")
        assert _control_fault_hold_count(control, lock, stage) == 2
    finally:
        _release_control_fault(control, lock, stage)


def test_mqtt_summary_preserves_set_based_audit_and_sender_codes_before_http():
    summary = _mqtt_summary_before_http({
        "metrics": {"pending": 0, "in_flight": 0},
        "audit": {"generated_ids": {"id-1", "id-2"}, "acknowledged_ids": {"id-1", "id-2"},
            "retry_count": 3, "duplicate_count": 1, "duplicate_enqueue_count": 0}},
        {"categories": {"gateway_mqtt_failure": [{"exception_class": "MqttPublishFailure",
            "source_exception_class": "OSError", "paho_return_code": 4,
            "paho_return_symbol": "CONN_REFUSED"}]}},
        consumer_metrics={"persisted": 2}, consumer_queue_size=0, consumer_unfinished_tasks=0,
        consumer_connected=True)
    assert summary["durable_generated_ids"] == summary["acknowledged_ids"] == 2
    assert summary["retry_events"] == 3
    assert summary["sender_exception_classes"] == ["MqttPublishFailure", "OSError"]
    assert summary["paho_return_codes"] == [4]
    assert summary["paho_return_symbols"] == ["CONN_REFUSED"]
    assert summary["consumer"]["unfinished_tasks"] == 0


def test_phase251_diagnostic_artifacts_are_bounded_safe_json_and_markdown(tmp_path, monkeypatch):
    monkeypatch.setenv("ERPSON_PHASE251_DIAGNOSTICS_DIR", str(tmp_path))
    payload = {
        "tested_commit": "deadbeef",
        "scenario_reached": "http_comparator_healthy_delivery",
        "primary_failure": "http_acknowledgements_below_12_source_ids_within_25s",
        "cleanup_status": "pending_pre_teardown",
        "queue": {"pending": 10, "history_pending": 0},
        "gateway_token_configured": True,
        "raw_dsn": "postgresql://user:password@example.invalid/db",
        "authorization": "Bearer must-not-appear",
        "failure_note": "connect password=hunter2 bearer also-must-not-appear",
    }
    json_path, markdown_path = _write_phase251_diagnostics(payload)

    rendered_json = open(json_path, encoding="utf-8").read()
    rendered_markdown = open(markdown_path, encoding="utf-8").read()
    saved = json.loads(rendered_json)
    assert saved["gateway_token_configured"] is True
    assert "raw_dsn" not in saved and "authorization" not in saved
    assert "example.invalid" not in rendered_json and "hunter2" not in rendered_json
    assert "must-not-appear" not in rendered_json and "also-must-not-appear" not in rendered_json
    assert rendered_markdown.startswith("# Phase 2.5.1 MQTT integration diagnostics")
    assert "must-not-appear" not in rendered_markdown


def test_mqtt_diagnostic_snapshot_uses_readonly_aggregate_and_closes_connection(tmp_path):
    path = tmp_path / "gateway.sqlite"
    import sqlite3
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript("""
            CREATE TABLE outbound(message_id TEXT, lane TEXT, error_blocked INTEGER,
                lease_until REAL, created_at TEXT, retry_after REAL, lease_owner TEXT);
            CREATE TABLE error_queue(id INTEGER PRIMARY KEY);
            CREATE TABLE gateway_audit(event TEXT, message_id TEXT);
            INSERT INTO outbound VALUES('one','live',0,0,'2026-12-05T00:00:00+00:00',0,NULL);
            INSERT INTO outbound VALUES('two','history',1,9999999999,'2026-12-05T00:00:01+00:00',0,'owner-two');
            INSERT INTO gateway_audit VALUES('generated','one');
            INSERT INTO gateway_audit VALUES('http_request_started','one');
            INSERT INTO gateway_audit VALUES('acknowledged','one');
            INSERT INTO gateway_audit VALUES('retry','two');
        """)

    snapshot = _mqtt_readonly_diagnostic_snapshot(path)
    assert snapshot["metrics"]["pending"] == 2
    assert snapshot["metrics"]["live_pending"] == 1
    assert snapshot["metrics"]["blocked_pending"] == 1
    assert snapshot["metrics"]["in_flight"] == 1
    assert snapshot["metrics"]["live_claimable"] == 1
    assert snapshot["metrics"]["all_claimable"] == 1
    assert snapshot["metrics"]["retry_deferred"] == 0
    assert snapshot["metrics"]["live_leased"] == 0
    assert snapshot["metrics"]["active_lease_owner_count"] == 1
    assert snapshot["metrics"]["max_remaining_lease_seconds"] > 0
    assert snapshot["audit"]["generated"]["unique_ids"] == 1
    assert snapshot["audit"]["http_request_started"]["events"] == 1
    assert snapshot["audit"]["acknowledged"]["unique_ids"] == 1
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        assert db.execute("SELECT count(*) FROM outbound").fetchone()[0] == 2


def test_runtime_db_snapshot_attributes_pool_opens_and_connection_limit_failures(tmp_path):
    path = tmp_path / "runtime-db.jsonl"
    events = [
        {"event": "database_connection_opened", "failure_stage": "pool_connect",
         "process_label": "phase242_soak_api", "duration_ms": 12.0},
        {"event": "database_connection_failure", "failure_stage": "pool_connect",
         "error_category": "postgres_connection_limit", "sqlstate": "53300",
         "failure_subtype": "postgres_connection_limit", "process_label": "phase242_soak_api",
         "exception_class": "TooManyConnections", "raw": "secret"},
    ]
    path.write_text("".join(json.dumps(item) + "\n" for item in events), encoding="utf-8")

    snapshot = _runtime_db_diagnostic_snapshot(path)
    assert snapshot["connection_opens_by_process"]["phase242_soak_api"] == 1
    assert snapshot["connection_failures"] == [{"failure_stage": "pool_connect",
        "error_category": "postgres_connection_limit", "sqlstate": "53300",
        "failure_subtype": "postgres_connection_limit", "process_label": "phase242_soak_api",
        "count": 1}]
    assert "secret" not in json.dumps(snapshot)


def test_gateway_log_summary_preserves_allowlisted_sender_exception_evidence(tmp_path):
    log = tmp_path / "gateway.log"
    log.write_text("""2026-12-05 ERROR gateway_sender_failed {"component":"gateway","operation":"send_lane_once","stage":"mqtt_publish","exception_class":"UnboundLocalError","source_function":"_send_batch_once","source_line":550,"primary":true,"fatal":true,"paho_return_code":15,"paho_return_symbol":"QUEUE_SIZE","payload":"never-copy-secret"}
2026-12-05 ERROR gateway_mqtt_failure {"component":"gateway","operation":"send_batch","stage":"mqtt_publish","exception_class":"MqttPublishFailure","source_exception_class":"OSError","source_function":"_send_batch_once","source_line":500,"primary":true,"recoverable":true,"paho_return_code":15,"paho_return_symbol":"QUEUE_SIZE","password":"never-copy-this"}
""", encoding="utf-8")

    summary = _gateway_log_summary(log)
    failed = summary["categories"]["gateway_sender_failed"][0]
    assert failed["exception_class"] == "UnboundLocalError"
    assert failed["source_function"] == "_send_batch_once"
    assert failed["source_line"] == 550
    assert failed["paho_return_symbol"] == "QUEUE_SIZE"
    publish = summary["categories"]["gateway_mqtt_failure"][0]
    assert publish["exception_class"] == "MqttPublishFailure"
    assert publish["source_exception_class"] == "OSError"
    assert publish["primary"] is True
    assert "never-copy" not in json.dumps(summary)


def test_gateway_log_summary_sanitizes_mqtt_sender_metrics(tmp_path):
    log = tmp_path / "gateway.log"
    log.write_text("gateway_metrics " + json.dumps({
        "pending": 969, "in_flight": 0, "unknown_token": "do-not-copy",
        "mqtt_delivery": {"application_ack": 60, "claimed_messages": 60,
            "transport_ready": True, "network_error_category": "OSError@send_packet:17",
            "secret": "password-value"},
        "mqtt_scheduler": {"loop_iterations": 12, "zero_ack_returns": 1,
            "last_send_exception_class": "RuntimeError", "sender_tasks": [
                {"name": "mqtt-sender", "done": False, "cancelled": False,
                 "exception_class": None, "secret": "do-not-copy"}]}}) + "\n", encoding="utf-8")

    summary = _gateway_log_summary(log)
    metrics = summary["categories"]["gateway_metrics"][0]
    assert metrics["stats"]["pending"] == 969
    assert metrics["mqtt_delivery"]["application_ack"] == 60
    assert metrics["mqtt_delivery"]["network_error_category"] == "OSError"
    assert metrics["mqtt_scheduler"]["last_send_exception_class"] == "RuntimeError"
    assert metrics["mqtt_scheduler"]["sender_tasks"] == [{"name": "mqtt-sender",
        "done": False, "cancelled": False, "exception_class": None}]
    assert "do-not-copy" not in json.dumps(summary)
    assert "password-value" not in json.dumps(summary)


def test_gateway_log_summary_returns_allowlisted_categories_only(tmp_path):
    log = tmp_path / "gateway.log"
    log.write_text("""2026-12-05 INFO gateway_start transport=http poll_interval_s=2 batch_size=100 concurrency=2 queue={}
2026-12-05 ERROR gateway_batch_failed lane=live status=401 batch_size=5
2026-12-05 INFO gateway_batch lane=live sent=5 acked=0 inserted=0 duplicate=0 retry=5 rejected=0 http_ms=2 backend_ms=1 db_ms=1 db_tx_ms=1 db_statements={}
2026-12-05 INFO gateway_shutdown reason=signal_sigterm shutdown_duration_s=1 queue_drain_duration_s=1 queue_start=5 queue_end=0 in_flight=0 error_queue=0 blocked=0 drain_timed_out=False
2026-12-05 ERROR token=must-not-appear
""", encoding="utf-8")

    summary = _gateway_log_summary(log)
    assert summary["categories"]["gateway_start"] == [{
        "transport": "http", "poll_interval_seconds": 2.0, "batch_size": 100, "concurrency": 2}]
    assert summary["categories"]["gateway_batch_failed"] == [{
        "lane": "live", "http_status": 401, "batch_size": 5}]
    assert summary["categories"]["gateway_shutdown"] == [{
        "queue_start": 5, "queue_end": 0, "drain_timed_out": False}]
    assert "must-not-appear" not in json.dumps(summary)
