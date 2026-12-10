from contextlib import closing
import json

from tests.integration.test_gateway_cloud_backlog import (
    _gateway_log_summary,
    _mqtt_readonly_diagnostic_snapshot,
    _write_phase251_diagnostics,
)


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
                lease_until REAL, created_at TEXT);
            CREATE TABLE error_queue(id INTEGER PRIMARY KEY);
            CREATE TABLE gateway_audit(event TEXT, message_id TEXT);
            INSERT INTO outbound VALUES('one','live',0,0,'2026-12-05T00:00:00+00:00');
            INSERT INTO outbound VALUES('two','history',1,9999999999,'2026-12-05T00:00:01+00:00');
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
    assert snapshot["audit"]["generated"]["unique_ids"] == 1
    assert snapshot["audit"]["http_request_started"]["events"] == 1
    assert snapshot["audit"]["acknowledged"]["unique_ids"] == 1
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        assert db.execute("SELECT count(*) FROM outbound").fetchone()[0] == 2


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
