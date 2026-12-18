from __future__ import annotations

import ast
import hashlib
import inspect
import json
import os
import subprocess
import sys
import textwrap
import threading
import time

import pytest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from cloud_integration_report import PHASE252_MQTT_FAILURE_CODES  # noqa: E402
from mqtt_acceptance import _initial_delivery_readiness_failures  # noqa: E402
from phase252_gateway_mqtt_acceptance import (  # noqa: E402
    PHASE252_BROKER_CONTAINER,
    INITIAL_READINESS_TIMEOUT_SECONDS,
    MACHINES,
    _wait_for_precommit_puback_evidence,
    _DisposablePostgresFixtureCleanup,
    _GATEWAY_ENV_KEYS_TO_STRIP,
    _gateway_config,
    _gateway_database_isolation_proven,
    _gateway_paho_failure_summary,
    _gateway_sender_health_summary,
    _gateway_sender_progress_snapshot,
    _gateway_lifecycle_healthy,
    _capture_initial_delivery_readiness,
    _capture_initial_drain_delay_samples,
    _wait_for_forged_ack_probe_evidence,
    _evaluate_initial_delivery_readiness,
    _initial_readiness_bounds,
    _initial_drain_delay_probe,
    _capture_remote_latency_readiness_recovery,
    _remote_latency_readiness_recovery_failed,
    _remote_latency_queue_recovered,
    _queue_drain_classification,
    HISTORICAL_BACKLOG_DRAIN_TIMEOUT_SECONDS,
    MQTT_COMPARISON_DRAIN_TIMEOUT_SECONDS,
    BROKER_RECOVERY_BACKLOG_DRAIN_TIMEOUT_SECONDS,
    HTTP_COMPARISON_DRAIN_TIMEOUT_SECONDS,
    _wait_id_cohort_reconciled,
    _queue_is_empty,
    _read_gateway_shutdown_progress,
    _startup_log_diagnostic,
    _steady_window_diagnostic,
    _safe_cleanup_failure_code,
    _api_lifespan_shutdown_completed,
    _api_shutdown_was_graceful,
    _mqtt_environment,
    _parse_time,
    _preflight_budget,
    _read_diagnostic_failures,
    _read_diagnostic_sqlstates,
    write_report,
)


def test_sender_health_requires_application_ack_progress_not_successful_send_calls(tmp_path):
    log_path = tmp_path / "gateway.log"

    def metric_line(application_ack):
        return "INFO gateway_metrics " + json.dumps({
            "sampled_unix_seconds": time.time() - 0.01,
            "mqtt_scheduler": {
                "send_calls": 10,
                "acknowledged_messages": application_ack,
                "sender_lifecycle": {"healthy": True, "successful_send_calls": 10,
                    "last_ack_count": 0, "consecutive_recoverable_failures": 0},
                "sender_tasks": [{"name": "mqtt-sender", "done": False, "cancelled": False}],
            },
            "mqtt_delivery": {"application_ack": application_ack, "published": 10,
                "broker_puback": 10, "network_loop_alive": True, "transport_ready": True},
        })

    class _RunningProcess:
        def poll(self):
            return None

    process = _RunningProcess()
    log_path.write_text(metric_line(0) + "\n", encoding="utf-8")
    assert _gateway_sender_health_summary(log_path)["successful_send_calls"] == 10
    assert _gateway_sender_health_summary(log_path)["application_ack_progress"] == 0
    assert _gateway_lifecycle_healthy(log_path, process=process) is False

    log_path.write_text(metric_line(1) + "\n", encoding="utf-8")
    assert _gateway_sender_health_summary(log_path)["application_ack_progress"] == 1
    assert _gateway_lifecycle_healthy(log_path, process=process) is True

    class _ExitedProcess:
        def poll(self):
            return 17

    assert _gateway_lifecycle_healthy(log_path, process=_ExitedProcess()) is False


def test_sqlite_live_flow_counts_exclude_history_only_application_acks(tmp_path):
    from uuid import uuid4
    from gateway.core import StoreAndForward
    from gateway_mqtt_harness import sqlite_mqtt_queue_state

    path = tmp_path / "flow-audit.sqlite3"
    store = StoreAndForward(str(path), audit_enabled=True)
    now = datetime.now(timezone.utc)
    live_acked = str(uuid4())
    live_pending = str(uuid4())
    history_ack_only = str(uuid4())
    for message_id, timestamp in (
            (live_acked, now.isoformat()), (live_pending, now.isoformat()),
            (history_ack_only, (now - timedelta(hours=1)).isoformat())):
        store.enqueue({"message_id": message_id, "timestamp": timestamp, "values": {}})
    for message_id in (live_acked, live_pending):
        store._audit_locked("source_read", message_id)
    store._audit_locked("mqtt_application_ack_received", history_ack_only)
    store._audit_locked("mqtt_application_ack_received", live_acked)
    store.db.executemany("DELETE FROM outbound WHERE message_id=?",
        ((history_ack_only,), (live_acked,)))
    store.db.commit()

    state = sqlite_mqtt_queue_state(path, include_audit_counts=True)

    assert state["source_read_count"] == 2
    assert state["application_ack_count"] == 2
    assert state["live_source_count"] == 2
    assert state["live_application_ack_count"] == 1
    assert state["live_inflight_count"] == state["live_pending"] == 1
    assert state["live_publish_attempt_count"] == 0
    assert state["live_broker_puback_count"] == 0
    assert state["pending"] == 1
    assert state["live_pending"] == 1
    assert state["history_pending"] == 0
    assert isinstance(state["oldest_live_pending_age_seconds"], (int, float))
    store.close()


def test_live_phase_reconciliation_deadlines_and_final_zero_predicate_remain_strict():
    assert HISTORICAL_BACKLOG_DRAIN_TIMEOUT_SECONDS == 180
    assert MQTT_COMPARISON_DRAIN_TIMEOUT_SECONDS == 180
    assert BROKER_RECOVERY_BACKLOG_DRAIN_TIMEOUT_SECONDS == 240
    assert HTTP_COMPARISON_DRAIN_TIMEOUT_SECONDS == 180

    import phase252_gateway_mqtt_acceptance as runner
    run_source = inspect.getsource(runner.run)
    assert "timeout=HISTORICAL_BACKLOG_DRAIN_TIMEOUT_SECONDS" in run_source
    assert "timeout=MQTT_COMPARISON_DRAIN_TIMEOUT_SECONDS" in run_source
    assert "timeout=BROKER_RECOVERY_BACKLOG_DRAIN_TIMEOUT_SECONDS" in run_source
    assert "_wait_queue_empty" not in run_source

    from mqtt_acceptance import PHASE252_QUEUE_KEYS
    empty = {key: 0 for key in PHASE252_QUEUE_KEYS}
    assert _queue_is_empty(empty)
    for key in PHASE252_QUEUE_KEYS:
        nonempty = dict(empty)
        nonempty[key] = 1
        assert not _queue_is_empty(nonempty), key
    false_is_not_a_zero_measurement = dict(empty)
    false_is_not_a_zero_measurement["pending"] = False
    assert not _queue_is_empty(false_is_not_a_zero_measurement)
    assert not _queue_is_empty(None)



def test_transient_global_zero_does_not_complete_live_source_phase_cohort(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_id = "00000000-0000-4000-8000-000000000251"
    unrelated_id = "00000000-0000-4000-8000-000000000252"
    calls = {"snapshot": 0, "api": 0}

    def snapshot(_path):
        calls["snapshot"] += 1
        if calls["snapshot"] == 1:
            # A transient all-zero reading is not evidence that this phase's ID was reconciled.
            return {
                "available": True,
                "generated_ids": set(), "source_read_ids": set(),
                "attempted_ids": set(), "application_ack_ids": set(),
                "acknowledged_ids": set(), "outbound_ids": set(), "error_ids": set(),
                "queue": {"pending": 0},
            }
        return {
            "available": True,
            "generated_ids": {message_id, unrelated_id},
            "source_read_ids": {message_id},
            "attempted_ids": {message_id},
            "application_ack_ids": {message_id},
            "acknowledged_ids": {message_id},
            "outbound_ids": {unrelated_id}, "error_ids": set(),
            "queue": {"pending": 1},
        }

    monkeypatch.setattr(runner, "sqlite_mqtt_snapshot", snapshot)

    class _ApiClient:
        def query_evidence(self, ids, **kwargs):
            calls["api"] += 1
            assert ids == {message_id}
            assert type(kwargs.get("timing_origin_monotonic_ns")) is int
            return {"records": {runner._sha256(message_id): {
                "telemetry_rows": 1, "receipt_rows": 1}}}

    result = _wait_id_cohort_reconciled(tmp_path / "unused.sqlite3", _ApiClient(),
        {message_id}, timeout=0.5, require_source_read=True, poll_interval=0.001)

    assert result["passed"] is True
    assert result["cohort_count"] == 1
    assert result["gateway_application_ack_count"] == 1
    assert result["persisted_telemetry_count"] == 1
    assert result["receipt_count"] == 1
    assert result["cohort_pending_count"] == 0
    assert result["queue_pending_count"] == 1
    assert result["cohort_id_set_sha256"] == runner._sha256(message_id)
    assert calls == {"snapshot": 2, "api": 1}


def test_http_phase_cohort_uses_http_receipts_and_tolerates_unrelated_live_queue(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_id = "00000000-0000-4000-8000-000000000254"
    events = [
        ("generated", message_id),
        ("source_read", message_id),
        ("http_request_started", message_id),
        ("http_response_received", message_id),
        ("acknowledged", message_id),
    ]
    monkeypatch.setattr(runner, "sqlite_mqtt_snapshot", lambda _path: {
        "available": True,
        "generated_ids": {message_id}, "source_read_ids": {message_id},
        "attempted_ids": set(), "application_ack_ids": set(),
        "acknowledged_ids": {message_id}, "outbound_ids": set(), "error_ids": set(),
        "event_rows": events, "queue": {"pending": 7},
    })

    class _ApiClient:
        calls = 0

        def query_evidence(self, ids, **kwargs):
            self.calls += 1
            assert ids == {message_id}
            assert type(kwargs.get("timing_origin_monotonic_ns")) is int
            return {"records": {runner._sha256(message_id): {
                "telemetry_rows": 1, "receipt_rows": 1}}}

    api = _ApiClient()
    result = _wait_id_cohort_reconciled(tmp_path / "unused-http.sqlite3", api,
        {message_id}, timeout=0.5, require_source_read=True, poll_interval=0.001,
        transport="http")

    assert result["passed"] is True
    assert result["transport"] == "http"
    assert result["generated_count"] == 1
    assert result["source_read_count"] == 1
    assert result["attempted_count"] == 1
    assert result["gateway_application_ack_count"] == 1
    assert result["gateway_acknowledged_count"] == 1
    assert result["persisted_telemetry_count"] == result["receipt_count"] == 1
    assert result["cohort_pending_count"] == result["cohort_error_count"] == 0
    assert result["queue_pending_count"] == 7
    assert api.calls == 1


def test_phase_cohort_reconciliation_cannot_pass_after_its_deadline(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_id = "00000000-0000-4000-8000-000000000253"
    monkeypatch.setattr(runner, "sqlite_mqtt_snapshot", lambda _path: {
        "available": True,
        "generated_ids": {message_id}, "source_read_ids": {message_id},
        "attempted_ids": {message_id}, "application_ack_ids": {message_id},
        "acknowledged_ids": {message_id}, "outbound_ids": set(), "error_ids": set(),
        "queue": {"pending": 0},
    })
    clock = iter((10.0, 11.1))
    monkeypatch.setattr(runner.time, "monotonic", lambda: next(clock))

    class _ApiClient:
        def query_evidence(self, ids, **kwargs):
            assert ids == {message_id}
            return {"records": {runner._sha256(message_id): {
                "telemetry_rows": 1, "receipt_rows": 1}}}

    result = _wait_id_cohort_reconciled(tmp_path / "unused.sqlite3", _ApiClient(),
        {message_id}, timeout=1.0, require_source_read=True)
    assert result["passed"] is False
    assert result["elapsed_seconds"] == 1.1
    assert result["deadline_seconds"] == 1.0


def test_phase_cohort_queries_acknowledged_ids_incrementally_without_weakening_reconciliation(
        tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_ids = {
        "00000000-0000-4000-8000-000000000261",
        "00000000-0000-4000-8000-000000000262",
        "00000000-0000-4000-8000-000000000263",
    }
    ordered_ids = sorted(message_ids)
    acked_at_snapshot = [set(), set(ordered_ids[:2]), set(ordered_ids)]
    snapshots = []
    base_ns = time.monotonic_ns() - 1_000_000_000
    base_epoch = time.time() - 1.0
    for acknowledged in acked_at_snapshot:
        event_rows = []
        for ordinal, message_id in enumerate(sorted(acknowledged)):
            event_ns = base_ns + ordinal * 1_000_000
            epoch = base_epoch + ordinal * 0.001
            event_rows.extend([
                ("mqtt_application_ack_received", message_id, epoch, event_ns, None, None),
                ("sqlite_ack_commit_complete", message_id, epoch + 0.001,
                    event_ns + 1_000_000, None, None),
            ])
        snapshots.append({
            "available": True,
            "generated_ids": set(message_ids), "source_read_ids": set(),
            "attempted_ids": set(message_ids), "application_ack_ids": set(acknowledged),
            "acknowledged_ids": set(acknowledged),
            "outbound_ids": set(message_ids) - set(acknowledged), "error_ids": set(),
            "event_rows": event_rows, "queue": {"pending": len(message_ids - acknowledged)},
        })
    snapshot_iter = iter(snapshots)
    monkeypatch.setattr(runner, "sqlite_mqtt_snapshot", lambda _path: next(snapshot_iter))

    class _ApiClient:
        evidence_batch_size = 250

        def __init__(self):
            self.queried = []

        def query_evidence(self, ids, **kwargs):
            self.queried.append(set(ids))
            assert kwargs["evidence_batch_size"] == 2
            assert kwargs["timing_origin_monotonic_ns"] > 0
            allowed_ack_ids = set().union(*acked_at_snapshot[:len(self.queried) + 1])
            assert set(ids) <= allowed_ack_ids
            return {
                "records": {runner._sha256(message_id): {
                    "telemetry_rows": 1, "receipt_rows": 1} for message_id in ids},
                "evidence_query_timing": {
                    "batch_size": kwargs["evidence_batch_size"],
                    "request_count": 1, "request_total_ms": 1.0,
                    "database_query_ms": {"telemetry": 0.4, "receipts": 0.5, "total": 0.9},
                    "requests": [],
                },
            }

    api = _ApiClient()
    result = _wait_id_cohort_reconciled(tmp_path / "unused-progressive.sqlite3", api,
        message_ids, timeout=1.0, require_source_read=False, poll_interval=0.001,
        evidence_batch_size=2)

    assert result["passed"] is True
    assert api.queried == [set(ordered_ids[:2]), {ordered_ids[2]}]
    assert result["gateway_application_ack_count"] == len(message_ids)
    assert result["gateway_acknowledged_count"] == len(message_ids)
    assert result["persisted_telemetry_count"] == result["receipt_count"] == len(message_ids)
    assert result["timing"]["durable_ack_commit_event_count"] == len(message_ids)
    assert result["timing"]["all_durable_ack_commit_events_observed_offset_ms"] is not None
    assert result["timing"]["evidence_queries"]["attempt_count"] == 2
    assert result["timing"]["evidence_queries"]["request_count"] == 2
    assert result["timing"]["evidence_queries"]["batch_size"] == 2


def test_phase_cohort_deadline_includes_evidence_and_reports_ack_boundaries(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_id = "00000000-0000-4000-8000-000000000255"
    committed_ns = time.monotonic_ns() - 5_000_000
    ack_event_ns = committed_ns + 1_000_000
    recorded_at = time.time() - 0.004
    monkeypatch.setattr(runner, "sqlite_mqtt_snapshot", lambda _path: {
        "available": True,
        "generated_ids": {message_id}, "source_read_ids": set(),
        "attempted_ids": {message_id}, "application_ack_ids": {message_id},
        "acknowledged_ids": {message_id}, "outbound_ids": set(), "error_ids": set(),
        "event_rows": [
            ("mqtt_application_ack_received", message_id, recorded_at, ack_event_ns, 1.0, None),
            ("sqlite_ack_commit_complete", message_id, recorded_at + 0.001,
                committed_ns, 1.0, None),
        ],
        "queue": {"pending": 0},
    })

    class _SlowEvidenceClient:
        def query_evidence(self, ids, *, timing_origin_monotonic_ns, evidence_batch_size):
            assert ids == {message_id}
            assert evidence_batch_size == 250
            request_started_ns = time.monotonic_ns()
            request_started_utc = datetime.now(timezone.utc).isoformat()
            time.sleep(0.03)
            request_finished_ns = time.monotonic_ns()
            request_finished_utc = datetime.now(timezone.utc).isoformat()
            elapsed_ms = (request_finished_ns - request_started_ns) / 1_000_000
            return {
                "records": {runner._sha256(message_id): {
                    "telemetry_rows": 1, "receipt_rows": 1}},
                "evidence_query_timing": {
                    "batch_size": 1000, "request_count": 1,
                    "request_total_ms": round(elapsed_ms, 3),
                    "database_query_ms": {"telemetry": 8.0, "receipts": 9.0, "total": 17.0},
                    "request_rows_truncated": False,
                    "requests": [{
                        "request_index": 1, "message_count": 1,
                        "started_at_utc": request_started_utc,
                        "finished_at_utc": request_finished_utc,
                        "start_offset_ms": round(
                            (request_started_ns - timing_origin_monotonic_ns) / 1_000_000, 3),
                        "end_offset_ms": round(
                            (request_finished_ns - timing_origin_monotonic_ns) / 1_000_000, 3),
                        "http_elapsed_ms": round(elapsed_ms, 3),
                        "database_query_ms": {"telemetry": 8.0, "receipts": 9.0, "total": 17.0},
                    }],
                },
            }

    result = _wait_id_cohort_reconciled(tmp_path / "unused-timing.sqlite3",
        _SlowEvidenceClient(), {message_id}, timeout=0.01,
        require_source_read=False, poll_interval=0.001)

    assert result["passed"] is False
    assert result["elapsed_seconds"] >= 0.03
    assert result["elapsed_seconds"] > result["deadline_seconds"]
    timing = result["timing"]
    assert timing["last_durable_ack_commit_offset_ms"] < 0
    assert timing["last_application_ack_event_offset_ms"] < 0
    assert timing["application_ack_ids_observed_offset_ms"] >= 0
    assert timing["reconciliation_finished_offset_ms"] >= 30
    assert timing["durable_ack_commit_event_count"] == 1
    evidence = timing["evidence_queries"]
    assert evidence["batch_size"] == 1000
    assert evidence["request_count"] == 1
    assert evidence["database_query_ms"] == {
        "telemetry": 8.0, "receipts": 9.0, "total": 17.0}
    assert evidence["requests"][0]["started_at_utc"]
    assert evidence["requests"][0]["finished_at_utc"]
    assert evidence["requests"][0]["end_offset_ms"] > evidence["requests"][0]["start_offset_ms"]


def test_initial_delivery_readiness_capture_accepts_bounded_nonempty_queue(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    monkeypatch.setattr(runner, "SAMPLE_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(runner, "INITIAL_PROGRESS_WINDOW_SECONDS", 0.02)
    monkeypatch.setattr(runner, "INITIAL_REQUIRED_PROGRESS_WINDOWS", 3)
    sample_index = [0]

    def queue_snapshot(_path, *, include_audit_counts, timeout_seconds):
        assert include_audit_counts is True
        assert timeout_seconds <= 0.35
        step = sample_index[0]
        sample_index[0] += 1
        source, ack = 6 + 6 * step, 3 + 6 * step
        pending = 3
        return {
            "pending": pending, "live_pending": pending, "history_pending": 0,
            "in_flight": pending, "blocked_pending": 0, "failed": 0,
            "error_queue": 0, "retry_deferred": 0, "expired_leases": 0,
            "oldest_pending_age_seconds": 1.0 + step * 0.02,
            "oldest_live_pending_age_seconds": 1.0 + step * 0.02,
            "live_source_count": source, "live_application_ack_count": ack,
            "live_publish_attempt_count": source, "live_broker_puback_count": source,
            "live_inflight_count": source - ack,
            "source_read_count": source, "application_ack_count": ack,
            "retry_categories": {}, "blocked_categories": {},
        }

    monkeypatch.setattr(runner, "sqlite_mqtt_queue_state", queue_snapshot)

    def sender_progress(_path, _offset):
        return {"sampled_unix_seconds": time.time(), "healthy": True,
            "network_loop_alive": True, "transport_ready": True,
            "sender_task_alive": True, "consecutive_recoverable_failures": 0,
            "mqtt_transport_metrics": {"published": sample_index[0],
                "broker_puback": sample_index[0], "application_ack": sample_index[0]}}

    monkeypatch.setattr(runner, "_gateway_sender_progress_snapshot", sender_progress)

    class _ConsumerSample:
        def latest_consumer_diagnostic(self, at_monotonic=None):
            step = max(0, sample_index[0] - 1)
            source, ack = 6 + 6 * step, 3 + 6 * step
            return {"sample_age_seconds": 0.05, "sample_count": step + 1,
                "enabled": True, "connected": True, "network_loop_alive": True,
                "queue_size": 0, "unfinished_tasks": 0,
                "worker_count": 2, "workers_alive": 2,
                "metrics": {"worker_active": 0, "received": source, "accepted": ack,
                    "rejected": 0, "ack_published": ack, "queue_full": 0,
                    "ack_publish_error": 0, "persist_failure_count": 0},
                "worker_activity": {"active_workers": 0, "batches_started": source,
                    "batches_completed": source}}

        def synthetic_ack_stage_trace(self):
            return {"available": True, "enabled": True, "message_limit": 128,
                "event_limit_per_message": 12, "captured_message_count": 0, "records": []}

    class _RunningGatewayProcess:
        def poll(self):
            return None

    evidence = _capture_initial_delivery_readiness(tmp_path / "queue.sqlite3", timeout=1,
        initial_source_count=3, initial_application_ack_count=3,
        initial_witnesses_verified=True,
        gateway_log_path=tmp_path / "gateway.log", gateway_log_offset=0,
        gateway_process=_RunningGatewayProcess(),
        api_client=_ConsumerSample(), poll_interval=0.01)

    assert evidence["readiness_passed"] is True
    assert evidence["classification"] == "bounded_live_progress"
    assert evidence["diagnostic_collection_complete"] is True
    assert evidence["progress_window_count"] >= 3
    assert evidence["queue_at_start"]["pending"] > 0
    assert evidence["queue_at_readiness"]["pending"] > 0
    assert evidence["timeout_seconds"] == 1
    assert evidence["timed_out"] is False
    assert len(evidence["samples"]) >= 4
    assert "message_id" not in json.dumps(evidence)


def test_synthetic_ack_stage_trace_join_hashes_ids_and_keeps_publish_semantics_bounded(
        tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    message_id = "11111111-1111-4111-8111-111111111111"
    fingerprint = hashlib.sha256(message_id.encode("utf-8")).hexdigest()
    monkeypatch.setattr(runner, "sqlite_mqtt_synthetic_stage_trace",
        lambda _path, max_messages: {"available": True, "message_limit": max_messages,
            "captured_message_count": 1, "records": [{"message_id": message_id,
                "events": [{"event": "mqtt_application_ack_received", "monotonic_ns": 10,
                    "recorded_at_unix_seconds": 1_800_000_000, "duration_ms": 2.0,
                    "context": {"ack_validation_ok": True, "ack_correlation_ok": True,
                        "signature": "MUST_NOT_LEAK"}}]}]})

    class _ConsumerTrace:
        def synthetic_ack_stage_trace(self):
            return {"available": True, "enabled": True, "message_limit": 128,
                "records": [{"message_id_sha256": fingerprint, "message_id": message_id,
                    "events": [{"event": "consumer_ack_publish_returned", "monotonic_ns": 9,
                        "sampled_unix_seconds": 1_800_000_000, "duration_ms": 0.5,
                        "paho_return_code": 0, "signed_payload": "MUST_NOT_LEAK"}]}]}

    trace = runner._collect_synthetic_ack_stage_trace(tmp_path / "trace.sqlite3", _ConsumerTrace())
    assert trace["available"] is True and trace["enabled"] is True
    assert trace["gateway_trace_message_count"] == 1
    assert trace["consumer_trace_message_count"] == 1
    assert trace["matched_consumer_gateway_message_count"] == 1
    assert trace["records"][0]["message_id_sha256"] == fingerprint
    assert trace["records"][0]["gateway_events"][0]["context"] == {
        "ack_validation_ok": True, "ack_correlation_ok": True}
    assert trace["records"][0]["consumer_events"][0]["paho_return_code"] == 0
    encoded = json.dumps(trace)
    assert message_id not in encoded and "MUST_NOT_LEAK" not in encoded


@pytest.mark.parametrize(("batch_size", "expected_requests"), [(250, 14), (1000, 4)])
def test_api_client_evidence_batching_preserves_full_cohort_and_request_timings(
        batch_size, expected_requests):
    from phase252_gateway_mqtt_acceptance import _ApiClient, _sha256

    cohort = {f"00000000-0000-4000-8000-{index:012d}" for index in range(1, 3501)}

    class _Response:
        status_code = 200

        def __init__(self, payload):
            self.payload = payload

        def json(self):
            return self.payload

    class _HttpClient:
        def __init__(self):
            self.requests = []

        def post(self, url, *, headers, json):
            chunk = json["message_ids"]
            self.requests.append({"url": url, "headers": headers, "body": json})
            return _Response({
                "api_process_id": 987,
                "shared_api_mqtt_engine": True,
                "api_pool_size": 3,
                "max_overflow": 0,
                "current_runtime_role_sessions": 1,
                "peak_checked_out_connections": 1,
                "database_evidence_query_ms": {
                    "telemetry": 1.25, "receipts": 2.5, "total": 3.75,
                },
                "records": {_sha256(message_id): {
                    "telemetry_rows": 1, "receipt_rows": 1,
                } for message_id in chunk},
            })

    client = _ApiClient.__new__(_ApiClient)
    client.base_url = "http://testserver"
    client.headers = {"X-ERPSON-MQTT-Test-Token": "test-token-not-a-secret"}
    client.process_id = 987
    client.evidence_batch_size = 250
    client._session_lock = threading.Lock()
    client._peak_runtime_role_sessions = 0
    client._runtime_session_sample_count = 0
    client._runtime_session_monitor_errors = 0
    client.client = _HttpClient()

    origin_ns = time.monotonic_ns()
    evidence = client.query_evidence(cohort, timing_origin_monotonic_ns=origin_ns,
        evidence_batch_size=batch_size)
    timing = evidence["evidence_query_timing"]

    assert timing["batch_size"] == batch_size
    assert timing["request_count"] == expected_requests
    assert len(client.client.requests) == expected_requests
    assert sum(len(item["body"]["message_ids"]) for item in client.client.requests) == 3500
    assert max(len(item["body"]["message_ids"]) for item in client.client.requests) == batch_size
    assert len(evidence["records"]) == 3500
    assert set(evidence["records"]) == {_sha256(message_id) for message_id in cohort}
    assert timing["database_query_ms"] == {
        "telemetry": round(1.25 * expected_requests, 3),
        "receipts": round(2.5 * expected_requests, 3),
        "total": round(3.75 * expected_requests, 3),
    }
    assert len(timing["requests"]) == expected_requests
    assert all(item["started_at_utc"] and item["finished_at_utc"] for item in timing["requests"])
    assert all(item["end_offset_ms"] >= item["start_offset_ms"] for item in timing["requests"])
    assert all(item["database_query_ms"]["total"] == 3.75 for item in timing["requests"])


def test_api_client_rejects_unbounded_evidence_batch_size():
    from phase252_gateway_mqtt_acceptance import _ApiClient

    with pytest.raises(ValueError, match="api_evidence_batch_size_outside_fixed_bound"):
        _ApiClient("http://testserver", "token", evidence_batch_size=1001)
    with pytest.raises(ValueError, match="api_evidence_batch_size_outside_fixed_bound"):
        _ApiClient("http://testserver", "token", evidence_batch_size=0)
    with pytest.raises(ValueError, match="api_evidence_batch_size_outside_fixed_bound"):
        _ApiClient("http://testserver", "token", evidence_batch_size=True)


def test_api_client_resets_only_a_valid_bounded_synthetic_trace_window():
    from phase252_gateway_mqtt_acceptance import _ApiClient

    class _Response:
        def __init__(self, status_code, payload):
            self.status_code = status_code
            self.payload = payload

        def json(self):
            return self.payload

    class _HttpClient:
        def __init__(self, responses):
            self.responses = list(responses)
            self.calls = []

        def post(self, url, headers):
            self.calls.append((url, headers))
            return self.responses.pop(0)

    api_client = _ApiClient.__new__(_ApiClient)
    api_client.base_url = "http://127.0.0.1:8100"
    api_client.headers = {"X-ERPSON-MQTT-Test-Token": "private-test-token"}
    api_client.client = _HttpClient([
        _Response(200, {"enabled": True, "message_limit": 128,
            "event_limit_per_message": 12, "cleared_message_count": 4,
            "cleared_event_count": 12, "message_id": "MUST_NOT_LEAK"}),
        _Response(200, {"enabled": True, "message_limit": 128,
            "event_limit_per_message": 12, "cleared_message_count": 129,
            "cleared_event_count": 12}),
        _Response(404, {}),
    ])

    reset = api_client.reset_synthetic_ack_stage_trace()
    assert reset == {"attempted": True, "enabled": True, "message_limit": 128,
        "event_limit_per_message": 12, "cleared_message_count": 4,
        "cleared_event_count": 12}
    assert "MUST_NOT_LEAK" not in json.dumps(reset)
    assert api_client.client.calls[0] == (
        "http://127.0.0.1:8100/health/mqtt-ingestion/synthetic-ack-trace/reset",
        {"X-ERPSON-MQTT-Test-Token": "private-test-token"})
    with pytest.raises(RuntimeError, match="api_synthetic_ack_trace_reset_invalid"):
        api_client.reset_synthetic_ack_stage_trace()
    with pytest.raises(RuntimeError, match="api_synthetic_ack_trace_reset_unavailable"):
        api_client.reset_synthetic_ack_stage_trace()


def test_remote_latency_controller_handshake_proves_shared_monotonic_and_wall_clocks(tmp_path):
    import phase252_gateway_mqtt_acceptance as runner

    control_dir = tmp_path / "controller"
    control_dir.mkdir(mode=0o700)

    def reply():
        request_path = control_dir / runner.REMOTE_LATENCY_CONTROL_FILES["start_request"]
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and not request_path.is_file():
            time.sleep(0.005)
        request = json.loads(request_path.read_text(encoding="utf-8"))
        ack_path = control_dir / runner.REMOTE_LATENCY_CONTROL_FILES["start_ack"]
        controller_ns = request["requested_monotonic_ns"] + 10_000_000
        controller_unix = request["requested_unix_seconds"] + 0.01
        runner.write_private_json(ack_path, {
            "schema_version": 1, "action": "start", "phase": "sustained", "enabled": True,
            "request_monotonic_ns": request["requested_monotonic_ns"],
            "request_unix_seconds": request["requested_unix_seconds"],
            "controller_monotonic_ns": controller_ns,
            "controller_unix_seconds": controller_unix,
            "database_clock_sample": {"phase": "start", "round_trip_ms": 5.0,
                "offset_lower_bound_ms": -1.0, "offset_upper_bound_ms": 2.0},
        })

    thread = threading.Thread(target=reply, daemon=True)
    thread.start()
    boundary = runner._request_remote_latency_boundary("start", control_dir, timeout_seconds=2)
    thread.join(timeout=2)
    assert boundary["action"] == "start" and boundary["enabled"] is True
    assert boundary["controller_response_delay_ms"] == 10.0
    assert abs(boundary["wall_monotonic_delta_error_ms"]) < 0.01


def test_remote_latency_controller_rejects_wall_clock_offset(tmp_path):
    import phase252_gateway_mqtt_acceptance as runner

    control_dir = tmp_path / "controller"
    control_dir.mkdir(mode=0o700)

    def reply():
        request_path = control_dir / runner.REMOTE_LATENCY_CONTROL_FILES["stop_request"]
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline and not request_path.is_file():
            time.sleep(0.005)
        request = json.loads(request_path.read_text(encoding="utf-8"))
        runner.write_private_json(control_dir / runner.REMOTE_LATENCY_CONTROL_FILES["stop_ack"], {
            "schema_version": 1, "action": "stop", "phase": "sustained", "enabled": False,
            "request_monotonic_ns": request["requested_monotonic_ns"],
            "request_unix_seconds": request["requested_unix_seconds"],
            "controller_monotonic_ns": request["requested_monotonic_ns"] + 10_000_000,
            "controller_unix_seconds": request["requested_unix_seconds"] + 2.0,
            "database_clock_sample": {"phase": "stop", "round_trip_ms": 5.0,
                "offset_lower_bound_ms": -1.0, "offset_upper_bound_ms": 2.0},
        })

    thread = threading.Thread(target=reply, daemon=True)
    thread.start()
    with pytest.raises(RuntimeError, match="mqtt_remote_latency_clock_comparability_failed"):
        runner._request_remote_latency_boundary("stop", control_dir, timeout_seconds=2)
    thread.join(timeout=2)


def test_remote_latency_gateway_trace_is_windowed_hash_only_and_includes_all_stages(tmp_path):
    import sqlite3
    from gateway_mqtt_harness import sqlite_mqtt_remote_latency_stage_trace

    path = tmp_path / "gateway.sqlite3"
    message_id = "11111111-1111-4111-8111-111111111111"
    outside_id = "22222222-2222-4222-8222-222222222222"
    events = (
        ("source_observed", 100), ("durable_enqueue_commit", 110),
        ("claim_commit_complete", 120), ("mqtt_publish_started", 130),
        ("mqtt_broker_puback", 140), ("mqtt_application_ack_received", 150),
        ("sqlite_ack_commit_complete", 160),
    )
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE gateway_audit (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,event TEXT,message_id TEXT,
            recorded_at REAL,monotonic_ns INTEGER,duration_ms REAL,
            batch_fingerprint TEXT,lane TEXT,context_json TEXT
        )""")
        for event, stamp in events:
            db.execute("INSERT INTO gateway_audit(event,message_id,recorded_at,monotonic_ns) VALUES(?,?,?,?)",
                (event, message_id, 1_800_000_000 + stamp / 1e9, stamp))
        db.execute("INSERT INTO gateway_audit(event,message_id,recorded_at,monotonic_ns) VALUES(?,?,?,?)",
            ("source_observed", outside_id, 1_800_000_000, 90))
    trace = sqlite_mqtt_remote_latency_stage_trace(path, start_monotonic_ns=99,
        stop_monotonic_ns=200)
    assert trace["available"] is True
    assert trace["selected_message_count"] == 1
    assert trace["source_ids_truncated"] is False
    assert trace["records"][0]["message_id_sha256"] == hashlib.sha256(message_id.encode()).hexdigest()
    encoded = json.dumps(trace)
    assert message_id not in encoded and outside_id not in encoded
    assert [event["event"] for event in trace["records"][0]["events"]] == [name for name, _ in events]
    truncated = sqlite_mqtt_remote_latency_stage_trace(path, start_monotonic_ns=99,
        stop_monotonic_ns=200, max_events_per_message=6)
    assert truncated["truncated_event_message_count"] == 1
    assert len(truncated["records"][0]["events"]) == 6


def test_remote_latency_api_health_sample_keeps_allowlisted_database_timing():
    import phase252_gateway_mqtt_acceptance as runner

    sample = runner._remote_latency_api_health_sample({
        "sampled_unix_seconds": 1700000000.0, "sample_age_seconds": 0.5,
        "enabled": True, "connected": True, "network_loop_alive": True,
        "worker_count": 2, "workers_alive": 2,
        "worker_activity": {"active_workers": 1, "untrusted": "must-not-survive"},
        "metrics": {"persist_batch_count": 8, "persist_message_count": 64,
            "persist_failure_count": 0, "dsn": "postgresql://private"},
        "persistence_timing_window_batches": 8,
        "persistence_timing": {"db_transaction_ms": {
            "count": 4, "p50": 2400.0, "p95": 3000.0, "max": 3000.0,
            "private_field": "must-not-survive"}},
        "private_field": "must-not-survive",
    })
    assert sample["available"] is True
    assert sample["persistence_timing_window_batches"] == 8
    assert sample["persistence_timing"]["db_transaction_ms"]["max"] == 3000.0
    encoded = json.dumps(sample, sort_keys=True)
    assert "private" not in encoded and "untrusted" not in encoded


def test_remote_latency_evidence_reports_stage_intervals_and_only_hashed_ids(tmp_path):
    import sqlite3
    sys.path.insert(0, str(ROOT / "tests" / "integration"))
    from phase252_remote_latency_evidence import build_remote_latency_evidence
    from gateway_mqtt_harness import write_private_json

    machine_ids = ("machine-a", "machine-b", "machine-c")
    readiness_ids = tuple(f"11111111-1111-4111-8111-{index:012d}" for index in range(1, 4))
    sustained_ids = tuple(f"22222222-2222-4222-8222-{index:012d}" for index in range(1, 4))
    message_ids = readiness_ids + sustained_ids
    sqlite_path = tmp_path / "gateway-mqtt.sqlite3"
    manifest_path = tmp_path / "mqtt-live-source-manifest.jsonl"
    source_stamps = {}
    consumer_traces = {"readiness": [], "sustained": []}
    with sqlite3.connect(sqlite_path) as db:
        db.execute("""CREATE TABLE gateway_audit (
            event_id INTEGER PRIMARY KEY AUTOINCREMENT,event TEXT,message_id TEXT,
            recorded_at REAL,monotonic_ns INTEGER,duration_ms REAL,
            batch_fingerprint TEXT,lane TEXT,context_json TEXT
        )""")
        for phase, ids, phase_start_ns in (
                ("readiness", readiness_ids, 2_000_000_000),
                ("sustained", sustained_ids, 23_000_000_000)):
            for index, message_id in enumerate(ids):
                source_ns = phase_start_ns + index * 1_000_000
                source_stamps[message_id] = source_ns
                batch_fp = hashlib.sha256(f"{phase}:{index}".encode()).hexdigest()[:20]
                worker_fp = "a" * 20
                stages = (
                    ("source_observed", source_ns, None, "live", None),
                    ("durable_enqueue_commit", source_ns + 10_000_000, None, "live", None),
                    ("eligible", source_ns + 15_000_000, batch_fp, "live", None),
                    ("claim_commit_complete", source_ns + 20_000_000, batch_fp, "live",
                        {"batch_index": 0, "batch_size": 1, "worker_fingerprint": worker_fp}),
                    ("mqtt_publish_started", source_ns + 30_000_000, batch_fp, "live", None),
                    ("mqtt_broker_puback", source_ns + 40_000_000, batch_fp, "live", None),
                    ("mqtt_application_ack_received", source_ns + 50_000_000, batch_fp, "live", None),
                    ("sqlite_ack_commit_complete", source_ns + 60_000_000, batch_fp, "live", None),
                )
                for event, stamp, fp, lane, context in stages:
                    wall = 1000.0 + stamp / 1_000_000_000
                    db.execute("""INSERT INTO gateway_audit
                        (event,message_id,recorded_at,monotonic_ns,batch_fingerprint,lane,context_json)
                        VALUES(?,?,?,?,?,?,?)""", (event, message_id, wall, stamp, fp, lane,
                            json.dumps(context, separators=(",", ":")) if context else None))
                fingerprint = hashlib.sha256(message_id.encode()).hexdigest()
                consumer_traces[phase].append({"message_id_sha256": fingerprint,
                    "consumer_events": [
                        {"event": "consumer_database_commit_returned", "monotonic_ns": source_ns + 45_000_000},
                        {"event": "consumer_ack_publish_called", "monotonic_ns": source_ns + 46_000_000},
                        {"event": "consumer_ack_publish_returned", "monotonic_ns": source_ns + 47_000_000},
                    ]})

    from datetime import datetime, timezone
    manifest_rows = []
    for index, message_id in enumerate(message_ids):
        source_epoch = 1000.0 + source_stamps[message_id] / 1_000_000_000
        manifest_rows.append({"message_id": message_id, "machine_id": machine_ids[index % 3],
            "source_read_at": datetime.fromtimestamp(source_epoch, timezone.utc).isoformat()})
    manifest_path.write_text("".join(json.dumps(row) + "\n" for row in manifest_rows), encoding="utf-8")

    def queue_sample(stamp, source_count, ack_count, pending, age):
        return {"sampled_monotonic_ns": stamp, "pending": pending,
            "live_pending": pending, "history_pending": 0, "in_flight": pending,
            "blocked_pending": 0, "failed": 0, "error_queue": 0, "retry_deferred": 0,
            "eligible_pending": pending, "eligible_live": pending, "eligible_history": 0,
            "lease_owned": 0, "active_leases": 0, "expired_leases": 0,
            "oldest_pending_age_seconds": age, "oldest_live_pending_age_seconds": age,
            "live_source_count": source_count, "live_application_ack_count": ack_count,
            "live_publish_attempt_count": ack_count, "live_broker_puback_count": ack_count,
            "live_inflight_count": pending}

    def health_sample(stamp, epoch, active_workers, checked_out, transaction_max):
        return {"available": True, "observed_monotonic_ns": stamp,
            "sampled_unix_seconds": epoch, "sample_age_seconds": 0.1,
            "api_process_alive": True, "gateway_process_alive": True,
            "enabled": True, "connected": True, "network_loop_alive": True,
            "worker_count": 2, "workers_alive": 2, "active_workers": active_workers,
            "pool_size": 3, "max_overflow": 0, "pool_checked_out": checked_out,
            "peak_checked_out_connections": max(checked_out, 1), "peak_overflow": 0,
            "persist_batch_count": 3, "persist_message_count": 24,
            "persist_failure_count": 0, "persistence_timing_window_batches": 3,
            "persistence_timing": {"db_transaction_ms": {"count": 2, "p50": 2400.0,
                "p95": 2800.0, "max": transaction_max},
                "pool_acquisition_ms": {"count": 2, "p50": 4.0, "p95": 10.0, "max": 10.0},
                "advisory_lock_wait_ms": {"count": 2, "p50": 100.0, "p95": 300.0, "max": 300.0},
                "snapshot_lock_wait_ms": {"count": 2, "p50": 2.0, "p95": 8.0, "max": 8.0}}}

    def phase_boundary(action, phase, enabled, controller_ns, seq_count):
        request_ns = controller_ns - 10_000_000
        request_unix = 1000.0 + request_ns / 1_000_000_000
        controller_unix = 1000.0 + controller_ns / 1_000_000_000
        result = {"action": action, "phase": phase, "enabled": enabled,
            "request_monotonic_ns": request_ns, "request_unix_seconds": request_unix,
            "controller_monotonic_ns": controller_ns, "controller_unix_seconds": controller_unix,
            "database_clock_sample": {"phase": action, "round_trip_ms": 2.0,
                "offset_lower_bound_ms": -1.0, "offset_upper_bound_ms": 1.0}}
        if enabled:
            result["sequence_count_before"] = seq_count
        else:
            result["sequence_count_after"] = seq_count
        return result

    readiness_start = phase_boundary("readiness_start", "readiness", True, 500_000_000, 0)
    readiness_stop = phase_boundary("readiness_stop", "readiness", False, 21_000_000_000, 1)
    sustained_start = phase_boundary("start", "sustained", True, 22_000_000_000, 1)
    sustained_stop = phase_boundary("stop", "sustained", False, 142_000_000_000, 2)
    controller = {"readiness_start_ack": readiness_start, "readiness_stop_ack": readiness_stop,
        "start_ack": sustained_start, "stop_ack": sustained_stop,
        "clock_samples": [
            {"phase": action, "round_trip_ms": 2.0,
                "offset_lower_bound_ms": -1.0, "offset_upper_bound_ms": 1.0}
            for action in ("readiness_start", "readiness_stop", "start", "stop")],
        "database_activity_samples": [
            {"phase": phase, "sampled_monotonic_ns": stamp,
                "runtime_connection_count": 1, "active_query_count": 1,
                "open_transaction_count": 1, "pg_sleep_waiter_count": 1,
                "lock_waiter_count": 0, "granted_lock_count": 3,
                "waiting_lock_count": 0, "max_transaction_age_seconds": 2.4}
            for phase, stamp in (("readiness", 2_500_000_000), ("sustained", 23_500_000_000))],
        "database_activity_sample_failures": 0,
        "phase_durations_seconds": {"readiness": 20.5, "sustained": 120.0},
        "phase_delay_ranges_ms": {"readiness": {"minimum": 1800, "maximum": 1800},
            "sustained": {"minimum": 1800, "maximum": 3000}}}
    readiness_result = {"readiness_passed": True, "timed_out": False,
        "classification": "bounded_live_progress", "timeout_seconds": 20.0,
        "waited_seconds": 20.0, "sample_count": 2, "source_delta": 15,
        "application_ack_delta": 15, "net_backlog_growth": 0,
        "source_rate_per_second": 1.5, "application_ack_rate_per_second": 1.5,
        "initial_live_inflight": 0, "final_live_inflight": 0, "peak_pending": 1,
        "peak_live_pending": 1, "peak_oldest_live_pending_age_seconds": 1.0,
        "max_oldest_live_pending_age_seconds": 5.0, "reason_codes": []}
    readiness_queue = [queue_sample(1_000_000_000, 10, 10, 0, 0.0),
        queue_sample(21_000_000_000, 25, 25, 0, 0.5)]
    sustained_queue = [queue_sample(22_000_000_000, 30, 30, 0, 0.0),
        queue_sample(142_000_000_000, 210, 210, 1, 1.0)]
    readiness_health = [health_sample(1_000_000_000, 1001.0, 0, 0, 0.0),
        health_sample(21_000_000_000, 1021.0, 1, 1, 2800.0)]
    sustained_health = [health_sample(22_000_000_000, 1022.0, 1, 1, 2800.0),
        health_sample(142_000_000_000, 1142.0, 2, 2, 3000.0)]
    write_private_json(tmp_path / "remote-latency-window-private.json", {
        "schema_version": 2, "queue_sample_failures": 0,
        "queue_samples": sustained_queue,
        "api_health_samples": sustained_health,
        "api_transaction_timing_before": {"persistence_timing": {
            "db_transaction_ms": {"count": 2, "p50": 2400.0, "p95": 2800.0, "max": 2800.0}}},
        "api_transaction_timing_after": {"persistence_timing": {
            "db_transaction_ms": {"count": 4, "p50": 2400.0, "p95": 3000.0, "max": 3000.0}}},
        "healthy_workload_duration_seconds": 120.0,
        "sustained_stage_trace_reset": {"attempted": True, "enabled": True,
            "message_limit": 128, "event_limit_per_message": 12,
            "cleared_message_count": 40, "cleared_event_count": 120},
        "readiness": {
            "capture_start_monotonic_ns": 1_000_000_000,
            "capture_stop_monotonic_ns": 21_000_000_000,
            "recovery_wait_seconds": 0.0, "result": readiness_result,
            "recovery_capture": {"attempted": False, "wait_succeeded": None,
                "wait_seconds": 0.0, "capture_start_monotonic_ns": None,
                "capture_stop_monotonic_ns": None, "result": None},
            "queue_sample_failures": 0, "queue_samples": readiness_queue,
            "api_health_samples": readiness_health,
            "api_transaction_timing_before": {"persistence_timing": {
                "db_transaction_ms": {"count": 0, "p50": None, "p95": None, "max": None}}},
            "api_transaction_timing_after": {"persistence_timing": {
                "db_transaction_ms": {"count": 3, "p50": 2400.0, "p95": 2800.0, "max": 2800.0}}},
            "stage_trace": {"records": consumer_traces["readiness"]},
        },
        "sustained_stage_trace": {"records": consumer_traces["sustained"]},
    })
    report = build_remote_latency_evidence(controller=controller, final_sequence_count=2,
        transaction_rows=[
            {"phase": "readiness", "requested_delay_ms": 2400, "observed_sleep_ms": 2400.5},
            {"phase": "sustained", "requested_delay_ms": 2500, "observed_sleep_ms": 2501.5}],
        active_duration_seconds=120.0, workdir=tmp_path, machine_ids=machine_ids,
        cli_report={"status": "passed", "passed": True, "workload_started": True,
            "machine_count": 3, "configured_sample_interval_seconds": 2,
            "steady_workload_duration_seconds": 120.0,
            "scenario_results": {}, "final_queue_measurements": {
                key: 0 for key in ("pending", "live_pending", "history_pending", "in_flight",
                    "blocked_pending", "failed", "error_queue", "retry_deferred")},
            "connection_budget": {"role_limit": 4, "api_pool_size": 3,
                "max_overflow": 0, "reserved_connections": 1,
                "shared_api_mqtt_engine": True}})
    assert report["clock_comparability"]["cross_process_clock_comparable"] is True
    assert report["database_delay"]["committed_delayed_transaction_count"] == 1
    assert report["initial_readiness"]["database_delay"]["committed_delayed_transaction_count"] == 1
    assert report["initial_readiness"]["readiness_passed"] is True
    assert report["initial_readiness"]["timeout_seconds"] == 20.0
    assert report["initial_readiness_recovery_capture"]["attempted"] is False
    assert report["configured_delay_profiles_ms"] == {
        "readiness": {"minimum": 1800, "maximum": 1800},
        "sustained": {"minimum": 1800, "maximum": 3000}}
    assert report["synthetic_ack_trace_reset"] == {
        "attempted": True, "enabled": True, "message_limit": 128,
        "event_limit_per_message": 12, "cleared_message_count": 40,
        "cleared_event_count": 120, "verified": True}
    assert report["poll_interval_seconds"] == 2.0 and report["machine_count"] == 3
    assert report["api_health_sampling"]["sample_count"] == 2
    assert report["api_health_sampling"]["fresh_sample_count"] == 2
    assert report["api_health_sampling"]["coverage_seconds"] == 120.0
    assert len(report["queue_during_latency_window"]["measurements"]) == 2
    assert report["queue_during_latency_window"]["measurements"][1]["counts"]["live_pending"] == 1
    assert report["api_health_samples"][0]["persistence_timing"] == {
        "db_transaction_ms": {"count": 2, "p50": 2400.0, "p95": 2800.0, "max": 2800.0},
        "pool_acquisition_ms": {"count": 2, "p50": 4.0, "p95": 10.0, "max": 10.0},
        "advisory_lock_wait_ms": {"count": 2, "p50": 100.0, "p95": 300.0, "max": 300.0},
        "snapshot_lock_wait_ms": {"count": 2, "p50": 2.0, "p95": 8.0, "max": 8.0}}
    assert report["api_health_sampling"]["sampled_transaction_timing_max_ms"][
        "advisory_lock_wait_ms"]["max"] == 300.0
    assert report["api_health_sampling"]["sampled_transaction_timing_max_ms"][
        "snapshot_lock_wait_ms"]["max"] == 8.0
    assert report["api_health_sampling"]["worker_utilization"]["active_workers"]["max"] == 2.0
    assert report["database_activity_during_latency_window"]["metrics"]["pg_sleep_waiter_count"]["max"] == 1.0
    assert report["per_id_gateway_stage_trace"]["all_three_machines_observed"] is True
    assert report["per_id_gateway_stage_trace"]["all_three_machines_completed"] is True
    assert report["per_id_gateway_stage_trace"]["all_three_machines_ordered"] is True
    assert report["per_id_gateway_stage_trace"]["all_three_machines_fully_correlated"] is True
    assert report["per_id_gateway_stage_trace"]["source_ids_truncated"] is False
    assert report["per_id_gateway_stage_trace"]["truncated_event_message_count"] == 0
    assert report["per_id_gateway_stage_trace"]["selected_source_ids"] == 3
    assert report["per_id_gateway_stage_trace"]["source_manifest_id_match_count"] == 3
    assert report["per_id_gateway_stage_trace"]["complete_required_stage_count"] == 3
    assert report["per_id_gateway_stage_trace"]["ordered_required_stage_count"] == 3
    assert report["per_id_gateway_stage_trace"]["complete_required_stages_by_machine_slot"] == {
        "1": 1, "2": 1, "3": 1}
    assert report["per_id_gateway_stage_trace"]["intervals_ms"][
        "durable_enqueue_to_publish_ms"]["p50"] == 20.0
    assert report["per_id_gateway_stage_trace"]["intervals_ms"][
        "consumer_commit_to_application_ack_ms"]["p50"] == 5.0
    encoded = json.dumps(report, sort_keys=True)
    assert all(message_id not in encoded for message_id in message_ids)
    assert "message_id_sha256" in encoded


def test_acceptance_diagnostics_preserve_allowlisted_lock_wait_summaries():
    from phase252_gateway_mqtt_acceptance import _ApiClient, _remote_latency_api_timing_sample

    timing = {
        "advisory_lock_wait_ms": {"count": 2, "total": 120.0,
            "p50": 40.0, "p95": 100.0, "max": 100.0},
        "snapshot_lock_wait_ms": {"count": 2, "total": 10.0,
            "p50": 2.0, "p95": 8.0, "max": 8.0},
        "private_field": "must-not-survive",
    }
    raw = {"sampled_unix_seconds": 1800000000.0,
        "persistence_timing_window_batches": 2, "persistence_timing": timing}

    remote = _remote_latency_api_timing_sample(raw)
    health = _ApiClient._health_diagnostic_sample(raw, 12.5)

    assert remote["persistence_timing"]["advisory_lock_wait_ms"]["p95"] == 100.0
    assert remote["persistence_timing"]["snapshot_lock_wait_ms"]["max"] == 8.0
    assert health["persistence_timing"]["advisory_lock_wait_ms"]["total"] == 120.0
    assert health["persistence_timing"]["snapshot_lock_wait_ms"]["p95"] == 8.0
    assert "private_field" not in json.dumps(remote) + json.dumps(health)


def test_batch_scheduling_pairs_retries_across_per_call_worker_fingerprints():
    sys.path.insert(0, str(ROOT / "tests" / "integration"))
    from phase252_remote_latency_evidence import _batch_scheduling_summary

    earlier_batch, later_batch = "a" * 20, "b" * 20
    earlier_owner, later_owner = "1" * 20, "2" * 20

    def claim(batch, owner, stamp, size):
        return {"event": "claim_commit_complete", "batch_fingerprint": batch,
            "lane": "live", "monotonic_ns": stamp,
            "context": {"batch_size": size, "worker_fingerprint": owner}}

    def publish(batch, stamp):
        return {"event": "mqtt_publish_started", "batch_fingerprint": batch,
            "lane": "live", "monotonic_ns": stamp}

    def ack(batch, stamp):
        return {"event": "mqtt_application_ack_received", "batch_fingerprint": batch,
            "lane": "live", "monotonic_ns": stamp}

    records = [
        {"message_id_sha256": "a" * 64, "events": [
            {"event": "durable_enqueue_commit", "monotonic_ns": 10, "lane": "live"},
            claim(earlier_batch, earlier_owner, 20, 2), publish(earlier_batch, 30),
            ack(earlier_batch, 100)]},
        {"message_id_sha256": "b" * 64, "events": [
            {"event": "durable_enqueue_commit", "monotonic_ns": 11, "lane": "live"},
            claim(earlier_batch, earlier_owner, 20, 2), publish(earlier_batch, 30),
            claim(later_batch, later_owner, 200, 2), publish(later_batch, 210),
            ack(later_batch, 250)]},
        {"message_id_sha256": "c" * 64, "events": [
            {"event": "durable_enqueue_commit", "monotonic_ns": 50, "lane": "live"},
            claim(later_batch, later_owner, 200, 2), publish(later_batch, 210),
            ack(later_batch, 250)]},
    ]

    result = _batch_scheduling_summary(records)

    assert result["observed_live_batch_count"] == 2
    assert result["worker_fingerprint_semantics"] == (
        "per_attempt_lease_owner; not a stable sender-process identity")
    assert result["same_lease_owner_adjacent_live_batch_pair_count"] == 0
    assert result["later_eligible_live_batch_delayed_until_prior_slowest_ack_count"] == 1
    assert result["later_eligible_live_message_count"] == 1
    assert result["interpretation"] == "serialized_sender_wait_candidate_observed"
    pair = result["sampled_pairs"][0]
    assert pair["earlier_worker_fingerprint"] != pair["later_worker_fingerprint"]
    assert pair["earlier_missing_correlated_ack_count"] == 1
    assert pair["later_fresh_messages_durable_before_prior_slowest_ack"] == 1


def _map_original_trace_samples(trace):
    """Bridge the supplied old-schema observations without manufacturing missing values."""
    mapped = []
    raw_samples = trace["initial_queue_drain_evidence"]["samples"]
    for raw in raw_samples:
        raw_queue = raw.get("queue")
        raw_sender = raw.get("sender")
        raw_consumer = raw.get("consumer")
        transport = (raw_sender.get("mqtt_transport_metrics")
            if isinstance(raw_sender, dict)
                and isinstance(raw_sender.get("mqtt_transport_metrics"), dict) else {})
        queue = None
        if isinstance(raw_queue, dict):
            source = raw_queue.get("source_read_count")
            application_ack = raw_queue.get("application_ack_count")
            outstanding = (source - application_ack
                if type(source) is int and type(application_ack) is int
                    and source >= application_ack else None)
            queue = {
                **raw_queue,
                "live_source_count": source,
                "live_application_ack_count": application_ack,
                "live_publish_attempt_count": transport.get("published"),
                "live_broker_puback_count": transport.get("broker_puback"),
                "live_inflight_count": outstanding,
                "oldest_live_pending_age_seconds": (
                    raw_queue.get("oldest_pending_age_seconds")
                    if raw_queue.get("history_pending") == 0 else None),
            }
        mapped.append({
            "sample_stage": raw.get("sample_stage"),
            "elapsed_seconds": raw.get("elapsed_seconds"),
            "sampled_unix_seconds": raw.get("sampled_unix_seconds"),
            "observation_duration_ms": raw.get("observation_duration_ms"),
            # The original run did not record the Gateway process handle or sender metric age.
            # Keep both facts unverified rather than equating send-recency with metric freshness.
            "gateway_process_alive": None,
            "queue": queue,
            "sender": dict(raw_sender) if isinstance(raw_sender, dict) else None,
            "consumer": raw_consumer,
        })
    return mapped


def test_original_supplied_trace_fails_closed_without_reconstructing_missing_sender_samples():
    fixture = ROOT / "tests/fixtures/phase252-original-readiness-trace-48938672875.json"
    original_bytes = fixture.read_bytes()
    assert hashlib.sha256(original_bytes).hexdigest() == (
        "b8f6ee3478d032bba499f658b5cee876551f5126b9de0677c4aa7227f58e5a14")
    trace = json.loads(original_bytes)
    original_serialized = json.dumps(trace, sort_keys=True, separators=(",", ":"))
    original_samples = trace["initial_queue_drain_evidence"]["samples"]
    assert len(original_samples) == 41
    assert [index for index, sample in enumerate(original_samples)
        if not isinstance(sample.get("sender"), dict)] == [0, 1, 2]
    assert sum(isinstance(sample.get("consumer"), dict) for sample in original_samples) == 41

    samples = _map_original_trace_samples(trace)
    assert [sample["elapsed_seconds"] for sample in samples] == [
        sample["elapsed_seconds"] for sample in original_samples]
    assert [sample["sampled_unix_seconds"] for sample in samples] == [
        sample["sampled_unix_seconds"] for sample in original_samples]
    assert [sample["observation_duration_ms"] for sample in samples] == [
        sample["observation_duration_ms"] for sample in original_samples]
    assert [index for index, sample in enumerate(samples) if sample["sender"] is None] == [0, 1, 2]
    assert all(sample["gateway_process_alive"] is None for sample in samples)
    assert all(sample["sender"].get("sample_age_seconds") is None
        for sample in samples if isinstance(sample["sender"], dict))
    assert json.dumps(trace, sort_keys=True, separators=(",", ":")) == original_serialized

    evidence = _evaluate_initial_delivery_readiness(
        samples, initial_witnesses_verified=True, timeout_seconds=20)

    assert evidence["readiness_passed"] is False
    assert evidence["timed_out"] is True
    assert evidence["classification"] == "diagnostics_unavailable_or_stale"
    assert evidence["waited_seconds"] == 20.0
    assert evidence["sample_count"] == 41
    assert evidence["progress_window_count"] == 3
    assert evidence["source_delta"] == 30
    assert evidence["application_ack_delta"] == 27
    assert evidence["net_backlog_growth"] == 3
    assert evidence["source_rate_per_second"] == 1.5
    assert evidence["application_ack_rate_per_second"] == 1.35
    assert evidence["peak_pending"] == 9
    assert evidence["peak_oldest_live_pending_age_seconds"] == 4.832
    assert evidence["queue_at_readiness"]["pending"] == 6
    assert evidence["sender_observation_count"] == 38
    assert evidence["gateway_process_alive_sample_count"] == 0
    assert evidence["sender_healthy_sample_count"] == 0
    assert evidence["consumer_healthy_sample_count"] == 41
    assert evidence["diagnostic_collection_complete"] is False
    assert evidence["reason_codes"] == [
        "gateway_sender_unhealthy_or_stale",
        "consumer_diagnostic_missing_stale_or_unhealthy",
        "queue_diagnostics_missing",
        "sender_diagnostics_missing_or_stale",
        "consumer_diagnostics_missing_or_stale",
        "progress_window_incomplete",
        "successive_application_ack_progress_not_proven",
    ]
    assert evidence["progress_windows"] == [
        {"start_elapsed_seconds": 0.0, "end_elapsed_seconds": 5.012,
            "source_delta": 9, "minimum_source_delta": 6,
            "application_ack_delta": 6, "publish_attempt_delta": None,
            "broker_puback_delta": None, "consumer_received_delta": 6,
            "consumer_accepted_delta": 6, "consumer_ack_published_delta": 6,
            "consumer_batches_completed_delta": 4, "live_backlog_delta": 3,
            "progress": False},
        {"start_elapsed_seconds": 5.012, "end_elapsed_seconds": 10.028,
            "source_delta": 6, "minimum_source_delta": 6,
            "application_ack_delta": 9, "publish_attempt_delta": 9,
            "broker_puback_delta": 9, "consumer_received_delta": 6,
            "consumer_accepted_delta": 6, "consumer_ack_published_delta": 6,
            "consumer_batches_completed_delta": 4, "live_backlog_delta": -3,
            "progress": True},
        {"start_elapsed_seconds": 10.028, "end_elapsed_seconds": 15.042,
            "source_delta": 9, "minimum_source_delta": 6,
            "application_ack_delta": 3, "publish_attempt_delta": 6,
            "broker_puback_delta": 6, "consumer_received_delta": 9,
            "consumer_accepted_delta": 9, "consumer_ack_published_delta": 9,
            "consumer_batches_completed_delta": 5, "live_backlog_delta": 6,
            "progress": True},
    ]
    independent = _initial_delivery_readiness_failures({
        "machine_count": 3,
        "configured_sample_interval_seconds": 2,
        "initial_delivery_readiness": evidence,
    })
    assert independent == ["initial_delivery_readiness_unverified"]


def _synthetic_bounded_readiness_samples():
    """Create explicit contract-only samples; this is not reconstructed run evidence."""
    samples = []
    for index in range(41):
        elapsed = index * 0.5
        source = 6 + 3 * int(elapsed // 2)
        application_ack = source - 3
        pending = source - application_ack
        age = 1.0 + elapsed * 0.19
        queue = {
            "pending": pending, "live_pending": pending, "history_pending": 0,
            "failed": 0, "error_queue": 0, "blocked_pending": 0,
            "expired_leases": 0, "retry_deferred": 0,
            "live_source_count": source,
            "live_application_ack_count": application_ack,
            "live_publish_attempt_count": source,
            "live_broker_puback_count": source,
            "live_inflight_count": pending,
            "oldest_live_pending_age_seconds": age,
        }
        sender = {
            "sample_age_seconds": 0.1, "healthy": True,
            "network_loop_alive": True, "transport_ready": True,
            "sender_task_alive": True, "consecutive_recoverable_failures": 0,
            "mqtt_transport_metrics": {
                "published": source, "broker_puback": source,
                "application_ack": application_ack,
            },
        }
        consumer = {
            "sample_age_seconds": 0.1, "enabled": True,
            "connected": True, "network_loop_alive": True,
            "worker_count": 2, "workers_alive": 2,
            "metrics": {
                "worker_active": 0, "received": source,
                "accepted": application_ack, "rejected": 0,
                "queue_full": 0, "ack_published": application_ack,
                "ack_publish_error": 0, "persist_failure_count": 0,
            },
            "worker_activity": {
                "active_workers": 0, "batches_started": source // 3,
                "batches_completed": source // 3,
            },
        }
        samples.append({
            "sample_stage": "readiness_sample",
            "elapsed_seconds": elapsed,
            "sampled_unix_seconds": 1_800_000_000.0 + elapsed,
            "gateway_process_alive": True,
            "queue": queue, "sender": sender, "consumer": consumer,
        })
    samples[-1]["sample_stage"] = "readiness_complete"
    return samples


def _set_synthetic_flow_counts(sample, *, source, application_ack):
    queue = sample["queue"]
    pending = source - application_ack
    queue.update({
        "pending": pending, "live_pending": pending,
        "live_source_count": source,
        "live_application_ack_count": application_ack,
        "live_publish_attempt_count": source,
        "live_broker_puback_count": source,
        "live_inflight_count": pending,
    })
    metrics = sample["sender"]["mqtt_transport_metrics"]
    metrics.update({"published": source, "broker_puback": source,
        "application_ack": application_ack})
    consumer_metrics = sample["consumer"]["metrics"]
    consumer_metrics.update({"received": source, "accepted": application_ack,
        "ack_published": application_ack})
    activity = sample["consumer"]["worker_activity"]
    activity.update({"batches_started": source // 3,
        "batches_completed": source // 3})


def test_initial_readiness_rejects_insufficient_source_throughput_and_stalled_application_acks():
    slow_source = _synthetic_bounded_readiness_samples()
    for sample in slow_source:
        if 5.0 <= sample["elapsed_seconds"] <= 10.0:
            _set_synthetic_flow_counts(sample, source=12, application_ack=9)
    insufficient = _evaluate_initial_delivery_readiness(
        slow_source, initial_witnesses_verified=True, timeout_seconds=20)
    assert insufficient["readiness_passed"] is False
    assert "source_progress_stalled" in insufficient["reason_codes"]
    assert "successive_application_ack_progress_not_proven" in insufficient["reason_codes"]

    stalled_acks = _synthetic_bounded_readiness_samples()
    for sample in stalled_acks:
        if 5.0 <= sample["elapsed_seconds"] <= 10.0:
            _set_synthetic_flow_counts(sample,
                source=sample["queue"]["live_source_count"], application_ack=9)
    stalled = _evaluate_initial_delivery_readiness(
        stalled_acks, initial_witnesses_verified=True, timeout_seconds=20)
    assert stalled["readiness_passed"] is False
    assert "application_ack_progress_stalled" in stalled["reason_codes"]


def test_initial_readiness_rejects_increasing_age_resets_flow_mismatch_and_stale_diagnostics():
    increasing_age = _synthetic_bounded_readiness_samples()
    for sample in increasing_age:
        sample["queue"]["oldest_live_pending_age_seconds"] = (
            1.0 + sample["elapsed_seconds"] * 0.25)
    assert increasing_age[-1]["queue"]["oldest_live_pending_age_seconds"] > 5.0
    aged = _evaluate_initial_delivery_readiness(
        increasing_age, initial_witnesses_verified=True, timeout_seconds=20)
    assert aged["readiness_passed"] is False
    assert "oldest_live_pending_exceeds_age_bound" in aged["reason_codes"]

    reset = _synthetic_bounded_readiness_samples()
    reset[10]["consumer"]["metrics"]["received"] -= 1
    reset_evidence = _evaluate_initial_delivery_readiness(
        reset, initial_witnesses_verified=True, timeout_seconds=20)
    assert reset_evidence["readiness_passed"] is False
    assert "consumer_progress_counters_not_monotonic" in reset_evidence["reason_codes"]

    inconsistent = _synthetic_bounded_readiness_samples()
    inconsistent[10]["queue"]["live_inflight_count"] += 1
    flow_evidence = _evaluate_initial_delivery_readiness(
        inconsistent, initial_witnesses_verified=True, timeout_seconds=20)
    assert flow_evidence["readiness_passed"] is False
    assert "sqlite_live_flow_balance_unverified" in flow_evidence["reason_codes"]

    stale_sender = _synthetic_bounded_readiness_samples()
    stale_sender[10]["sender"]["sample_age_seconds"] = 13.0
    sender_evidence = _evaluate_initial_delivery_readiness(
        stale_sender, initial_witnesses_verified=True, timeout_seconds=20)
    assert sender_evidence["readiness_passed"] is False
    assert "gateway_sender_unhealthy_or_stale" in sender_evidence["reason_codes"]

    stale_consumer = _synthetic_bounded_readiness_samples()
    stale_consumer[10]["consumer"]["sample_age_seconds"] = 3.0
    consumer_evidence = _evaluate_initial_delivery_readiness(
        stale_consumer, initial_witnesses_verified=True, timeout_seconds=20)
    assert consumer_evidence["readiness_passed"] is False
    assert "consumer_diagnostic_missing_stale_or_unhealthy" in consumer_evidence["reason_codes"]


def test_recent_sender_metrics_cannot_mask_gateway_process_termination():
    samples = _synthetic_bounded_readiness_samples()
    samples[10]["gateway_process_alive"] = False
    evidence = _evaluate_initial_delivery_readiness(
        samples, initial_witnesses_verified=True, timeout_seconds=20)
    assert evidence["readiness_passed"] is False
    assert evidence["gateway_process_alive_sample_count"] == 40
    assert "gateway_sender_unhealthy_or_stale" in evidence["reason_codes"]

def test_initial_drain_classification_uses_application_ack_delta_not_send_call_counts():
    samples = [
        {"elapsed_seconds": 0.0,
            "queue": {"pending": 1, "source_read_count": 3, "application_ack_count": 3},
            "sender": {"healthy": True, "network_loop_alive": True,
                "successful_send_calls": 1,
                "mqtt_transport_metrics": {"published": 1, "broker_puback": 1,
                    "application_ack": 3}}},
        {"elapsed_seconds": 1.0,
            "queue": {"pending": 2, "source_read_count": 4, "application_ack_count": 3},
            "sender": {"healthy": True, "network_loop_alive": True,
                "successful_send_calls": 99,
                "mqtt_transport_metrics": {"published": 10, "broker_puback": 9,
                    "application_ack": 3}}},
    ]

    result = _queue_drain_classification(samples, drained=False)

    assert result["classification"] == "application_ack_delay_or_loss"
    assert result["published_delta"] == 9
    assert result["broker_puback_delta"] == 8
    assert result["application_ack_delta"] == 0


def test_initial_queue_classifications_distinguish_small_live_growth_and_stalled_sender():
    def sample(elapsed, pending, source, ack, *, healthy=True, published=None,
               broker=None, application_ack=None):
        return {"elapsed_seconds": elapsed,
            "queue": {"pending": pending, "live_pending": pending, "history_pending": 0,
                "in_flight": pending, "blocked_pending": 0, "failed": 0,
                "error_queue": 0, "retry_deferred": 0,
                "source_read_count": source, "application_ack_count": ack},
            "sender": {"healthy": healthy, "network_loop_alive": healthy,
                "sender_task_alive": healthy, "successful_send_calls": 999,
                "mqtt_transport_metrics": {"published": published if published is not None else source,
                    "broker_puback": broker if broker is not None else source,
                    "application_ack": application_ack if application_ack is not None else ack}}}

    bounded = _queue_drain_classification([
        sample(0, 1, 10, 10, published=10, broker=10, application_ack=10),
        sample(1, 1, 12, 13, published=13, broker=13, application_ack=13),
    ], drained=False)
    assert bounded["classification"] == "bounded_live_traffic"
    assert bounded["small_queue_limit"] == 4
    assert "bounded_live_traffic" in bounded["observed_classifications"]

    growing = _queue_drain_classification([
        sample(0, 1, 10, 10), sample(1, 2, 12, 11),
        sample(2, 3, 14, 12), sample(3, 4, 16, 13),
    ], drained=False)
    assert growing["classification"] == "growing_backlog"
    assert growing["growing_backlog_windows"] == 3
    assert growing["source_rate_per_second"] > growing["application_ack_rate_per_second"]

    stalled = _queue_drain_classification([
        sample(0, 2, 10, 10), sample(1, 2, 10, 10, healthy=False),
    ], drained=False)
    assert stalled["classification"] == "sender_no_progress"
    assert stalled["sender_healthy"] is False


def test_initial_drain_delay_probe_summarizes_sampled_queue_without_exporting_fingerprint(tmp_path):
    fingerprint = "a" * 64
    (tmp_path / "persist-delay-entered.json").write_text(json.dumps({
        "message_id_sha256": fingerprint, "requested_delay_ms": 4500,
        "entered_unix_seconds": 100.0,
    }), encoding="utf-8")
    (tmp_path / "persist-delay-applied.json").write_text(json.dumps({
        "message_id_sha256": fingerprint, "requested_delay_ms": 4500,
        "observed_delay_ms": 4510.0, "applied_unix_seconds": 104.51,
    }), encoding="utf-8")
    evidence = {"samples": [
        {"sampled_unix_seconds": stamp,
            "queue": {"pending": 1, "in_flight": 1,
                "oldest_pending_age_seconds": stamp - 100,
                "source_read_count": index + 10,
                "application_ack_count": 4},
            "consumer": {"metrics": {"worker_active": 1}}}
        for index, stamp in enumerate((100.5, 101.0, 101.5, 102.0, 102.5,
            103.0, 103.5, 104.0))]}

    result = _initial_drain_delay_probe(tmp_path, evidence, enabled=True,
        requested_delay_ms=4500)

    assert result["passed"] is True
    assert result["fault_entered"] is result["fault_applied"] is True
    assert result["fingerprint_match"] is result["fault_delay_matches"] is True
    assert result["entered_count"] == result["applied_count"] == 1
    assert result["total_observed_delay_ms"] == 4510
    assert result["sample_count_during_delay"] == 8
    assert result["queue_peak_pending_during_delay"] == 1
    assert result["oldest_pending_age_peak_seconds_during_delay"] == 4.0
    assert result["active_worker_sample_count"] == 8
    assert fingerprint not in json.dumps(result)


def test_initial_delay_probe_samples_only_its_fault_window_and_keeps_bounded_queue_evidence(
        monkeypatch, tmp_path):
    import time as time_module
    import phase252_gateway_mqtt_acceptance as runner

    control_dir = tmp_path / "delay-control"
    control_dir.mkdir()
    fingerprint = "b" * 64
    started = time_module.time()
    (control_dir / "persist-delay-entered.json").write_text(json.dumps({
        "message_id_sha256": fingerprint, "message_id_sha256s": [fingerprint],
        "requested_delay_ms": 2500, "requested_delay_count": 1,
        "entered_count": 1, "entered_unix_seconds": started + 0.03,
    }))
    (control_dir / "persist-delay-applied.json").write_text(json.dumps({
        "message_id_sha256": fingerprint, "message_id_sha256s": [fingerprint],
        "requested_delay_ms": 2500, "requested_delay_count": 1,
        "applied_count": 1, "observed_delay_ms": 2510.0,
        "total_observed_delay_ms": 2510.0, "applied_unix_seconds": started + 0.15,
    }))
    queue = {"pending": 1, "live_pending": 1, "history_pending": 0,
        "failed": 0, "error_queue": 0, "blocked_pending": 0,
        "expired_leases": 0, "retry_deferred": 0,
        "in_flight": 1, "eligible_pending": 0, "eligible_live": 0,
        "eligible_history": 0, "lease_owned": 1, "active_leases": 1,
        "oldest_pending_age_seconds": 2.4, "oldest_live_pending_age_seconds": 2.4,
        "retry_categories": {}, "blocked_categories": {},
        "source_read_count": 9, "application_ack_count": 8,
        "live_source_count": 9, "live_application_ack_count": 8,
        "live_publish_attempt_count": 9, "live_broker_puback_count": 9,
        "live_inflight_count": 1}
    monkeypatch.setattr(runner, "sqlite_mqtt_queue_state", lambda *_args, **_kwargs: dict(queue))

    class ApiClient:
        def latest_consumer_diagnostic(self):
            return {"metrics": {"worker_active": 1}}

    samples = _capture_initial_drain_delay_samples(tmp_path / "gateway.sqlite3",
        control_dir, ApiClient(), timeout_seconds=1, poll_interval=0.01)
    evidence = _initial_drain_delay_probe(control_dir, {"samples": samples},
        enabled=True, requested_delay_ms=2500)

    assert len(samples) >= 10
    assert evidence["passed"] is True
    assert evidence["sample_count_during_delay"] >= 3
    assert evidence["queue_peak_pending_during_delay"] == 1
    assert evidence["oldest_pending_age_peak_seconds_during_delay"] == 2.4
    assert evidence["active_worker_sample_count"] >= 3
    assert fingerprint not in json.dumps(evidence)


def test_forged_ack_probe_waits_for_terminal_publish_evidence(tmp_path):
    control_dir = tmp_path / "control"
    control_dir.mkdir()
    fingerprint = hashlib.sha256(b"private-message-id").hexdigest()

    def publish_after_hold_marker():
        time.sleep(0.12)
        (control_dir / "forged-ack-published.json").write_text(json.dumps({
            "message_id_sha256": fingerprint,
            "broker_puback_observed": True,
        }), encoding="utf-8")

    publisher = threading.Thread(target=publish_after_hold_marker)
    publisher.start()
    evidence = _wait_for_forged_ack_probe_evidence(control_dir, fingerprint,
        timeout=1.0, interval=0.01)
    publisher.join(timeout=1)

    assert evidence["status"] == "passed"
    assert evidence["broker_puback_observed"] is True
    assert evidence["waited_seconds"] >= 0.08
    assert fingerprint not in json.dumps(evidence)


def test_forged_ack_probe_returns_safe_publisher_failure_evidence(tmp_path):
    fingerprint = hashlib.sha256(b"private-message-id").hexdigest()
    (tmp_path / "forged-ack-publish-failed.json").write_text(json.dumps({
        "message_id_sha256": fingerprint,
        "failure_reason": "publisher_exception",
        "publisher_exception_class": "RuntimeError",
        "exception_message": "private payload must not escape",
    }), encoding="utf-8")

    evidence = _wait_for_forged_ack_probe_evidence(tmp_path, fingerprint,
        timeout=0.1, interval=0.01)

    assert {key: value for key, value in evidence.items() if key != "waited_seconds"} == {
        "status": "failed", "broker_puback_observed": False,
        "failure_reason": "publisher_exception",
        "publisher_exception_class": "RuntimeError",
    }
    assert 0 <= evidence["waited_seconds"] <= 0.1
    assert "private payload" not in json.dumps(evidence)
    assert fingerprint not in json.dumps(evidence)


def test_precommit_puback_probe_waits_for_gateway_audit_event(tmp_path):
    from uuid import uuid4
    from gateway.core import StoreAndForward

    path = tmp_path / "precommit-puback.sqlite3"
    store = StoreAndForward(str(path), audit_enabled=True)
    message_id = str(uuid4())
    store.enqueue({"message_id": message_id,
        "timestamp": datetime.now(timezone.utc).isoformat(), "values": {}})
    with store.lock:
        store._audit_locked("mqtt_publish_started", message_id)
        store.db.commit()

    def record_puback():
        time.sleep(0.12)
        with store.lock:
            store._audit_locked("mqtt_broker_puback", message_id)
            store.db.commit()

    writer = threading.Thread(target=record_puback)
    writer.start()
    try:
        evidence, diagnostic = _wait_for_precommit_puback_evidence(
            path, message_id, timeout=0.8, interval=0.01)
        writer.join(timeout=1)
        assert not writer.is_alive()
        assert diagnostic["status"] == "passed"
        assert diagnostic["order_verified"] is True
        assert diagnostic["outbox_pending"] is True
        assert diagnostic["publish_started_count"] == 1
        assert diagnostic["broker_puback_count"] == 1
        assert diagnostic["sample_count"] >= 2
        assert diagnostic["waited_seconds"] >= 0.08
        assert evidence["outbound"] is True
        assert message_id not in json.dumps(diagnostic)
    finally:
        writer.join(timeout=1)
        store.close()


def test_precommit_puback_probe_reports_timeout_without_claiming_broker_confirmation(tmp_path):
    from uuid import uuid4
    from gateway.core import StoreAndForward

    path = tmp_path / "precommit-puback-timeout.sqlite3"
    store = StoreAndForward(str(path), audit_enabled=True)
    message_id = str(uuid4())
    store.enqueue({"message_id": message_id,
        "timestamp": datetime.now(timezone.utc).isoformat(), "values": {}})
    with store.lock:
        store._audit_locked("mqtt_publish_started", message_id)
        store.db.commit()
    try:
        evidence, diagnostic = _wait_for_precommit_puback_evidence(
            path, message_id, timeout=0.04, interval=0.01)
        assert evidence["outbound"] is True
        assert diagnostic["status"] == "timeout"
        assert diagnostic["order_verified"] is False
        assert diagnostic["publish_started_count"] == 1
        assert diagnostic["broker_puback_count"] == 0
        assert diagnostic["sample_count"] > 1
        assert message_id not in json.dumps(diagnostic)
    finally:
        store.close()


def test_runner_samples_initial_delay_after_readiness_without_weakening_the_fixed_bounds():
    source = (ROOT / "scripts/phase252_gateway_mqtt_acceptance.py").read_text(encoding="utf-8")
    run_body = ast.get_source_segment(source, next(node for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.FunctionDef) and node.name == "run"))
    assert run_body is not None
    readiness = run_body.index("_capture_initial_delivery_readiness(")
    fault_plan = run_body.index("_write_fault_plan(control_dir, {", readiness)
    delay_samples = run_body.index("_capture_initial_drain_delay_samples(", fault_plan)
    recovery_fail_closed = run_body.index("_remote_latency_readiness_recovery_failed(", readiness)
    history_seed = run_body.index('stage = "historical_seed"', readiness)
    assert readiness < fault_plan < delay_samples
    assert recovery_fail_closed < history_seed
    assert "and not remote_latency_enabled" not in run_body[readiness:history_seed]
    delay_gate = run_body.index('raise RuntimeError("mqtt_initial_drain_delay_not_observed")', delay_samples)
    delay_gate_start = run_body.rindex("if (delay_probe_enabled", delay_samples, delay_gate)
    delay_gate_source = run_body[delay_gate_start:delay_gate]
    assert "if (delay_probe_enabled" in delay_gate_source
    assert "remote_latency_enabled" not in delay_gate_source
    assert INITIAL_READINESS_TIMEOUT_SECONDS == 20.0
    assert _initial_readiness_bounds()["max_oldest_live_pending_age_seconds"] == 5.0


def test_remote_latency_uses_a_readiness_safe_delay_profile_and_resets_sustained_trace():
    integration_source = (ROOT / "tests/integration/test_gateway_cloud_backlog.py").read_text(encoding="utf-8")
    integration_tree = ast.parse(integration_source)
    controller_node = next(node for node in ast.walk(integration_tree)
        if isinstance(node, ast.FunctionDef)
        and node.name == "_run_phase252_cli_with_latency_controller")
    controller_body = ast.get_source_segment(integration_source, controller_node)
    assert controller_body is not None
    assert "maximum_ms = (minimum_ms if phase == \"readiness\"" in controller_body
    assert "PHASE252_REMOTE_LATENCY_MAX_MS" in controller_body
    assert '"phase_delay_ranges_ms": {}' in controller_body
    assert '"requested_delay_range_ms"' in controller_body

    runner_source = (ROOT / "scripts/phase252_gateway_mqtt_acceptance.py").read_text(encoding="utf-8")
    runner_node = next(node for node in ast.walk(ast.parse(runner_source))
        if isinstance(node, ast.FunctionDef) and node.name == "run")
    run_body = ast.get_source_segment(runner_source, runner_node)
    assert run_body is not None
    steady_window = run_body.index('stage = "steady_workload_window"')
    trace_reset = run_body.index("remote_latency_sustained_trace_reset = api_client.reset_synthetic_ack_stage_trace()",
        steady_window)
    sustained_enable = run_body.index('remote_latency_start_boundary = _request_remote_latency_boundary(',
        steady_window)
    assert trace_reset < sustained_enable
    assert '"sustained_stage_trace_reset": remote_latency_sustained_trace_reset' in run_body


def test_remote_latency_recovery_wait_requires_a_valid_live_queue_age_or_empty_queue():
    assert _remote_latency_queue_recovered({
        "live_pending": 1, "oldest_live_pending_age_seconds": 4.999}) is True
    assert _remote_latency_queue_recovered({
        "live_pending": 1, "oldest_live_pending_age_seconds": 5.0}) is False
    assert _remote_latency_queue_recovered({
        "live_pending": 1, "oldest_live_pending_age_seconds": None}) is False
    empty_queue = {"pending": 0, "live_pending": 0, "history_pending": 0,
        "in_flight": 0, "blocked_pending": 0, "failed": 0,
        "error_queue": 0, "retry_deferred": 0,
        "oldest_live_pending_age_seconds": None}
    assert _remote_latency_queue_recovered(empty_queue) is True
    assert _remote_latency_queue_recovered({**empty_queue, "failed": 1}) is False
    assert _remote_latency_queue_recovered({
        "oldest_live_pending_age_seconds": None}) is False
    assert _remote_latency_queue_recovered({
        "live_pending": True, "oldest_live_pending_age_seconds": 0.0}) is False
    assert _remote_latency_queue_recovered(None) is False


def test_remote_latency_readiness_recovery_records_capture_and_fails_closed():
    recovery_passed = {"readiness_passed": True, "timed_out": False,
        "waited_seconds": 20.0, "sample_count": 41}
    calls = []

    def capture_passed():
        calls.append("capture")
        return recovery_passed

    recovered = _capture_remote_latency_readiness_recovery(
        {"readiness_passed": False}, capture_readiness_window=capture_passed,
        recovered_from_remote_latency=lambda: calls.append("recovered") or True,
        recovery_timeout_seconds=1)
    assert recovered["attempted"] is True
    assert recovered["wait_succeeded"] is True
    assert recovered["result"] is recovery_passed
    assert calls == ["recovered", "capture"]
    assert recovered["capture_start_monotonic_ns"] <= recovered["capture_stop_monotonic_ns"]
    assert _remote_latency_readiness_recovery_failed(recovered) is False

    calls.clear()
    timed_out_wait = _capture_remote_latency_readiness_recovery(
        {"readiness_passed": False}, capture_readiness_window=capture_passed,
        recovered_from_remote_latency=lambda: calls.append("not-recovered") or False,
        recovery_timeout_seconds=0)
    # Capture is still retained after the bounded recovery wait expires, but the gate fails.
    assert timed_out_wait["wait_succeeded"] is False
    assert timed_out_wait["result"] is recovery_passed
    assert calls == ["not-recovered", "capture"]
    assert _remote_latency_readiness_recovery_failed(timed_out_wait) is True

    failed_capture = _capture_remote_latency_readiness_recovery(
        {"readiness_passed": False},
        capture_readiness_window=lambda: {"readiness_passed": False, "timed_out": True},
        recovered_from_remote_latency=lambda: True, recovery_timeout_seconds=1)
    assert failed_capture["wait_succeeded"] is True
    assert _remote_latency_readiness_recovery_failed(failed_capture) is True
    not_needed = _capture_remote_latency_readiness_recovery(
        {"readiness_passed": True},
        capture_readiness_window=lambda: pytest.fail("unexpected recovery capture"),
        recovered_from_remote_latency=lambda: pytest.fail("unexpected recovery wait"))
    assert not_needed["attempted"] is False
    assert _remote_latency_readiness_recovery_failed(not_needed) is False


def test_mqtt_historical_timing_report_is_allowlisted_without_ids():
    from cloud_integration_report import sanitize_gateway_mqtt

    stamp = datetime.now(timezone.utc).isoformat()
    private_id = "00000000-0000-4000-8000-000000009999"
    requests = [{
        "attempt_index": 1,
        "request_index": index + 1,
        "message_count": 250,
        "started_at_utc": stamp,
        "finished_at_utc": stamp,
        "start_offset_ms": index * 10.0,
        "end_offset_ms": index * 10.0 + 5.0,
        "http_elapsed_ms": 5.0,
        "database_query_ms": {"telemetry": 1.0, "receipts": 2.0, "total": 3.0},
        "message_id": private_id,
        "credential": "must-not-survive",
    } for index in range(14)]
    raw = {
        "history_seed_timing": {
            "record_creation_started_at_utc": stamp,
            "record_creation_finished_at_utc": stamp,
            "record_creation_elapsed_seconds": 0.25,
            "record_count": 3500,
            "sqlite_enqueue_started_at_utc": stamp,
            "sqlite_enqueue_finished_at_utc": stamp,
            "sqlite_enqueue_elapsed_seconds": 1.5,
            "reconciliation_wait_started_at_utc": stamp,
            "reconciliation_wait_started_after_record_creation_start_seconds": 120.0,
            "reconciliation_wait_started_after_record_creation_finish_seconds": 119.75,
            "reconciliation_wait_started_after_sqlite_enqueue_start_seconds": 1.5,
            "reconciliation_wait_started_after_sqlite_enqueue_finish_seconds": 0.0,
            "last_durable_ack_commit_at_utc": stamp,
            "last_durable_ack_commit_after_record_creation_start_seconds": 179.0,
            "last_durable_ack_commit_after_record_creation_finish_seconds": 178.75,
            "last_durable_ack_commit_after_sqlite_enqueue_start_seconds": 60.5,
            "last_durable_ack_commit_after_sqlite_enqueue_finish_seconds": 59.0,
            "application_ack_ids_observed_at_utc": stamp,
            "independent_reconciliation_finished_at_utc": stamp,
            "unexpected_private_data": private_id,
        },
        "phase_cohort_reconciliation": {"historical_backlog": {
            "cohort_id_set_sha256": "a" * 64,
            "cohort_count": 3500,
            "elapsed_seconds": 182.864,
            "deadline_seconds": 180.0,
            "passed": False,
            "timing": {
                "reconciliation_started_at_utc": stamp,
                "reconciliation_finished_at_utc": stamp,
                "reconciliation_finished_offset_ms": 182864.0,
                "reconciliation_elapsed_ms": 182864.0,
                "application_ack_ids_observed_at_utc": stamp,
                "application_ack_ids_observed_offset_ms": 15000.0,
                "last_application_ack_event_at_utc": stamp,
                "last_application_ack_event_offset_ms": -5000.0,
                "durable_ack_commit_event_count": 3500,
                "last_durable_ack_commit_at_utc": stamp,
                "last_durable_ack_commit_offset_ms": -6000.0,
                "all_durable_ack_commit_events_observed_at_utc": stamp,
                "all_durable_ack_commit_events_observed_offset_ms": 1.0,
                "evidence_queries": {
                    "batch_size": 250,
                    "attempt_count": 1,
                    "request_count": 14,
                    "request_rows_truncated": False,
                    "request_total_ms": 70000.0,
                    "database_query_ms": {"telemetry": 10000.0, "receipts": 20000.0,
                        "total": 30000.0},
                    "requests": requests,
                },
                "private_message_id": private_id,
            },
        }},
    }

    clean = sanitize_gateway_mqtt(raw, requested=True)
    timing = clean["phase_cohort_reconciliation"]["historical_backlog"]["timing"]
    evidence = timing["evidence_queries"]

    assert clean["history_seed_timing"]["record_count"] == 3500
    assert clean["history_seed_timing"]["record_creation_elapsed_seconds"] == 0.25
    assert clean["history_seed_timing"]["reconciliation_wait_started_at_utc"] == stamp
    assert clean["history_seed_timing"][
        "reconciliation_wait_started_after_record_creation_finish_seconds"] == 119.75
    assert clean["history_seed_timing"][
        "last_durable_ack_commit_after_sqlite_enqueue_finish_seconds"] == 59.0
    assert timing["last_durable_ack_commit_offset_ms"] == -6000.0
    assert timing["last_application_ack_event_offset_ms"] == -5000.0
    assert timing["reconciliation_elapsed_ms"] == 182864.0
    assert evidence["request_count"] == 14 and len(evidence["requests"]) == 14
    assert evidence["database_query_ms"] == {
        "telemetry": 10000.0, "receipts": 20000.0, "total": 30000.0}
    assert all("message_id" not in item and "credential" not in item
        for item in evidence["requests"])
    rendered = json.dumps(clean)
    assert private_id not in rendered and "must-not-survive" not in rendered
    assert "unexpected_private_data" not in rendered


def test_remote_latency_readiness_recovery_summary_is_sanitized():
    from cloud_integration_report import sanitize_gateway_mqtt

    clean = sanitize_gateway_mqtt({"remote_latency_readiness_recovery": {
        "attempted": True, "wait_succeeded": False, "wait_seconds": 45.0,
        "capture_start_monotonic_ns": 123, "private_id": "must-not-survive",
        "result": {"readiness_passed": False, "timed_out": True,
            "classification": "diagnostics_unavailable_or_stale", "waited_seconds": 20.0,
            "sample_count": 41, "peak_oldest_live_pending_age_seconds": 5.488,
            "samples": [{"private_id": "must-not-survive"}]}}}, requested=True)
    recovery = clean["remote_latency_readiness_recovery"]
    assert recovery == {
        "attempted": True, "wait_succeeded": False, "wait_seconds": 45.0,
        "capture_passed": False, "capture_timed_out": True,
        "capture_classification": "diagnostics_unavailable_or_stale",
        "capture_waited_seconds": 20.0, "capture_sample_count": 41,
        "capture_peak_oldest_live_pending_age_seconds": 5.488}
    assert "private_id" not in json.dumps(clean)


def test_sustained_delay_probe_requires_matching_bounded_event_cohorts_and_reports_aggregate_time(tmp_path):
    from phase252_gateway_mqtt_acceptance import _initial_drain_delay_probe

    hashes = [f"{index:x}" * 64 for index in (1, 2, 3)]
    (tmp_path / "persist-delay-entered.json").write_text(json.dumps({
        "message_id_sha256": hashes[0], "message_id_sha256s": hashes,
        "requested_delay_ms": 2500, "requested_delay_count": 3,
        "entered_count": 3, "entered_unix_seconds": 100.0,
        "latest_entered_unix_seconds": 105.0,
    }), encoding="utf-8")
    (tmp_path / "persist-delay-applied.json").write_text(json.dumps({
        "message_id_sha256": hashes[0], "message_id_sha256s": hashes,
        "requested_delay_ms": 2500, "requested_delay_count": 3,
        "applied_count": 3, "observed_delay_ms": 2510,
        "total_observed_delay_ms": 7530, "applied_unix_seconds": 107.53,
        "first_applied_unix_seconds": 102.51,
    }), encoding="utf-8")
    evidence = {"samples": [
        {"sampled_unix_seconds": stamp,
            "queue": {"pending": 1, "oldest_pending_age_seconds": stamp - 100,
                "source_read_count": int(stamp - 100),
                "application_ack_count": int((stamp - 100) // 2)},
            "consumer": {"metrics": {"worker_active": 1}}}
        for stamp in (100.5, 101.0, 101.5, 102.0, 102.5, 103.0,
            103.5, 104.0, 104.5, 105.0, 105.5, 106.0, 106.5,
            107.0, 107.5)]}

    result = _initial_drain_delay_probe(tmp_path, evidence, enabled=True,
        requested_delay_ms=2500, requested_delay_count=3)

    assert result["passed"] is True
    assert result["fingerprint_match"] is result["fault_delay_matches"] is True
    assert result["entered_count"] == result["applied_count"] == 3
    assert result["observed_delay_ms"] == 2510
    assert result["total_observed_delay_ms"] == 7530
    assert result["sample_count_during_delay"] == 15
    assert all(fingerprint not in json.dumps(result) for fingerprint in hashes)

    incomplete = json.loads((tmp_path / "persist-delay-applied.json").read_text())
    incomplete["message_id_sha256s"] = hashes[:2]
    incomplete["applied_count"] = 2
    (tmp_path / "persist-delay-applied.json").write_text(json.dumps(incomplete), encoding="utf-8")
    failed = _initial_drain_delay_probe(tmp_path, evidence, enabled=True,
        requested_delay_ms=1500, requested_delay_count=3)
    assert failed["passed"] is False
    assert failed["fingerprint_match"] is False


def test_gateway_shutdown_queue_diagnostics_are_phase_distinguished_and_bounded(tmp_path):
    import math
    from uuid import uuid4
    from gateway.core import StoreAndForward

    store = StoreAndForward(str(tmp_path / "gateway.sqlite3"), audit_enabled=True)
    message_id = str(uuid4())
    store.enqueue({"message_id": message_id,
        "timestamp": datetime.now(timezone.utc).isoformat(), "values": {"private": "not-exported"}})
    assert len(store.claim("live", 1, "snapshot-owner", lease_seconds=5)) == 1
    snapshot = store.diagnostic_snapshot()
    assert snapshot["pending"] == snapshot["live_pending"] == 1
    assert snapshot["in_flight"] == snapshot["lease_owned"] == snapshot["active_leases"] == 1
    assert snapshot["eligible_pending"] == 0
    assert isinstance(snapshot["oldest_pending_age_seconds"], (int, float))
    assert math.isfinite(snapshot["oldest_pending_age_seconds"])
    assert message_id not in json.dumps(snapshot)
    store.close()


def test_shutdown_progress_reader_keeps_failure_and_post_source_stop_phases_separate(tmp_path):
    path = tmp_path / "gateway-shutdown.json"
    path.write_text(json.dumps({
        "shutdown_reason": "normal_exit",
        "queue_after_source_stop": {"pending": 3, "live_pending": 2,
            "in_flight": 1, "oldest_pending_age_seconds": 4.25,
            "retry_categories": {"mqtt_publish_conn_lost": 1,
                "private exception text": 10}},
        "queue_after_drain": {"pending": 1, "blocked_pending": 1},
        "sender_after_source_stop": {"mqtt_transport_metrics": {
            "published": 5, "broker_puback": 4, "application_ack": 2,
            "application_ack_latency_ms": {"count": 0, "p50": None,
                "p95": None, "max": None}},
            "mqtt_sender_lifecycle": {"healthy": True, "successful_send_calls": 7,
                "last_ack_count": 0}, "mqtt_sender_healthy": True},
        "mqtt_transport_metrics": {"published": 8, "broker_puback": 7,
            "application_ack": 6},
        "mqtt_sender_lifecycle": {"healthy": True, "successful_send_calls": 9},
        "mqtt_sender_healthy": True, "drain_timed_out": True,
    }), encoding="utf-8")

    result = _read_gateway_shutdown_progress(path)

    assert result["queue_after_source_stop"]["pending"] == 3
    assert result["queue_after_source_stop"]["retry_categories"] == {"mqtt_publish_conn_lost": 1}
    assert result["queue_after_drain"]["pending"] == 1
    assert result["queue_after_drain"]["oldest_pending_age_seconds"] is None
    assert result["sender_after_source_stop"]["mqtt_transport_metrics"]["application_ack"] == 2
    assert result["mqtt_transport_metrics"]["application_ack"] == 6
    assert result["drain_timed_out"] is True
    assert "private exception text" not in json.dumps(result)


def test_disposable_postgres_cleanup_imports_text_for_count_verification():
    method = ast.parse(textwrap.dedent(inspect.getsource(_DisposablePostgresFixtureCleanup.cleanup)))
    imported_names = {
        alias.name for node in ast.walk(method)
        if isinstance(node, ast.ImportFrom) and node.module == "sqlalchemy"
        for alias in node.names
    }
    text_calls = [node for node in ast.walk(method)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "text"]
    assert "text" in imported_names
    assert text_calls


def test_gateway_script_entrypoint_can_import_repository_package():
    result = subprocess.run([sys.executable, str(ROOT / "gateway" / "core.py"), "--help"],
        cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert "--config" in result.stdout
    assert "ModuleNotFoundError" not in result.stderr


def test_runner_startup_dependencies_import_in_clean_process_without_database_configuration(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    code = textwrap.dedent("""\
        import importlib.util, json, os, sys
        from pathlib import Path
        root = Path(sys.argv[1]).resolve()
        sys.path.insert(0, str(root / "scripts"))
        import phase252_gateway_mqtt_acceptance as runner
        from gateway.core import StoreAndForward
        from mqtt_protocol import topic_for
        from simulator.server import FactorySimulator
        from phase231_mac_benchmark import FixtureCleanup
        cleanup_path = root / "scripts" / "cloud_cleanup_preflight.py"
        spec = importlib.util.spec_from_file_location("phase231_cleanup_preflight", cleanup_path)
        assert spec is not None and spec.loader is not None
        cleanup = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cleanup)
        from backend.scripts.disposable_pg_preflight import disposable_pg_environment_is_valid
        print(json.dumps({
            "gateway_core": StoreAndForward.__name__,
            "mqtt_protocol": callable(topic_for),
            "simulator": FactorySimulator.__name__,
            "real_cloud_fixture_cleanup": FixtureCleanup.__name__,
            "cleanup_preflight": callable(cleanup.verify_cleanup_readonly),
            "disposable_preflight": callable(disposable_pg_environment_is_valid),
            "repository_root_added": str(root) in sys.path,
            "database_url_absent": "DATABASE_URL" not in os.environ,
            "protected_dsn_absent": "ERPSON_CLOUD_CLEANUP_DATABASE_URL" not in os.environ,
        }, sort_keys=True))
    """)
    clean_env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "RUNNER_TEMP": str(tmp_path),
        "PYTHONNOUSERSITE": "1",
    }
    result = subprocess.run([sys.executable, "-I", "-c", code, str(ROOT)],
        cwd=tmp_path, env=clean_env, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    imports = json.loads(result.stdout)
    assert imports == {
        "gateway_core": "StoreAndForward",
        "mqtt_protocol": True,
        "simulator": "FactorySimulator",
        "real_cloud_fixture_cleanup": "FixtureCleanup",
        "cleanup_preflight": True,
        "disposable_preflight": True,
        "repository_root_added": True,
        "database_url_absent": True,
        "protected_dsn_absent": True,
    }


def test_real_protected_cli_sanitizes_startup_import_failure_without_workload_or_database(tmp_path):
    runner_temp = tmp_path / "runner"
    hook_dir = tmp_path / "hook"
    home = tmp_path / "home"
    runner_temp.mkdir()
    hook_dir.mkdir()
    home.mkdir()
    probe_state = tmp_path / "activity.json"
    private_db_password = "SYNTHETIC_DB_PASSWORD_DO_NOT_LEAK"
    private_gateway_token = "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789"
    private_ack_key = "SYNTHETIC_ACK_KEY_DO_NOT_LEAK_0123456789"
    private_exception_message = "SYNTHETIC_EXCEPTION_MESSAGE_DO_NOT_LEAK"
    dsn = ("postgresql+psycopg://phase252_test:" + private_db_password
        + "@127.0.0.1:5432/phase252_synthetic?sslmode=disable")
    (hook_dir / "sitecustomize.py").write_text(textwrap.dedent("""\
        import asyncio, builtins, json, os, socket, subprocess
        from pathlib import Path
        state_path = Path(os.environ["PHASE252_STARTUP_PROBE_STATE"])
        state = {"database_connection_attempts": 0, "database_engine_attempts": 0,
                 "child_process_starts": 0}
        def persist():
            state_path.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        persist()
        original_connect = socket.socket.connect
        def guarded_connect(sock, address):
            if isinstance(address, tuple) and len(address) > 1 and address[1] == 5432:
                state["database_connection_attempts"] += 1
                persist()
                raise OSError("synthetic database connection blocked")
            return original_connect(sock, address)
        socket.socket.connect = guarded_connect
        original_popen = subprocess.Popen
        def guarded_popen(*args, **kwargs):
            state["child_process_starts"] += 1
            persist()
            return original_popen(*args, **kwargs)
        subprocess.Popen = guarded_popen
        try:
            import sqlalchemy
            original_create_engine = sqlalchemy.create_engine
            def guarded_create_engine(*args, **kwargs):
                state["database_engine_attempts"] += 1
                persist()
                raise RuntimeError("synthetic database engine blocked")
            sqlalchemy.create_engine = guarded_create_engine
        except BaseException:
            pass
        original_import = builtins.__import__
        def fail_gateway_import(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "gateway.core":
                raise ModuleNotFoundError(
                    "SYNTHETIC_EXCEPTION_MESSAGE_DO_NOT_LEAK "
                    "SYNTHETIC_DB_PASSWORD_DO_NOT_LEAK "
                    "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789",
                    name="gateway")
            return original_import(name, globals, locals, fromlist, level)
        builtins.__import__ = fail_gateway_import
    """), encoding="utf-8")
    report_path = runner_temp / "protected-cli-report.json"
    workdir = runner_temp / "phase252-gateway-mqtt"
    tested_commit = "e1a86c1df4870461b0e0f9c162b6d7e48da52284"
    env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "RUNNER_TEMP": str(runner_temp),
        "GITHUB_SHA": tested_commit,
        "GITHUB_RUN_ID": "99000123462",
        "GITHUB_RUN_ATTEMPT": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": str(hook_dir),
        "PHASE252_STARTUP_PROBE_STATE": str(probe_state),
        "DATABASE_URL": dsn,
        "GATEWAY_TOKEN": private_gateway_token,
        "MQTT_PASSWORD": "SYNTHETIC_MQTT_PASSWORD_DO_NOT_LEAK",
        "MQTT_ACK_SECRET": private_ack_key,
        "ERPSON_MQTT_ACK_SECRET": private_ack_key,
    }
    result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
        "--workdir", str(workdir), "--report", str(report_path),
        "--tested-commit", tested_commit], cwd=tmp_path, env=env,
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    assert result.returncode == 1
    assert report_path.is_file()
    report_text = report_path.read_text(encoding="utf-8")
    report = json.loads(report_text)
    assert report["status"] == "failed" and report["passed"] is False
    assert report["failure_stage"] == "runner_imports"
    assert report["failure_category"] == "ModuleNotFoundError"
    assert report["failure_code"] == "runner_import_failed"
    assert report["workload_started"] is False
    assert report["cleanup_attempted"] is False and report["cleanup_succeeded"] is None
    assert report["tested_commit"] == tested_commit
    assert report["github_run_id"] == "99000123462"
    assert report["github_run_attempt"] == 1
    diagnostic = report["startup_diagnostic"]
    assert diagnostic == {
        "stage": "runner_imports",
        "exception_class": "ModuleNotFoundError",
        "missing_internal_module": "gateway",
        "source_function": "run",
        "source_line": diagnostic["source_line"],
        "workload_started": False,
        "cleanup_attempted": False,
        "cleanup_succeeded": None,
        "tested_commit": tested_commit,
        "github_run_id": "99000123462",
        "github_run_attempt": 1,
    }
    assert type(diagnostic["source_line"]) is int and diagnostic["source_line"] > 0
    source_line = (ROOT / "scripts/phase252_gateway_mqtt_acceptance.py").read_text(
        encoding="utf-8").splitlines()[diagnostic["source_line"] - 1]
    assert "from gateway.core import StoreAndForward" in source_line
    assert set(report["scenario_results"]) == {
        "normal_120s", "historical_3500_live", "broker_120s_recovery",
        "same_sqlite_gateway_restart", "commit_lost_ack_retry",
        "puback_before_persistence", "duplicate_out_of_order_latest",
        "tenant_and_transport_security",
    }
    activity = json.loads(probe_state.read_text(encoding="utf-8"))
    assert activity == {
        "database_connection_attempts": 0,
        "database_engine_attempts": 0,
        "child_process_starts": 0,
    }
    assert list(workdir.iterdir()) == []
    markdown = report_path.with_suffix(".md").read_text(encoding="utf-8")
    combined = report_text + markdown + result.stdout + result.stderr
    for private in (private_db_password, private_gateway_token, private_ack_key,
                    private_exception_message, "SYNTHETIC_MQTT_PASSWORD_DO_NOT_LEAK",
                    "postgresql+psycopg://"):
        assert private not in combined


def test_cli_cleanup_and_reporting_errors_do_not_mask_primary_startup_failure(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    sha = "e1a86c1df4870461b0e0f9c162b6d7e48da52284"
    report_path = tmp_path / "runner-cleanup-failure.json"
    monkeypatch.setenv("GITHUB_RUN_ID", "99000123464")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setattr(sys, "argv", [
        str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
        "--workdir", str(tmp_path / "work"),
        "--report", str(report_path),
        "--tested-commit", sha,
    ])

    def primary_then_secondary(_args, *, report):
        report.update({
            "status": "failed",
            "passed": False,
            "workload_started": False,
            "failure_category": "ModuleNotFoundError",
            "failure_code": "runner_import_failed",
            "failure_stage": "runner_imports",
            "cleanup_attempted": False,
            "cleanup_succeeded": None,
            "startup_diagnostic": {
                "stage": "runner_imports",
                "exception_class": "ModuleNotFoundError",
                "missing_internal_module": "gateway",
                "source_function": "run",
                "source_line": 1945,
                "workload_started": False,
                "cleanup_attempted": False,
                "cleanup_succeeded": None,
                "tested_commit": sha,
                "github_run_id": "99000123464",
                "github_run_attempt": 1,
            },
        })
        raise RuntimeError("SECONDARY_CLEANUP_MESSAGE_DO_NOT_LEAK")

    def report_failure(_raw, _path):
        raise OSError("SECONDARY_REPORT_MESSAGE_DO_NOT_LEAK")

    monkeypatch.setattr(runner, "run", primary_then_secondary)
    monkeypatch.setattr(runner, "write_report", report_failure)

    assert runner.main() == 1
    report_text = report_path.read_text(encoding="utf-8")
    report = json.loads(report_text)
    assert report["failure_category"] == "ModuleNotFoundError"
    assert report["failure_code"] == "runner_import_failed"
    assert report["failure_stage"] == "runner_imports"
    assert report["startup_diagnostic"]["missing_internal_module"] == "gateway"
    assert report["workload_started"] is False
    assert report["cleanup_attempted"] is False and report["cleanup_succeeded"] is None
    assert report["github_run_id"] == "99000123464"
    markdown = report_path.with_suffix(".md").read_text(encoding="utf-8")
    assert "SECONDARY_CLEANUP_MESSAGE_DO_NOT_LEAK" not in report_text + markdown
    assert "SECONDARY_REPORT_MESSAGE_DO_NOT_LEAK" not in report_text + markdown


def test_steady_window_diagnostic_reports_only_counted_source_overlap(tmp_path):
    manifest = tmp_path / "manifest.jsonl"
    history_start = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
    window_start = history_start + timedelta(seconds=10)
    observed = window_start + timedelta(seconds=5)
    values_hash = "a" * 64
    rows = [
        {"message_id": "f9ca39f2-524e-42e8-93c3-f8c5a8e10a12", "machine_id": MACHINES[0],
         "source_timestamp": history_start.isoformat(),
         "source_read_at": (history_start + timedelta(seconds=1)).isoformat(),
         "values_sha256": values_hash},
        {"message_id": "8f671cd0-c262-4e1f-8bf9-1b1bd5ec1472", "machine_id": MACHINES[1],
         "source_timestamp": observed.isoformat(),
         "source_read_at": (observed - timedelta(seconds=2)).isoformat(),
         "values_sha256": values_hash},
    ]
    manifest.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    result = _steady_window_diagnostic(manifest, history_start, window_start, observed)

    assert result == {
        "manifest_read_succeeded": True,
        "manifest_row_count": 2,
        "timestamped_source_read_count": 2,
        "source_reads_since_history_enqueue": 2,
        "source_reads_during_steady_window": 1,
        "latest_source_read_age_seconds": 2.0,
    }


def test_api_sigterm_requires_completed_uvicorn_lifespan_for_graceful_acceptance(tmp_path):
    diagnostics = tmp_path / "api-diagnostics.jsonl"
    diagnostics.write_text("{malformed}\n", encoding="utf-8")
    assert not _api_lifespan_shutdown_completed(diagnostics)
    assert not _api_shutdown_was_graceful(-15, False)
    assert _api_shutdown_was_graceful(0, False)

    diagnostics.write_text(
        json.dumps({"event": "database_pool_summary", "pool_size": 3}) + "\n",
        encoding="utf-8")
    assert _api_lifespan_shutdown_completed(diagnostics)
    assert _api_shutdown_was_graceful(-15, True)
    assert not _api_shutdown_was_graceful(-9, True)


def test_cleanup_failure_code_only_preserves_safe_fixed_identifiers():
    assert _safe_cleanup_failure_code("disposable_cleanup_verification_failed") == (
        "disposable_cleanup_verification_failed")
    assert _safe_cleanup_failure_code("disposable_cleanup_failed_IntegrityError") == (
        "disposable_cleanup_failed_IntegrityError")
    assert _safe_cleanup_failure_code("postgresql://private-password@host/db") is None


def test_runner_accepts_flat_shared_preflight_budget_report(tmp_path, monkeypatch):
    path = tmp_path / "budget.json"
    budget = {
        "runtime_role_connection_limit": 4,
        "configured_pool_size": 3,
        "configured_max_overflow": 0,
        "api_process_count": 1,
        "reserved_connection_budget": 1,
        "other_runtime_pool_budget": 0,
        "planned_connection_budget": 4,
        "within_role_limit": True,
    }
    path.write_text(json.dumps(budget), encoding="utf-8")
    monkeypatch.setenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", str(path))
    assert _preflight_budget() == budget


def test_runner_aggregates_only_bounded_allowlisted_database_failure_evidence(tmp_path):
    path = tmp_path / "diagnostics.jsonl"
    path.write_text(
        json.dumps({"event": "database_connection_failure", "sqlstate": "53300",
            "error_category": "postgres_connection_limit", "failure_count": 2,
            "dsn": "postgresql://NEVER_REPORT"}) + "\n"
        + json.dumps({"event": "database_connection_failure", "sqlstate": "secret",
            "error_category": "private", "failure_count": 1}) + "\n"
        + json.dumps({"event": "database_pool_summary", "failure_count": 99}) + "\n",
        encoding="utf-8")
    assert _read_diagnostic_failures(path) == 3
    assert _read_diagnostic_sqlstates(path) == {
        "failure_event_count": 3,
        "sqlstate_counts": {"53300": 2},
        "error_category_counts": {"postgres_connection_limit": 2},
    }


def test_runner_extracts_safe_paho_and_sender_health_summaries(tmp_path):
    from phase252_gateway_mqtt_acceptance import _safe_transport_snapshot

    log = tmp_path / "gateway.log"
    log.write_text(
        'gateway_mqtt_failure {"exception_class":"MqttPublishFailure",'
        '"paho_return_code":4,"paho_return_symbol":"CONN_REFUSED",'
        '"recoverable":true,"password":"DO_NOT_REPORT"}\n'
        'gateway_mqtt_failure {"exception_class":"MqttPublishFailure",'
        '"paho_return_code":5,"paho_return_symbol":"DO_NOT_REPORT",'
        '"recoverable":true}\n'
        'gateway_metrics {"mqtt_delivery":{"network_loop_alive":true,'
        '"ack_subscription_ready":false,"ack_subscription_request_rc":-4,'
        '"ack_subscription_reason_codes":[131,"PRIVATE"],'
        '"application_ack_callback_valid":7},'
        '"mqtt_scheduler":{"send_calls":8,"acknowledged_messages":4,'
        '"sender_lifecycle":{"healthy":true,"successful_send_calls":2,'
        '"last_exception_class":"MqttPublishFailure"},'
        '"sender_tasks":[{"name":"mqtt-sender","done":false,"cancelled":false}]}}\n',
        encoding="utf-8")
    paho = _gateway_paho_failure_summary(log)
    health = _gateway_sender_health_summary(log)
    sender_progress = _gateway_sender_progress_snapshot(log)
    assert paho["failure_event_count"] == 2
    assert paho["paho_return_codes"] == [
        {"code": 4, "symbol": "CONN_REFUSED", "count": 1},
        {"code": 5, "symbol": None, "count": 1},
    ]
    assert paho["exception_classes"] == ["MqttPublishFailure"]
    assert health["healthy"] is True
    assert health["send_calls"] == 8
    assert health["successful_send_calls"] == 2
    assert health["network_loop_alive"] is True
    assert health["sender_task_alive"] is True
    assert sender_progress["mqtt_transport_metrics"]["application_ack_callback_valid"] == 7
    assert sender_progress["mqtt_transport_metrics"]["ack_subscription_request_rc"] == -4
    assert sender_progress["mqtt_transport_metrics"]["ack_subscription_reason_codes"] == [131]
    assert sender_progress["mqtt_transport_metrics"]["ack_subscription_ready"] is False
    shutdown_metrics = _safe_transport_snapshot({"ack_subscription_request_rc": -4,
        "ack_subscription_reason_codes": [131, "PRIVATE"], "ack_subscription_ready": False,
        "application_ack_callback_valid": 7})
    assert shutdown_metrics["ack_subscription_request_rc"] == -4
    assert shutdown_metrics["ack_subscription_reason_codes"] == [131]
    assert shutdown_metrics["application_ack_callback_valid"] == 7
    assert "DO_NOT_REPORT" not in json.dumps({"paho": paho, "health": health,
        "sender_progress": sender_progress, "shutdown": shutdown_metrics})


def test_api_startup_log_summary_exports_only_safe_failure_classes(tmp_path):
    log = tmp_path / "api.log"
    log.write_text(
        json.dumps({"ok": False, "stage": "postgresql_connection",
            "category": "disposable_database_preflight_failed", "error": "PRIVATE_DSN_VALUE"})
        + "\nTraceback (most recent call last):\n"
        + "  File '/private/worktree/file.py', line 10, in startup\n"
        + "    raise RuntimeError('PRIVATE_DATABASE_DETAIL')\n"
        + "RuntimeError: PRIVATE_DATABASE_DETAIL\n",
        encoding="utf-8")
    result = _startup_log_diagnostic(log)
    assert result == {
        "category": "disposable_database_preflight_failed",
        "stage": "postgresql_connection",
        "exception_class": "RuntimeError",
        "traceback_seen": True,
        "error_line_seen": True,
        "line_count": 5,
        "traceback_frames": [{"function": "startup", "line": 10}],
    }
    assert "PRIVATE" not in json.dumps(result)


def test_gateway_faulthandler_diagnostic_keeps_native_crash_frames_path_free(tmp_path):
    log = tmp_path / "gateway-native-crash.log"
    log.write_text(
        "Fatal Python error: Segmentation fault\n"
        "Current thread 0x000000000000 (most recent call first):\n"
        '  File "/private/worktree/gateway/core.py", line 612 in _send_batch_once\n',
        encoding="utf-8")
    result = _startup_log_diagnostic(log)
    assert result == {
        "category": None,
        "stage": None,
        "exception_class": "SegmentationFault",
        "traceback_seen": True,
        "error_line_seen": True,
        "line_count": 3,
        "traceback_frames": [{"function": "_send_batch_once", "line": 612}],
    }
    assert "/private" not in json.dumps(result)


def test_runner_rejects_timezone_naive_timestamps():
    assert _parse_time("2026-12-11T12:00:00") is None
    parsed = _parse_time("2026-12-11T12:00:00+03:00")
    assert parsed == datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)


def test_mqtt_runner_requires_its_local_tls_fixture_and_container(tmp_path, monkeypatch):
    runner_temp = tmp_path / "runner-temp"
    runner_temp.mkdir()
    ca = runner_temp / "ca.crt"
    ca.write_text("synthetic test CA", encoding="utf-8")
    values = {
        "MQTT_HOST": "localhost", "MQTT_PORT": "18884", "MQTT_TLS_CA": str(ca),
        "MQTT_DATA_DIR": str(runner_temp / "broker-data"),
        "MQTT_USERNAME": "gateway-user", "MQTT_PASSWORD": "gateway-password",
        "ERPSON_MQTT_TEST_CONTAINER": PHASE252_BROKER_CONTAINER,
        "ERPSON_MQTT_GATEWAY_USERNAME": "gateway-user",
        "ERPSON_MQTT_GATEWAY_PASSWORD": "gateway-password",
        "ERPSON_MQTT_CONSUMER_USERNAME": "consumer-user",
        "ERPSON_MQTT_CONSUMER_PASSWORD": "consumer-password",
        "ERPSON_MQTT_OTHER_USERNAME": "other-user",
        "ERPSON_MQTT_OTHER_PASSWORD": "other-password",
        "ERPSON_MQTT_ACK_SECRET": "a" * 40,
        "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED": "true",
        "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR": str(runner_temp / "fault-control"),
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    assert _mqtt_environment(runner_temp)["ERPSON_MQTT_TEST_CONTAINER"] == PHASE252_BROKER_CONTAINER

    monkeypatch.setenv("ERPSON_MQTT_TEST_CONTAINER", "unrelated-container")
    with pytest.raises(RuntimeError, match="mqtt_runner_container_name_invalid"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("ERPSON_MQTT_TEST_CONTAINER", PHASE252_BROKER_CONTAINER)
    monkeypatch.setenv("MQTT_HOST", "mqtt.example.invalid")
    with pytest.raises(RuntimeError, match="mqtt_runner_requires_runner_local_broker"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("MQTT_HOST", "localhost")
    monkeypatch.setenv("MQTT_USERNAME", "other-user")
    with pytest.raises(RuntimeError, match="mqtt_runner_gateway_identity_mismatch"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("MQTT_USERNAME", "gateway-user")
    outside_ca = tmp_path / "outside-ca.crt"
    outside_ca.write_text("not runner-local", encoding="utf-8")
    monkeypatch.setenv("MQTT_TLS_CA", str(outside_ca))
    with pytest.raises(RuntimeError, match="mqtt_runner_tls_ca_missing_or_outside_runner_temp"):
        _mqtt_environment(runner_temp)


def test_gateway_database_isolation_requires_supported_transport_and_no_database_credentials(tmp_path):
    config_path = tmp_path / "gateway.json"
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": False}}), encoding="utf-8")
    assert _gateway_database_isolation_proven(config_path, {"APP_ENV": "cloud_test"})
    for key in ("DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "PGPASSWORD"):
        assert not _gateway_database_isolation_proven(config_path, {key: "postgresql://secret"})
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": True}}), encoding="utf-8")
    assert not _gateway_database_isolation_proven(config_path, {})
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": False},
        "database_url": "postgresql://secret"}), encoding="utf-8")
    assert not _gateway_database_isolation_proven(config_path, {})


def test_actual_phase252_gateway_config_and_source_keep_database_access_local(tmp_path):
    from phase252_gateway_mqtt_acceptance import _GATEWAY_DATABASE_ENV_KEYS, MACHINES, _gateway_database_isolation_proven

    config_path = _gateway_config(
        tmp_path, tmp_path / "gateway.sqlite3", tmp_path / "live-manifest.jsonl",
        transport="mqtt", endpoint="opc.tcp://127.0.0.1:4840/freeopcua/server/",
        base_url="http://127.0.0.1:8000", mqtt={
            "MQTT_HOST": "127.0.0.1", "MQTT_PORT": "8883",
            "ERPSON_MQTT_GATEWAY_USERNAME": "synthetic-gateway",
            "ERPSON_MQTT_GATEWAY_PASSWORD": "runner-local-test-secret",
            "MQTT_TLS_CA": str(tmp_path / "ca.pem"),
            "ERPSON_MQTT_ACK_SECRET": "a" * 40,
        }, gateway_token="not-used-for-mqtt")
    config = json.loads(config_path.read_text(encoding="utf-8"))
    assert config["transport"] == "mqtt"
    assert config["synthetic_mqtt_stage_diagnostics"] is True
    assert config["database"] == {"enabled": False}
    assert len(config["machines"]) == 3
    assert {item["machine_id"] for item in config["machines"]} == set(MACHINES)
    assert _gateway_database_isolation_proven(config_path, {"APP_ENV": "cloud_test"})
    assert not _gateway_database_isolation_proven(config_path, {"PGPASSWORD": "inherited-secret"})
    assert not any(key in config for key in _GATEWAY_DATABASE_ENV_KEYS)
    assert {"MQTT_TLS_CERT", "MQTT_TLS_KEY"}.issubset(_GATEWAY_ENV_KEYS_TO_STRIP)
    assert {"ERPSON_PHASE252_REMOTE_TXN_LATENCY_TEST",
            "ERPSON_PHASE252_REMOTE_LATENCY_CONTROL_DIR"}.issubset(_GATEWAY_ENV_KEYS_TO_STRIP)

    forbidden_clients = {"sqlalchemy", "psycopg", "psycopg2", "asyncpg", "supabase"}
    imported = set()
    for source in (ROOT / "gateway").rglob("*.py"):
        tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".", 1)[0])
    assert "sqlite3" in imported
    assert imported.isdisjoint(forbidden_clients)


def test_sanitized_report_writer_accepts_its_safe_secret_free_boolean(tmp_path):
    path = tmp_path / "mqtt-report.json"
    clean = write_report({
        "schema_version": 2,
        "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt",
        "status": "blocked",
        "passed": False,
        "workload_started": False,
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failed_conditions": ["preflight_blocked"],
    }, path)
    rendered = path.read_text(encoding="utf-8")
    assert clean["secret_free"] is True
    assert "secret_free" in rendered
    assert "preflight_blocked" in rendered
    assert "password" not in rendered.lower()
    assert path.with_suffix(".md").is_file()


def test_static_runner_failure_codes_are_safely_allowlisted():
    source = (ROOT / "scripts" / "phase252_gateway_mqtt_acceptance.py").read_text(encoding="utf-8")
    failure_codes = {
        node.args[0].value
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in {"RuntimeError", "TimeoutError", "AssertionError"}
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    }
    assert failure_codes <= PHASE252_MQTT_FAILURE_CODES
    assert all(code.isascii() and code.islower() and code.replace("_", "").isalnum()
        for code in failure_codes)


def test_failure_diagnostics_are_exactly_allowlisted_and_secret_free(tmp_path):
    path = tmp_path / "mqtt-failure-report.json"
    clean = write_report({
        "schema_version": 2,
        "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt",
        "status": "failed",
        "passed": False,
        "failure_category": "TimeoutError",
        "failure_code": "api_mqtt_readiness_timeout",
        "failure_stage": "api_startup",
        "api_process_alive_at_failure": False,
        "api_process_returncode_at_failure": 2,
        "gateway_process_present_at_failure": True,
        "gateway_process_alive_at_failure": False,
        "gateway_process_returncode_at_failure": 1,
        "gateway_startup_diagnostic": {
            "exception_class": "FileNotFoundError",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 4,
            "traceback_frames": [{"function": "configure_client", "line": 27}],
            "path": "SUPPRESSED_PRIVATE_GATEWAY_PATH",
        },
        "gateway_failure_diagnostic": {
            "exception_class": "PermissionError",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 9,
            "traceback_frames": [{"function": "poll_opcua", "line": 42}],
            "private_message": "SUPPRESSED_PRIVATE_GATEWAY_DETAIL",
        },
        "steady_window_diagnostic": {
            "manifest_read_succeeded": True,
            "manifest_row_count": 12,
            "timestamped_source_read_count": 12,
            "source_reads_since_history_enqueue": 9,
            "source_reads_during_steady_window": 6,
            "latest_source_read_age_seconds": 2.5,
            "private_message_id": "SUPPRESSED_PRIVATE_ID",
        },
        "cleanup_failure_category": "RuntimeError",
        "cleanup_failure_stage": "database_cleanup",
        "cleanup_failure_code": "disposable_cleanup_verification_failed",
        "shutdown_components": {
            "mqtt_gateways": [
                {"exit_code": 0, "graceful": True, "timed_out": False},
                {"exit_code": -15, "graceful": False, "timed_out": True},
            ],
            "http_gateway": {"exit_code": 0, "graceful": True, "timed_out": False},
            "api_exit_code": 0,
            "api_lifespan_shutdown_complete": True,
            "api_graceful": True,
            "simulator_stopped": False,
            "private_details": "SUPPRESSED_PRIVATE_SHUTDOWN_DETAIL",
        },
        "api_startup_diagnostic": {
            "category": "disposable_database_preflight_failed",
            "stage": "postgresql_connection",
            "exception_class": "UndefinedTable",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 7,
            "traceback_frames": [{"function": "startup", "line": 10,
                "path": "/private/worktree/file.py"}],
            "error": "SUPPRESSED_PRIVATE_DATABASE_DETAIL",
        },
        "api_readiness": {
            "health_http_status": None,
            "mqtt_health_http_status": None,
            "mqtt_enabled": None,
            "mqtt_connected": None,
            "worker_count": None,
            "workers_alive": None,
            "network_loop_alive": None,
            "shared_api_mqtt_engine": None,
            "runtime_sessions_available": None,
            "connect_reason_code": None,
            "subscribe_reason_codes": [],
            "last_exception_class": "ProcessExitWithPrivateData",
        },
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failed_conditions": ["workload_or_evidence_incomplete"],
    }, path)
    rendered = path.read_text(encoding="utf-8")
    assert clean["failure_code"] == "api_mqtt_readiness_timeout"
    assert clean["failure_stage"] == "api_startup"
    assert clean["api_process_returncode_at_failure"] == 2
    assert clean["gateway_process_present_at_failure"] is True
    assert clean["gateway_process_alive_at_failure"] is False
    assert clean["gateway_process_returncode_at_failure"] == 1
    assert clean["gateway_failure_diagnostic"] == {
        "category": None, "stage": None, "exception_class": "PermissionError",
        "traceback_seen": True, "error_line_seen": True, "line_count": 9,
        "traceback_frames": [{"function": "poll_opcua", "line": 42}],
    }
    assert clean["steady_window_diagnostic"] == {
        "manifest_read_succeeded": True,
        "manifest_row_count": 12,
        "timestamped_source_read_count": 12,
        "source_reads_since_history_enqueue": 9,
        "source_reads_during_steady_window": 6,
        "latest_source_read_age_seconds": 2.5,
    }
    assert clean["cleanup_failure_category"] == "RuntimeError"
    assert clean["cleanup_failure_stage"] == "database_cleanup"
    assert clean["cleanup_failure_code"] == "disposable_cleanup_verification_failed"
    assert clean["shutdown_components"] == {
        "mqtt_gateways": [
            {"exit_code": 0, "graceful": True, "timed_out": False},
            {"exit_code": -15, "graceful": False, "timed_out": True},
        ],
        "http_gateway": {"exit_code": 0, "graceful": True, "timed_out": False},
        "api_exit_code": 0,
        "api_lifespan_shutdown_complete": True,
        "api_graceful": True,
        "simulator_stopped": False,
    }
    assert clean["gateway_startup_diagnostic"] == {
        "category": None, "stage": None, "exception_class": "FileNotFoundError",
        "traceback_seen": True, "error_line_seen": True, "line_count": 4,
        "traceback_frames": [{"function": "configure_client", "line": 27}],
    }
    assert clean["api_startup_diagnostic"] == {
        "category": "disposable_database_preflight_failed",
        "stage": "postgresql_connection",
        "exception_class": "UndefinedTable",
        "traceback_seen": True,
        "error_line_seen": True,
        "line_count": 7,
        "traceback_frames": [{"function": "startup", "line": 10}],
    }
    assert clean["api_readiness"]["last_exception_class"] is None
    assert "SUPPRESSED_PRIVATE_DATABASE_DETAIL" not in rendered
    assert "SUPPRESSED_PRIVATE_GATEWAY_PATH" not in rendered
    assert "SUPPRESSED_PRIVATE_GATEWAY_DETAIL" not in rendered
    assert "SUPPRESSED_PRIVATE_ID" not in rendered
    assert "SUPPRESSED_PRIVATE_SHUTDOWN_DETAIL" not in rendered
    assert "ProcessExitWithPrivateData" not in rendered

    blocked = write_report({
        "status": "failed", "passed": False,
        "failure_code": "postgresql://user:private-password@host/db",
        "failure_stage": "api_startup_private-value",
        "api_startup_diagnostic": {"category": "private-password", "stage": "private-path"},
        "gateway_process_present_at_failure": {"private": "value"},
        "gateway_process_alive_at_failure": "true",
        "steady_window_diagnostic": {"manifest_row_count": "private-count"},
        "cleanup_failure_category": ["private-class"],
        "cleanup_failure_stage": "private-stage",
        "cleanup_failure_code": "postgresql://private-password@host/db",
        "shutdown_components": {
            "mqtt_gateways": [{"exit_code": "private", "graceful": "yes", "timed_out": []}],
            "http_gateway": "private", "api_exit_code": 9999, "simulator_stopped": "yes",
        },
        "api_readiness": {"health_http_status": 9001, "subscribe_reason_codes": [0, "private"]},
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-failure-report-untrusted.json")
    assert blocked["failure_code"] is None
    assert blocked["failure_stage"] is None
    assert blocked["api_startup_diagnostic"] == {
        "category": None, "stage": None, "exception_class": None,
        "traceback_seen": None, "error_line_seen": None, "line_count": None,
        "traceback_frames": [],
    }
    assert blocked["gateway_startup_diagnostic"] is None
    assert blocked["gateway_failure_diagnostic"] is None
    assert blocked["gateway_process_present_at_failure"] is None
    assert blocked["gateway_process_alive_at_failure"] is None
    assert blocked["gateway_process_returncode_at_failure"] is None
    assert blocked["steady_window_diagnostic"]["manifest_row_count"] is None
    assert blocked["cleanup_failure_category"] is None
    assert blocked["cleanup_failure_stage"] is None
    assert blocked["cleanup_failure_code"] is None
    assert blocked["shutdown_components"] == {
        "mqtt_gateways": [
            {"exit_code": None, "graceful": None, "timed_out": None}],
        "http_gateway": None,
        "api_exit_code": None,
        "api_lifespan_shutdown_complete": None,
        "api_graceful": None,
        "simulator_stopped": None,
    }
    assert blocked["api_readiness"]["health_http_status"] is None
    assert blocked["api_readiness"]["subscribe_reason_codes"] == [0]

    gateway = write_report({
        "status": "failed", "passed": False,
        "failure_code": "gateway_exited_during_startup",
        "failure_stage": "mqtt_gateway_startup",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-gateway-startup-report.json")
    assert gateway["failure_code"] == "gateway_exited_during_startup"
    assert gateway["failure_stage"] == "mqtt_gateway_startup"

    overlap = write_report({
        "status": "failed", "passed": False,
        "failure_code": "mqtt_live_sampling_did_not_overlap_history",
        "failure_stage": "historical_backlog_drain",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-live-overlap-report.json")
    assert overlap["failure_code"] == "mqtt_live_sampling_did_not_overlap_history"
    assert overlap["failure_stage"] == "historical_backlog_drain"

    cleanup = write_report({
        "status": "failed", "passed": False,
        "cleanup_failure_category": "RuntimeError",
        "cleanup_failure_code": "disposable_cleanup_failed_ForeignKeyViolation",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-cleanup-failure-report.json")
    assert cleanup["cleanup_failure_code"] == "disposable_cleanup_failed_ForeignKeyViolation"
