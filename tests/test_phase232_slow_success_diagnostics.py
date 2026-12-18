import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from phase232_slow_success_diagnostics import build_slow_success_diagnostics, write_slow_success_diagnostics


def _row(event, message_id, mono, *, duration=None, batch=None, lane="live", context=None,
         recorded_at=12.5, remote_utc=None):
    return {"event": event, "message_id": message_id, "monotonic_ns": mono,
        "duration_ms": duration, "batch_fingerprint": batch, "lane": lane,
        "context": context or {}, "recorded_at": recorded_at, "remote_utc": remote_utc}


def test_slow_success_trace_keeps_all_stages_batch_links_and_fingerprints_only(tmp_path):
    message_id = "private-synthetic-message-id"
    batch_fingerprint = "a" * 20
    request_fingerprint = "b" * 20
    base = {"batch_index": 1, "batch_size": 3, "worker_fingerprint": "c" * 20}
    request_context = {**base, "request_fingerprint": request_fingerprint,
        "request_build_ms": 4.25, "active_live_senders": 2, "active_history_senders": 1,
        "active_http_requests": 2, "pool_active_requests": 3, "pool_queued_requests": 0,
        "pool_connection_count": 4, "pool_max_connections": 4,
        "pool_wait_observation": "queued_then_assigned", "pool_wait_observed_queued_span_ms": 8.0,
        "pool_wait_upper_bound_ms": 17.0, "pool_wait_sample_interval_ms": 10.0,
        "loop_lag_last_ms": 2.5, "loop_lag_max_ms": 14.0, "loop_lag_samples": 100,
        "live_claim_sequence": 1}
    ack_context = {**base, "request_fingerprint": request_fingerprint,
        "lease_active_at_ack": True, "lease_remaining_at_ack_ms": 25_000,
        "sqlite_lock_wait_ms": 1.5, "live_claim_sequence": 1}
    rows = [
        _row("source_sample_utc", message_id, 999_000_000,
             remote_utc="1970-01-01T00:00:00+00:00"),
        _row("source_observed", message_id, 1_000_000_000),
        _row("source_read", message_id, 1_000_000_000),
        _row("durable_enqueue_commit", message_id, 1_100_000_000, duration=5.0),
        _row("claim_commit_complete", message_id, 1_200_000_000, duration=12.0,
             batch=batch_fingerprint, context={**base, "lease_active_at_claim": True,
                 "lease_configured_ms": 45_000, "lease_remaining_ms": 44_000}),
        _row("http_request_started", message_id, 1_400_000_000, batch=batch_fingerprint,
             context=request_context),
        _row("http_response_received", message_id, 11_200_000_000, batch=batch_fingerprint,
             context=request_context),
        _row("api_authentication_ms", message_id, 11_200_000_000, duration=2.0,
             batch=batch_fingerprint, context=request_context),
        _row("api_pool_acquisition_ms", message_id, 11_200_000_000, duration=3.0,
             batch=batch_fingerprint, context=request_context),
        _row("api_advisory_lock_wait_ms", message_id, 11_200_000_000, duration=4.0,
             batch=batch_fingerprint, context=request_context),
        _row("api_transaction_execution_ms", message_id, 11_200_000_000, duration=8.0,
             batch=batch_fingerprint, context=request_context),
        _row("api_commit_ms", message_id, 11_200_000_000, duration=5.0,
             batch=batch_fingerprint, context=request_context),
        _row("ordered_ack_turn_granted", message_id, 12_200_000_000, duration=1_000.0,
             batch=batch_fingerprint, context={**request_context, "ack_ticket_position": 0,
                 "ack_ticket_position_at_response": 1, "live_ack_ticket_depth": 1,
                 "live_ack_ticket_depth_at_response": 2, "active_ordered_ack_waiters": 0,
                 "active_ordered_ack_waiters_at_response": 1}),
        _row("sqlite_ack_commit_started", message_id, 12_300_000_000, batch=batch_fingerprint,
             context=ack_context),
        _row("sqlite_ack_commit_complete", message_id, 12_500_000_000, duration=50.0,
             batch=batch_fingerprint, context=ack_context),
        _row("http_request_started", "private-later-message", 12_100_000_000,
             batch="d" * 20, context={**base, "request_fingerprint": "e" * 20,
                 "live_claim_sequence": 2}),
        _row("http_response_received", "private-later-message", 12_400_000_000,
             batch="d" * 20, context={**base, "request_fingerprint": "e" * 20,
                 "live_claim_sequence": 2}),
    ]
    api_record = {"request_fingerprint": request_fingerprint,
        "batch_fingerprint": batch_fingerprint, "api_received_monotonic_ns": 1_500_000_000,
        "app_complete_monotonic_ns": 1_700_000_000, "response_sent_monotonic_ns": 11_000_000_000,
        "status": 200, "delay_seconds_requested": 6.0,
        "delay_started_monotonic_ns": 1_700_000_000,
        "delay_completed_monotonic_ns": 7_700_000_000}
    delay_record = {"request_fingerprint": request_fingerprint,
        "batch_fingerprint": batch_fingerprint, "delay_seconds_requested": 6.0,
        "delay_started_monotonic_ns": 1_700_000_000,
        "delay_completed_monotonic_ns": 7_700_000_000}
    resources = [{"monotonic_ns": 11_900_000_000, "cpu_count": 4,
        "load_average_1m": 1.25, "gateway_cpu_seconds": 2.5, "gateway_rss_mb": 88.0,
        "gateway_threads": 7, "gateway_context_switches": 100,
        "cgroup_cpu_nr_throttled": 2, "cgroup_cpu_throttled_usec": 400}]
    report = build_slow_success_diagnostics(sqlite_snapshot={"timing_audit": rows},
        api_request_records=[api_record], response_delay_records=[delay_record],
        runner_resource_samples=resources)

    assert report["slow_ack_count_over_existing_gate"] == 1
    assert report["all_slow_ack_records_captured"] is True
    trace = report["slow_ack_records"][0]
    assert trace["existing_ten_second_gate_exceeded"] is True
    assert trace["batch_relationship"]["ack_batch_fingerprint"] == batch_fingerprint
    assert trace["batch_relationship"]["claim_batch_index"] == 1
    assert trace["batch_relationship"]["claim_batch_size"] == 3
    assert trace["timings"]["source_observation_to_durable_enqueue_ms"]["value_ms"] == 100.0
    assert trace["timings"]["gateway_request_start_to_api_receive_ms"]["value_ms"] == 100.0
    assert trace["timings"]["injected_response_delay_ms"]["value_ms"] == 6000.0
    assert trace["timings"]["ordered_ack_commit_wait_ms"]["value_ms"] == 1000.0
    assert trace["ordered_ack_wait_context"]["ticket_position_at_response"] == 1
    assert trace["ordered_ack_wait_context"]["ticket_position_when_turn_granted"] == 0
    assert trace["ordered_ack_wait_context"]["ticket_depth_at_response"] == 2
    assert trace["ordered_ack_wait_context"]["ticket_depth_when_turn_granted"] == 1
    assert trace["ordered_ack_wait_context"]["ack_ticket_sequence"] == 1
    assert trace["ordered_ack_wait_context"]["blocked_higher_sequence_requests_observed"] == 1
    assert trace["timings"]["http_pool_wait_ms"]["measurement"] == "sampled_interval"
    assert report["http_pool_wait_observation_counts"] == {"queued_then_assigned": 1}
    assert report["http_pool_wait_observed_queued_sample_span_summary"]["max_ms"] == 8.0
    assert len(report["highest_ordered_ack_wait_comparisons"]) == 1
    assert report["live_ack_stage_summaries"]["ordered_ack_commit_wait_ms"]["max_ms"] == 1000.0
    assert trace["timings"]["http_pool_wait_ms"]["value_ms"] is None
    assert trace["timings"]["api_database_commit_ms"]["value_ms"] == 5.0
    assert trace["timings"]["sqlite_ack_commit_ms"]["value_ms"] == 50.0
    assert trace["lane_lease_state"]["active_at_ack"] is True
    assert trace["runner_resource_near_ack"]["gateway_threads"] == 7
    encoded = json.dumps(report, sort_keys=True)
    assert message_id not in encoded
    assert "private-synthetic-message-id" not in encoded
    assert batch_fingerprint in encoded

    artifact = write_slow_success_diagnostics(tmp_path / "slow.json", report)
    if sys.platform != "win32":
        assert artifact.stat().st_mode & 0o777 == 0o600
    assert json.loads(artifact.read_text())["slow_ack_count_over_existing_gate"] == 1


def test_missing_per_message_timings_stay_null_and_subthreshold_tail_is_bounded():
    message_id = "private-message"
    rows = [
        _row("source_observed", message_id, 1_000_000_000, recorded_at=1.0),
        _row("source_read", message_id, 1_000_000_000, recorded_at=1.0),
        _row("source_sample_utc", message_id, 1_000_000_000,
             remote_utc="1970-01-01T00:00:00+00:00", recorded_at=1.0),
        _row("durable_enqueue_commit", message_id, 1_100_000_000, recorded_at=1.1),
        _row("claim_commit_complete", message_id, 1_200_000_000,
             batch="d" * 20, context={"batch_index": 0, "batch_size": 1,
                 "lease_active_at_claim": True}, recorded_at=1.2),
        _row("sqlite_ack_commit_complete", message_id, 2_000_000_000,
             duration=0.5, batch="d" * 20, context={"lease_active_at_ack": True}, recorded_at=2.0),
    ]
    report = build_slow_success_diagnostics(sqlite_snapshot={"timing_audit": rows})
    assert report["slow_ack_count_over_existing_gate"] == 0
    assert len(report["highest_latency_under_gate_comparisons"]) == 1
    timings = report["highest_latency_under_gate_comparisons"][0]["timings"]
    assert timings["api_authentication_ms"]["value_ms"] is None
    assert timings["api_database_commit_ms"]["value_ms"] is None
    assert timings["http_pool_wait_ms"]["value_ms"] is None
    assert timings["ordered_ack_commit_wait_ms"]["value_ms"] is None
