import math
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from mqtt_acceptance import evaluate_mqtt_acceptance


FINAL_QUEUE_KEYS = (
    "pending", "live_pending", "history_pending", "in_flight",
    "blocked_pending", "failed", "error_queue", "retry_deferred",
)
SCENARIO_KEYS = (
    "normal_120s", "historical_3500_live", "broker_120s_recovery",
    "same_sqlite_gateway_restart", "commit_lost_ack_retry",
    "puback_before_persistence", "duplicate_out_of_order_latest",
    "tenant_and_transport_security",
)



def valid_initial_delivery_readiness():
    bounds = {
        "source_messages_per_poll_batch": 3,
        "source_poll_interval_seconds": 2,
        "nominal_source_rate_per_second": 1.5,
        "application_ack_timeout_seconds": 5.0,
        "poll_batches_in_ack_timeout_plus_boundary": 4,
        "ack_timeout_plus_boundary_source_bound": 12,
        "gateway_max_inflight": 32,
        "gateway_max_queued": 64,
        "gateway_outstanding_capacity": 96,
        "consumer_queue_capacity": 32,
        "consumer_workers": 2,
        "consumer_batch_size": 32,
        "consumer_processing_capacity": 96,
        "capacity_bound": 96,
        "max_live_pending": 12,
        "max_oldest_live_pending_age_seconds": 5.0,
        "boundary_batch_allowance": 3,
        "minimum_poll_batches_per_progress_window": 2,
        "minimum_source_messages_per_progress_window": 6,
        "minimum_source_rate_per_progress_window": 1.2,
        "progress_window_seconds": 5.0,
        "required_successive_progress_windows": 3,
        "readiness_sample_interval_seconds": 0.5,
        "gateway_metrics_interval_seconds": 5.0,
        "gateway_metric_stale_after_seconds": 12.0,
        "consumer_health_interval_seconds": 0.5,
        "consumer_metric_stale_after_seconds": 2.5,
    }
    samples = []
    for index in range(31):
        elapsed = index * 0.5
        source = 6 + 3 * int(elapsed // 2)
        ack = source - 3
        queue = {
            "pending": 3, "live_pending": 3, "history_pending": 0,
            "in_flight": 0, "blocked_pending": 0, "failed": 0,
            "error_queue": 0, "retry_deferred": 0, "expired_leases": 0,
            "live_source_count": source, "live_application_ack_count": ack,
            "live_publish_attempt_count": source, "live_broker_puback_count": source,
            "live_inflight_count": 3, "oldest_live_pending_age_seconds": 1.0 + elapsed * 0.05,
            "oldest_pending_age_seconds": 1.0 + elapsed * 0.05,
        }
        consumer = {
            "sample_age_seconds": 0.1, "sample_count": index + 1,
            "enabled": True, "connected": True, "network_loop_alive": True,
            "queue_size": 0, "unfinished_tasks": 0,
            "worker_count": 2, "workers_alive": 2,
            "metrics": {"worker_active": 0, "received": source, "accepted": ack,
                "rejected": 0, "queue_full": 0, "ack_published": ack,
                "ack_publish_error": 0, "persist_failure_count": 0},
            "worker_activity": {"active_workers": 0, "batches_started": source,
                "batches_completed": source},
        }
        sender = {"sample_age_seconds": 0.1, "sampled_unix_seconds": 1_800_000_000.0,
            "healthy": True, "network_loop_alive": True, "transport_ready": True,
            "sender_task_alive": True, "consecutive_recoverable_failures": 0,
            "mqtt_transport_metrics": {"published": source, "broker_puback": source,
                "application_ack": ack}}
        samples.append({"sample_stage": "readiness_sample", "elapsed_seconds": elapsed,
            "sampled_unix_seconds": 1_800_000_000.0 + elapsed,
            "sample_completed_unix_seconds": 1_800_000_000.0 + elapsed,
            "queue_sampled_unix_seconds": 1_800_000_000.0 + elapsed,
            "sender_sampled_unix_seconds": 1_800_000_000.0 + elapsed,
            "observation_duration_ms": 10.0, "gateway_process_alive": True, "queue": queue,
            "sender": sender, "consumer": consumer})
    samples[-1]["sample_stage"] = "readiness_complete"
    windows = []
    for index in range(3):
        left, right = samples[index * 10], samples[(index + 1) * 10]
        before, after = left["queue"], right["queue"]
        consumer_before, consumer_after = left["consumer"]["metrics"], right["consumer"]["metrics"]
        activity_before, activity_after = left["consumer"]["worker_activity"], right["consumer"]["worker_activity"]
        windows.append({"start_elapsed_seconds": left["elapsed_seconds"],
            "end_elapsed_seconds": right["elapsed_seconds"],
            "source_delta": after["live_source_count"] - before["live_source_count"],
            "minimum_source_delta": 6,
            "application_ack_delta": after["live_application_ack_count"] - before["live_application_ack_count"],
            "publish_attempt_delta": after["live_publish_attempt_count"] - before["live_publish_attempt_count"],
            "broker_puback_delta": after["live_broker_puback_count"] - before["live_broker_puback_count"],
            "consumer_received_delta": consumer_after["received"] - consumer_before["received"],
            "consumer_accepted_delta": consumer_after["accepted"] - consumer_before["accepted"],
            "consumer_ack_published_delta": consumer_after["ack_published"] - consumer_before["ack_published"],
            "consumer_batches_completed_delta": activity_after["batches_completed"] - activity_before["batches_completed"],
            "live_backlog_delta": after["live_inflight_count"] - before["live_inflight_count"],
            "progress": True})
    return {
        "readiness_passed": True, "timed_out": False,
        "classification": "bounded_live_progress", "reason_codes": [],
        "initial_witnesses_verified": True, "timeout_seconds": 20.0,
        "waited_seconds": 15.0, "sampling_interval_seconds": 0.5,
        "initial_source_count": 3, "initial_application_ack_count": 3,
        "sample_count": len(samples), "queue_samples_unavailable": 0,
        "progress_window_count": len(windows), "successive_progress_windows_required": 3,
        "progress_windows": windows, "source_delta": 21, "application_ack_delta": 21,
        "net_backlog_growth": 0, "source_rate_per_second": 1.4,
        "application_ack_rate_per_second": 1.4,
        "initial_live_inflight": 3, "final_live_inflight": 3,
        "peak_pending": 3, "peak_live_pending": 3, "max_live_pending_bound": 12,
        "peak_oldest_live_pending_age_seconds": 1.75,
        "max_oldest_live_pending_age_seconds": 5.0, "bounds": bounds,
        "diagnostic_collection_complete": True,
        "sender_observation_count": len(samples),
        "gateway_process_alive_sample_count": len(samples),
        "sender_healthy_sample_count": len(samples),
        "consumer_healthy_sample_count": len(samples),
        "queue_at_start": samples[0]["queue"],
        "queue_at_readiness": samples[-1]["queue"], "samples": samples,
        "failure_time_queue_measurements": None,
        "failure_time_sender_progress": None, "failure_time_consumer_state": None,
        "failure_time_paho_summary": None, "paho_failure_summary": None,
        "failure_time_retry_categories": None,
        "diagnostic_collection_error_class": None,
        "delay_probe": {"enabled": False, "passed": None},
    }


def valid_phase_cohort_reconciliation():
    phases = {
        "historical_backlog": (3500, False, 7, 180),
        "mqtt_comparison": (1, True, 2, 180),
        "broker_recovery": (1, True, 3, 240),
        "http_comparison": (1, True, 1, 180),
    }
    result = {}
    for index, (phase, (count, require_source_read, queue_pending, deadline)) in enumerate(phases.items()):
        result[phase] = {
            "cohort_id_set_sha256": f"{index + 1:x}" * 64,
            "cohort_count": count,
            "generated_count": count,
            "source_read_count": count if require_source_read else 0,
            "attempted_count": count,
            "gateway_application_ack_count": count,
            "gateway_acknowledged_count": count,
            "persisted_telemetry_count": count,
            "receipt_count": count,
            "duplicate_telemetry_rows": 0,
            "duplicate_receipt_rows": 0,
            "cohort_pending_count": 0,
            "cohort_error_count": 0,
            "queue_pending_count": queue_pending,
            "require_source_read": require_source_read,
            "elapsed_seconds": 15.0,
            "deadline_seconds": float(deadline),
            "passed": True,
        }
    return result


def valid_report():
    return {
        "schema_version": 2,
        "profile": "phase252_gateway_mqtt",
        "independent_source_count": 3501,
        "durable_enqueue_count": 3501,
        "attempted_count": 3501,
        "application_ack_count": 3501,
        "telemetry_count": 3501,
        "receipt_count": 3501,
        "sampled_source_count": 1,
        "seeded_historical_count": 3500,
        "historical_manifest_unique": True,
        "sampled_and_historical_disjoint": True,
        "machine_count": 3,
        "configured_sample_interval_seconds": 2,
        "historical_acks_during_live_window": 1,
        "steady_workload_duration_seconds": 120,
        "broker_outage_seconds": 120,
        "missing_ids": 0,
        "unknown_ids": 0,
        "unexpected_receipt_ids": 0,
        "duplicate_telemetry_rows": 0,
        "duplicate_receipt_rows": 0,
        "unresolved_ids": 0,
        "queue_pending_end": 0,
        "queue_inflight_end": 0,
        "final_queue_measurements": {key: 0 for key in FINAL_QUEUE_KEYS},
        "queue_after_graceful_shutdown": {key: 0 for key in FINAL_QUEUE_KEYS},
        "sqlite_integrity": "ok",
        "historical_seed_count": 3500,
        "live_source_ids_during_history": 3,
        "sender_lifecycle_healthy": True,
        "initial_witness_evidence": {
            "witness_count": 3, "gateway_application_ack_count": 3,
            "sqlite_acknowledged_count": 3, "persisted_telemetry_count": 3,
            "persisted_receipt_count": 3, "outbound_pending_count": 0,
            "duplicate_telemetry_rows": 0, "duplicate_receipt_rows": 0,
            "all_gateway_application_acked": True, "all_sqlite_acknowledged": True,
            "all_persisted": True, "all_receipts_present": True,
            "witness_id_set_sha256": "a" * 64,
        },
        "initial_delivery_readiness": valid_initial_delivery_readiness(),
        "phase_cohort_reconciliation": valid_phase_cohort_reconciliation(),
        "unexplained_sqlstate_error_count": 0,
        "database_sqlstate_summary": {"failure_event_count": 0,
            "sqlstate_counts": {}, "error_category_counts": {}},
        "sender_health_evidence": {"metric_sample_count": 1, "healthy": True,
            "send_calls": 1, "successful_send_calls": 0, "application_ack_progress": 1,
            "acknowledged_messages": 1,
            "network_loop_alive": True, "sender_task_alive": True},
        "paho_failure_summary": {"failure_event_count": 0, "recoverable_event_count": 0,
            "paho_return_codes": [], "exception_classes": []},
        "id_set_reconciliation": {
            "source_equals_durable_enqueue": True,
            "durable_enqueue_equals_attempted": True,
            "attempted_equals_application_ack": True,
            "application_ack_equals_persisted_telemetry": True,
            "persisted_telemetry_equals_receipts": True,
            "no_missing_ids": True,
            "no_unexpected_ids": True,
            "no_unexpected_receipt_ids": True,
            "no_duplicate_telemetry_ids": True,
            "no_duplicate_receipt_ids": True,
            "no_unresolved_ids": True,
        },
        "scenario_results": {key: {"status": "passed"} for key in SCENARIO_KEYS},
        "sampled_and_historical_disjoint": True,
        "outage_sampling_continued": True,
        "snapshots_match_latest_source": True,
        "scoped_cleanup_succeeded": True,
        "unauthorized_publication_rejected": True,
        "retained_message_rejected": True,
        "tenant_isolation_proven": True,
        "untrusted_tls_rejected": True,
        "broker_restart_reconnected": True,
        "sender_operational_after_recoverable_failure": True,
        "broker_session_loss_recovered": True,
        "same_file_gateway_restart_recovered": True,
        "puback_without_commit_kept_sqlite_pending": True,
        "commit_without_application_ack_kept_sqlite_pending": True,
        "same_id_retry_after_withheld_ack": True,
        "delete_only_after_valid_application_ack": True,
        "duplicate_delivery_idempotent": True,
        "out_of_order_kept_latest_snapshot": True,
        "security_acl_passed": True,
        "payload_identity_mismatch_rejected": True,
        "invalid_credentials_rejected": True,
        "invalid_tls_ca_rejected": True,
        "retained_ack_publish_denied": True,
        "forged_ack_rejected": True,
        "graceful_shutdown": True,
        "connection_budget": {
            "role_limit": 4, "api_pool_size": 3, "max_overflow": 0,
            "reserved_connections": 1, "planned_total_with_reserve": 4,
            "peak_runtime_sessions": 2, "runtime_session_sample_count": 10,
            "runtime_session_monitor_error_count": 0, "peak_checked_out_connections": 3,
            "api_process_count": 1, "shared_api_mqtt_engine": True,
            "gateway_direct_database_clients": 0,
        },
        "latency_populations_ms": {
            name: {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0}
            for name in (
                "backlog_free_source_to_application_ack_ms",
                "recovery_period_new_source_to_application_ack_ms",
                "offline_origin_recovery_to_application_ack_ms",
            )
        },
        "equivalent_steady_state_comparison": {
            "performed": True,
            "comparable_conditions_verified": True,
            "winner_claimed": False,
            "equivalent_workload": {
                "same_opcua_simulator": True,
                "same_machine_set": True,
                "same_poll_interval": True,
                "same_api_postgresql_pool": True,
                "same_gateway_build_and_sqlite_audit": True,
                "same_steady_window_duration": True,
            },
            "mqtt": {
                "source_to_application_ack_ms": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "cpu_percent": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "rss_bytes": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "publish_message_count": 1,
                "source_message_count": 1,
            },
            "http": {
                "source_to_http_ack_ms": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "cpu_percent": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "rss_bytes": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "http_request_count": 1,
                "source_message_count": 1,
            },
        },
        "measurements": {
            name: {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0}
            for name in (
                "source_to_application_ack_ms", "mqtt_transport_latency_ms",
                "gateway_cpu_percent", "gateway_rss_bytes",
                "publish_frequency_per_second", "retry_count", "max_inflight",
                "source_cadence_seconds", "throughput_messages_per_second",
            )
        },
    }


def test_acceptance_requires_independent_id_set_reconciliation_and_separate_populations():
    assert evaluate_mqtt_acceptance(valid_report()) == []


def test_acceptance_requires_each_phase_cohort_to_reconcile_without_a_global_zero():
    report = valid_report()
    # Open work outside a closed cohort is permitted during live sampling checkpoints.
    assert report["phase_cohort_reconciliation"]["mqtt_comparison"]["queue_pending_count"] == 2
    assert evaluate_mqtt_acceptance(report) == []

    missing = valid_report()
    del missing["phase_cohort_reconciliation"]["broker_recovery"]
    assert "phase_cohort_broker_recovery_missing" in evaluate_mqtt_acceptance(missing)

    bad_counts = valid_report()
    bad_counts["phase_cohort_reconciliation"]["mqtt_comparison"]["receipt_count"] = 0
    assert "phase_cohort_mqtt_comparison_id_reconciliation_mismatch" in evaluate_mqtt_acceptance(bad_counts)

    bad_pending = valid_report()
    bad_pending["phase_cohort_reconciliation"]["http_comparison"]["cohort_pending_count"] = 1
    assert "phase_cohort_http_comparison_cohort_not_drained" in evaluate_mqtt_acceptance(bad_pending)

    bad_source = valid_report()
    bad_source["phase_cohort_reconciliation"]["broker_recovery"]["source_read_count"] -= 1
    assert "phase_cohort_broker_recovery_source_read_mismatch" in evaluate_mqtt_acceptance(bad_source)

    bad_deadline = valid_report()
    bad_deadline["phase_cohort_reconciliation"]["mqtt_comparison"]["elapsed_seconds"] = 181
    assert "phase_cohort_mqtt_comparison_deadline_exceeded" in evaluate_mqtt_acceptance(bad_deadline)

    bad_identity = valid_report()
    bad_identity["phase_cohort_reconciliation"]["http_comparison"]["cohort_id_set_sha256"] = "z" * 64
    assert "phase_cohort_http_comparison_fingerprint_invalid" in evaluate_mqtt_acceptance(bad_identity)

    overlapping = valid_report()
    overlapping["phase_cohort_reconciliation"]["http_comparison"]["cohort_id_set_sha256"] = \
        overlapping["phase_cohort_reconciliation"]["mqtt_comparison"]["cohort_id_set_sha256"]
    assert "phase_cohort_fingerprints_not_disjoint" in evaluate_mqtt_acceptance(overlapping)

    comparison_mismatch = valid_report()
    comparison_mismatch["equivalent_steady_state_comparison"]["http"]["source_message_count"] = 2
    assert "phase_cohort_http_comparison_count_mismatch" in evaluate_mqtt_acceptance(comparison_mismatch)


def test_acceptance_distinguishes_valid_zero_from_unavailable():
    report = valid_report()
    report["final_queue_measurements"]["blocked_pending"] = None
    failures = evaluate_mqtt_acceptance(report)
    assert "final_queue_category_not_measured:blocked_pending" in failures


def test_acceptance_requires_strict_empty_queue_after_graceful_source_stop():
    report = valid_report()
    report["queue_after_graceful_shutdown"]["in_flight"] = 1
    failures = evaluate_mqtt_acceptance(report)
    assert "post_shutdown_queue_not_empty:in_flight" in failures

    report = valid_report()
    report.pop("queue_after_graceful_shutdown")
    assert "post_shutdown_queue_measurements_missing" in evaluate_mqtt_acceptance(report)

    report = valid_report()
    report["queue_after_graceful_shutdown"]["pending"] = None
    assert "post_shutdown_queue_category_not_measured:pending" in evaluate_mqtt_acceptance(report)


@pytest.mark.parametrize("bad", [None, True, "0", float("nan"), float("inf"), -1])
def test_required_metrics_reject_invalid_values_without_zero_coercion(bad):
    report = valid_report()
    report["measurements"]["mqtt_transport_latency_ms"]["p95"] = bad
    assert "mqtt_transport_latency_ms_p95_invalid" in evaluate_mqtt_acceptance(report)


def test_missing_counts_and_failed_security_proofs_fail_closed():
    report = valid_report()
    report.pop("schema_version")
    report.pop("profile")
    report["receipt_count"] = None
    report["invalid_tls_ca_rejected"] = False
    failures = evaluate_mqtt_acceptance(report)
    assert "required_reconciliation_measurement_unavailable" in failures
    assert "invalid_tls_ca_rejected_not_proven" in failures


def test_acceptance_rejects_mismatched_sets_nonzero_unresolved_and_sqlstate_errors():
    report = valid_report()
    report["id_set_reconciliation"]["attempted_equals_application_ack"] = False
    report["unresolved_ids"] = 1
    report["unexplained_sqlstate_error_count"] = 1
    failures = evaluate_mqtt_acceptance(report)
    assert "mqtt_id_set_reconciliation_failed" in failures
    assert "mqtt_unresolved_ids_present" in failures
    assert "unexplained_sqlstate_errors_present" in failures


def test_acceptance_requires_sampled_runtime_sessions_and_bounded_pool_peaks():
    report = valid_report()
    report["connection_budget"]["runtime_session_sample_count"] = 0
    report["connection_budget"]["peak_checked_out_connections"] = 4
    report["connection_budget"]["runtime_session_monitor_error_count"] = 1
    failures = evaluate_mqtt_acceptance(report)
    assert "connection_budget_exceeded_or_unverified" in failures


def test_acceptance_requires_every_scenario_and_all_numeric_final_queue_categories():
    report = valid_report()
    report["scenario_results"]["broker_120s_recovery"]["status"] = "blocked"
    report["final_queue_measurements"]["error_queue"] = 1
    failures = evaluate_mqtt_acceptance(report)
    assert "scenario_broker_120s_recovery_not_passed" in failures
    assert "final_queue_not_empty:error_queue" in failures


def test_performance_comparison_is_only_accepted_when_equivalence_is_proven_and_no_winner_claimed():
    report = valid_report()
    comparison = report["equivalent_steady_state_comparison"]
    comparison["equivalent_workload"]["same_poll_interval"] = False
    comparison["winner_claimed"] = True
    failures = evaluate_mqtt_acceptance(report)
    assert "equivalent_http_mqtt_workload_unverified" in failures
    assert "unsupported_transport_winner_claim" in failures


def test_success_report_has_no_nonfinite_numbers():
    report = valid_report()
    assert evaluate_mqtt_acceptance(report) == []
    assert math.isfinite(report["measurements"]["source_cadence_seconds"]["p95"])


def test_acceptance_requires_sender_health_paho_and_sqlstate_summaries():
    report = valid_report()
    report.pop("sender_health_evidence")
    report["paho_failure_summary"]["paho_return_codes"] = None
    report["database_sqlstate_summary"]["failure_event_count"] = 1
    failures = evaluate_mqtt_acceptance(report)
    assert "mqtt_sender_health_evidence_unavailable" in failures
    assert "mqtt_paho_diagnostic_summary_unavailable" in failures
    assert "database_sqlstate_summary_unavailable" in failures


def test_send_call_success_without_application_ack_progress_is_not_delivery_evidence():
    report = valid_report()
    report["sender_health_evidence"].update({
        "successful_send_calls": 100, "application_ack_progress": 0,
    })
    failures = evaluate_mqtt_acceptance(report)
    assert "mqtt_sender_health_evidence_unavailable" in failures


def test_acceptance_requires_persisted_initial_witness_and_enabled_delay_probe():
    report = valid_report()
    report["initial_witness_evidence"]["persisted_receipt_count"] = 2
    report["initial_delivery_readiness"]["delay_probe"] = {
        "enabled": True, "passed": False,
    }

    failures = evaluate_mqtt_acceptance(report)

    assert "initial_witness_ack_and_persistence_unverified" in failures
    assert "initial_drain_delay_probe_failed" in failures


def test_initial_readiness_accepts_nonzero_queue_only_with_bounded_fresh_progress():
    report = valid_report()
    readiness = report["initial_delivery_readiness"]
    assert readiness["queue_at_start"]["pending"] == 3
    assert readiness["queue_at_readiness"]["pending"] == 3
    assert evaluate_mqtt_acceptance(report) == []


def test_initial_readiness_rejects_stale_diagnostics_overage_and_unbounded_growth():
    stale = valid_report()
    stale["initial_delivery_readiness"]["samples"][1]["sender"]["sample_age_seconds"] = 13
    assert "initial_delivery_sender_unhealthy_or_stale" in evaluate_mqtt_acceptance(stale)

    aged = valid_report()
    aged["initial_delivery_readiness"]["samples"][1]["queue"][
        "oldest_live_pending_age_seconds"] = 5.1
    assert "initial_delivery_age_bound_exceeded" in evaluate_mqtt_acceptance(aged)

    growing = valid_report()
    growing["initial_delivery_readiness"]["net_backlog_growth"] = 4
    assert "initial_delivery_backlog_bound_or_flow_balance_invalid" in evaluate_mqtt_acceptance(growing)


def test_initial_readiness_rejects_wrong_source_cadence_and_missing_consumer_progress():
    report = valid_report()
    report["initial_delivery_readiness"]["progress_windows"][0]["source_delta"] = 3
    assert "initial_delivery_progress_window_invalid" in evaluate_mqtt_acceptance(report)

    report = valid_report()
    report["initial_delivery_readiness"]["progress_windows"][1]["consumer_ack_published_delta"] = 0
    assert "initial_delivery_progress_window_invalid" in evaluate_mqtt_acceptance(report)


def test_initial_readiness_rejects_sparse_samples_inconsistent_flow_and_queue_overage():
    sparse = valid_report()
    sparse_readiness = sparse["initial_delivery_readiness"]
    sparse_readiness["samples"][1]["elapsed_seconds"] = 1.5
    for sample in sparse_readiness["samples"][2:]:
        sample["elapsed_seconds"] += 1.0
    sparse_readiness["waited_seconds"] = 16.0
    assert "initial_delivery_samples_not_fresh_and_complete" in evaluate_mqtt_acceptance(sparse)

    inconsistent = valid_report()
    inconsistent["initial_delivery_readiness"]["source_delta"] += 1
    assert "initial_delivery_backlog_bound_or_flow_balance_invalid" in evaluate_mqtt_acceptance(inconsistent)

    reset_counter = valid_report()
    reset_samples = reset_counter["initial_delivery_readiness"]["samples"]
    reset_samples[8]["consumer"]["metrics"]["received"] = (
        reset_samples[7]["consumer"]["metrics"]["received"] - 1)
    assert "initial_delivery_consumer_counters_not_monotonic" in evaluate_mqtt_acceptance(reset_counter)

    overage = valid_report()
    queue = overage["initial_delivery_readiness"]["samples"][7]["queue"]
    queue["pending"] = queue["live_pending"] = 13
    assert "initial_delivery_pending_bound_exceeded" in evaluate_mqtt_acceptance(overage)

@pytest.mark.parametrize("case, expected_technical, expected_review, expected_exit", [
    ("pending_review", True, False, 0),
    ("review_recorded", True, True, 0),
    ("invalid_evidence_review_claim", False, False, 1),
    ("missing_preflight", False, False, 1),
    ("missing_workload", False, False, 1),
    ("failed_cleanup", False, False, 1),
    ("failed_workflow", True, False, 1),
])
def test_phase252_cloud_report_separates_technical_acceptance_from_review(
        tmp_path, case, expected_technical, expected_review, expected_exit):
    import json
    import subprocess

    report = valid_report()
    review_status = ("owner_run_passed_reviewed" if case in (
        "review_recorded", "invalid_evidence_review_claim") else "unverified_pending_owner_run")
    report.update(status="passed", passed=True, workload_started=True,
                  cleanup_attempted=True, cleanup_succeeded=True, secret_free=True,
                  real_supabase_validation_status=review_status)
    assert evaluate_mqtt_acceptance(report) == []
    if case == "invalid_evidence_review_claim":
        report["final_queue_measurements"]["pending"] = 1
    elif case == "missing_workload":
        report.pop("workload_started")
    elif case == "failed_cleanup":
        report["cleanup_succeeded"] = False

    evidence = tmp_path / "mqtt.json"
    evidence.write_text(json.dumps(report), encoding="utf-8")
    preflight = tmp_path / "preflight-passed"
    if case != "missing_preflight":
        preflight.touch()
    out = tmp_path / "report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--gateway-mqtt", str(evidence), "--gateway-mqtt-requested",
        "--workflow-status", "failure" if case == "failed_workflow" else "success",
        "--preflight-passed-file", str(preflight), "--output-dir", str(out),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == expected_exit, result.stdout + result.stderr
    rendered = json.loads((out / "cloud-integration-report.json").read_text())
    assert rendered["selected_checks_passed"] is (expected_exit == 0)
    metrics = rendered["metrics"]
    assert metrics["gateway_mqtt_technical_acceptance_passed"] is expected_technical
    assert metrics["gateway_mqtt_passed"] is expected_technical
    assert metrics["gateway_mqtt_owner_review_recorded"] is expected_review
    # The report writer must never manufacture a human-review status.
    assert rendered["gateway_mqtt_phase252"]["real_supabase_validation_status"] == review_status
    if case == "invalid_evidence_review_claim":
        assert metrics["gateway_mqtt_independent_validator_failures"]
    assert "Technical MQTT acceptance:" in (out / "cloud-integration-report.md").read_text()
