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
        "initial_queue_drain_evidence": {
            "drained": True, "timed_out": False, "sample_count": 1,
            "queue_at_drain_start": {key: 0 for key in FINAL_QUEUE_KEYS},
            "delay_probe": {"enabled": False, "passed": None},
        },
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
            },
            "http": {
                "source_to_http_ack_ms": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "cpu_percent": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "rss_bytes": {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0},
                "http_request_count": 1,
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


def test_acceptance_distinguishes_valid_zero_from_unavailable():
    report = valid_report()
    report["final_queue_measurements"]["blocked_pending"] = None
    failures = evaluate_mqtt_acceptance(report)
    assert "final_queue_category_not_measured:blocked_pending" in failures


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
    report["initial_queue_drain_evidence"]["delay_probe"] = {
        "enabled": True, "passed": False,
    }

    failures = evaluate_mqtt_acceptance(report)

    assert "initial_witness_ack_and_persistence_unverified" in failures
    assert "initial_drain_delay_probe_failed" in failures
