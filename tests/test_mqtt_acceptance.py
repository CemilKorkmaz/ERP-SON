import math
import sys
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from mqtt_acceptance import evaluate_mqtt_acceptance


def valid_report():
    return {"independent_source_count": 2, "durable_enqueue_count": 2, "attempted_count": 2,
        "application_ack_count": 2, "telemetry_count": 2, "receipt_count": 2,
        "missing_ids": 0, "unknown_ids": 0, "duplicate_telemetry_rows": 0,
        "queue_pending_end": 0, "queue_inflight_end": 0, "sqlite_integrity": "ok",
        "outage_sampling_continued": True, "broker_restart_reconnected": True,
        "sender_operational_after_recoverable_failure": True,
        "broker_session_loss_recovered": True,
        "same_file_gateway_restart_recovered": True, "puback_without_commit_kept_sqlite_pending": True,
        "commit_without_application_ack_kept_sqlite_pending": True, "same_id_retry_after_withheld_ack": True,
        "delete_only_after_valid_application_ack": True, "duplicate_delivery_idempotent": True,
        "out_of_order_kept_latest_snapshot": True, "security_acl_passed": True,
        "payload_identity_mismatch_rejected": True,
        "invalid_credentials_rejected": True, "invalid_tls_ca_rejected": True,
        "retained_ack_publish_denied": True,
        "forged_ack_rejected": True, "graceful_shutdown": True,
        "connection_budget": {"role_limit":4,"api_pool_size":3,"max_overflow":0,
            "reserved_connections":1,"planned_total_with_reserve":4,"peak_runtime_sessions":2},
        "latency_populations_ms": {name: {"count":1,"p50":0.0,"p95":0.0,"max":0.0} for name in (
            "backlog_free_source_to_application_ack_ms", "recovery_period_new_source_to_application_ack_ms",
            "offline_origin_recovery_to_application_ack_ms")},
        "equivalent_steady_state_comparison": {"equivalent_workload":{"same_opcua_simulator":True,
            "same_api_postgresql_pool":True,"same_gateway_build_and_sqlite_audit":True},
            "mqtt":{"source_to_application_ack_ms":{"count":1},"cpu_percent":{"count":1},
                "rss_bytes":{"count":1},"publish_message_count":1},
            "http":{"source_to_http_ack_ms":{"count":1},"cpu_percent":{"count":1},
                "rss_bytes":{"count":1},"http_request_count":1}},
        "measurements": {name: {"count": 1, "p50": 0.0, "p95": 0.0, "max": 0.0} for name in (
            "source_to_application_ack_ms", "mqtt_transport_latency_ms", "gateway_cpu_percent",
            "gateway_rss_bytes", "publish_frequency_per_second", "retry_count", "max_inflight")}}


def test_acceptance_distinguishes_valid_zero_from_unavailable():
    assert evaluate_mqtt_acceptance(valid_report()) == []


@pytest.mark.parametrize("bad", [None, True, "0", float("nan"), float("inf"), -1])
def test_required_metrics_reject_invalid_values_without_zero_coercion(bad):
    report = valid_report()
    report["measurements"]["mqtt_transport_latency_ms"]["p95"] = bad
    assert "mqtt_transport_latency_ms_p95_invalid" in evaluate_mqtt_acceptance(report)


def test_missing_counts_and_failed_security_proofs_fail_closed():
    report = valid_report()
    report["receipt_count"] = None
    report["invalid_tls_ca_rejected"] = False
    failures = evaluate_mqtt_acceptance(report)
    assert "required_reconciliation_measurement_unavailable" in failures
    assert "invalid_tls_ca_rejected_not_proven" in failures
