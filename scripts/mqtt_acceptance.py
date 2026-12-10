"""Fail-closed shared acceptance rules for the real MQTT/PostgreSQL regression."""
from __future__ import annotations
import math
from typing import Any


def evaluate_mqtt_acceptance(report: dict[str, Any]) -> list[str]:
    failures: list[str] = []
    if not isinstance(report, dict):
        return ["mqtt_report_missing"]
    equal_counts = ("independent_source_count", "durable_enqueue_count", "attempted_count",
                    "application_ack_count", "telemetry_count", "receipt_count")
    values = [report.get(key) for key in equal_counts]
    if any(not isinstance(value, int) or isinstance(value, bool) or value < 0 for value in values):
        failures.append("required_reconciliation_measurement_unavailable")
    elif len(set(values)) != 1:
        failures.append("mqtt_id_reconciliation_mismatch")
    if report.get("missing_ids") != 0 or report.get("unknown_ids") != 0 or report.get("duplicate_telemetry_rows") != 0:
        failures.append("mqtt_database_id_integrity_failed")
    if report.get("queue_pending_end") != 0 or report.get("queue_inflight_end") != 0:
        failures.append("mqtt_queue_not_drained")
    if report.get("sqlite_integrity") != "ok":
        failures.append("mqtt_sqlite_integrity_failed")
    for flag in ("outage_sampling_continued", "broker_restart_reconnected",
                 "sender_operational_after_recoverable_failure", "broker_session_loss_recovered",
                 "same_file_gateway_restart_recovered",
                 "puback_without_commit_kept_sqlite_pending", "commit_without_application_ack_kept_sqlite_pending",
                 "same_id_retry_after_withheld_ack", "delete_only_after_valid_application_ack",
                 "duplicate_delivery_idempotent", "out_of_order_kept_latest_snapshot",
                 "security_acl_passed", "payload_identity_mismatch_rejected",
                 "invalid_credentials_rejected", "invalid_tls_ca_rejected",
                 "retained_ack_publish_denied",
                 "forged_ack_rejected", "graceful_shutdown"):
        if report.get(flag) is not True:
            failures.append(f"{flag}_not_proven")
    pool = report.get("connection_budget")
    if not isinstance(pool, dict):
        failures.append("connection_budget_missing")
    elif (pool.get("role_limit") != 4 or pool.get("api_pool_size") != 3
          or pool.get("max_overflow") != 0 or pool.get("reserved_connections") != 1
          or pool.get("planned_total_with_reserve") != 4
          or not isinstance(pool.get("peak_runtime_sessions"), int)
          or isinstance(pool.get("peak_runtime_sessions"), bool)
          or pool["peak_runtime_sessions"] > 3):
        failures.append("connection_budget_exceeded_or_unverified")
    populations = report.get("latency_populations_ms")
    if not isinstance(populations, dict):
        failures.append("latency_population_classification_missing")
    else:
        for name in ("backlog_free_source_to_application_ack_ms",
                     "recovery_period_new_source_to_application_ack_ms",
                     "offline_origin_recovery_to_application_ack_ms"):
            item = populations.get(name)
            if not isinstance(item, dict) or not isinstance(item.get("count"), int) or item["count"] <= 0:
                failures.append(f"{name}_unavailable")
                continue
            for statistic in ("p50", "p95", "max"):
                value = item.get(statistic)
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                    failures.append(f"{name}_{statistic}_invalid")
    comparison = report.get("equivalent_steady_state_comparison")
    if not isinstance(comparison, dict):
        failures.append("equivalent_http_mqtt_comparison_missing")
    else:
        workload = comparison.get("equivalent_workload")
        if not isinstance(workload, dict) or any(workload.get(key) is not True for key in (
                "same_opcua_simulator", "same_api_postgresql_pool", "same_gateway_build_and_sqlite_audit")):
            failures.append("equivalent_http_mqtt_workload_unverified")
        for name, latency_key in (("mqtt", "source_to_application_ack_ms"),
                                  ("http", "source_to_http_ack_ms")):
            transport = comparison.get(name)
            latency = transport.get(latency_key) if isinstance(transport, dict) else None
            if not isinstance(latency, dict) or not isinstance(latency.get("count"), int) or latency["count"] <= 0:
                failures.append(f"{name}_steady_state_latency_unavailable")
            if (not isinstance(transport, dict)
                    or not isinstance(transport.get("cpu_percent"), dict)
                    or not isinstance(transport["cpu_percent"].get("count"), int)
                    or transport["cpu_percent"]["count"] <= 0
                    or not isinstance(transport.get("rss_bytes"), dict)
                    or not isinstance(transport["rss_bytes"].get("count"), int)
                    or transport["rss_bytes"]["count"] <= 0):
                failures.append(f"{name}_steady_state_resources_unavailable")
        mqtt_comparison = comparison.get("mqtt", {})
        http_comparison = comparison.get("http", {})
        if not isinstance(mqtt_comparison.get("publish_message_count"), int) or mqtt_comparison["publish_message_count"] <= 0:
            failures.append("mqtt_steady_state_publish_count_unavailable")
        if not isinstance(http_comparison.get("http_request_count"), int) or http_comparison["http_request_count"] <= 0:
            failures.append("http_steady_state_request_count_unavailable")
    measurements = report.get("measurements")
    if not isinstance(measurements, dict):
        failures.append("required_performance_measurements_unavailable")
    else:
        for name in ("source_to_application_ack_ms", "mqtt_transport_latency_ms", "gateway_cpu_percent",
                     "gateway_rss_bytes", "publish_frequency_per_second", "retry_count", "max_inflight"):
            item = measurements.get(name)
            if not isinstance(item, dict) or not isinstance(item.get("count"), int) or item["count"] <= 0:
                failures.append(f"{name}_unavailable")
                continue
            for statistic in ("p50", "p95", "max"):
                value = item.get(statistic)
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                    failures.append(f"{name}_{statistic}_invalid")
            if name == "max_inflight" and isinstance(item.get("max"), (int, float)) and item["max"] > 32:
                failures.append("mqtt_inflight_bound_exceeded")
    return sorted(set(failures))
