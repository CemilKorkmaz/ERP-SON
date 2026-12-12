"""Fail-closed MQTT acceptance for Phase 2.5.1 and Phase 2.5.2 reports."""
from __future__ import annotations

import math
from typing import Any


PHASE252_SCENARIOS = (
    "normal_120s",
    "historical_3500_live",
    "broker_120s_recovery",
    "same_sqlite_gateway_restart",
    "commit_lost_ack_retry",
    "puback_before_persistence",
    "duplicate_out_of_order_latest",
    "tenant_and_transport_security",
)
PHASE252_QUEUE_KEYS = (
    "pending", "live_pending", "history_pending", "in_flight",
    "blocked_pending", "failed", "error_queue", "retry_deferred",
)
PHASE252_SET_CHECKS = (
    "source_equals_durable_enqueue",
    "durable_enqueue_equals_attempted",
    "attempted_equals_application_ack",
    "application_ack_equals_persisted_telemetry",
    "persisted_telemetry_equals_receipts",
    "no_missing_ids",
    "no_unexpected_ids",
    "no_unexpected_receipt_ids",
    "no_duplicate_telemetry_ids",
    "no_duplicate_receipt_ids",
    "no_unresolved_ids",
)


def _legacy_mqtt_acceptance(report: dict[str, Any]) -> list[str]:
    """Keep the Phase 2.5.1 regression contract intact while adding the stricter 2.5.2 profile."""
    failures: list[str] = []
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
                 "same_file_gateway_restart_recovered", "puback_without_commit_kept_sqlite_pending",
                 "commit_without_application_ack_kept_sqlite_pending", "same_id_retry_after_withheld_ack",
                 "delete_only_after_valid_application_ack", "duplicate_delivery_idempotent",
                 "out_of_order_kept_latest_snapshot", "security_acl_passed",
                 "payload_identity_mismatch_rejected", "invalid_credentials_rejected",
                 "invalid_tls_ca_rejected", "retained_ack_publish_denied", "forged_ack_rejected",
                 "graceful_shutdown"):
        if report.get(flag) is not True:
            failures.append(f"{flag}_not_proven")
    pool = report.get("connection_budget")
    if not isinstance(pool, dict):
        failures.append("connection_budget_missing")
    elif (any(type(pool.get(key)) is not int for key in (
                "role_limit", "api_pool_size", "max_overflow", "reserved_connections",
                "planned_total_with_reserve", "peak_runtime_sessions"))
          or pool.get("role_limit") != 4 or pool.get("api_pool_size") != 3
          or pool.get("max_overflow") != 0 or pool.get("reserved_connections") != 1
          or pool.get("planned_total_with_reserve") != 4
          or pool.get("peak_runtime_sessions", 4) < 0 or pool.get("peak_runtime_sessions", 4) > 3):
        failures.append("connection_budget_exceeded_or_unverified")
    populations = report.get("latency_populations_ms")
    if not isinstance(populations, dict):
        failures.append("latency_population_classification_missing")
    else:
        for name in ("backlog_free_source_to_application_ack_ms",
                     "recovery_period_new_source_to_application_ack_ms",
                     "offline_origin_recovery_to_application_ack_ms"):
            item = populations.get(name)
            if not isinstance(item, dict) or type(item.get("count")) is not int or item["count"] <= 0:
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
            if not isinstance(latency, dict) or type(latency.get("count")) is not int or latency["count"] <= 0:
                failures.append(f"{name}_steady_state_latency_unavailable")
            if (not isinstance(transport, dict)
                    or not isinstance(transport.get("cpu_percent"), dict)
                    or type(transport["cpu_percent"].get("count")) is not int
                    or transport["cpu_percent"]["count"] <= 0
                    or not isinstance(transport.get("rss_bytes"), dict)
                    or type(transport["rss_bytes"].get("count")) is not int
                    or transport["rss_bytes"]["count"] <= 0):
                failures.append(f"{name}_steady_state_resources_unavailable")
        if type(comparison.get("mqtt", {}).get("publish_message_count")) is not int or comparison["mqtt"]["publish_message_count"] <= 0:
            failures.append("mqtt_steady_state_publish_count_unavailable")
        if type(comparison.get("http", {}).get("http_request_count")) is not int or comparison["http"]["http_request_count"] <= 0:
            failures.append("http_steady_state_request_count_unavailable")
    measurements = report.get("measurements")
    if not isinstance(measurements, dict):
        failures.append("required_performance_measurements_unavailable")
    else:
        for name in ("source_to_application_ack_ms", "mqtt_transport_latency_ms", "gateway_cpu_percent",
                     "gateway_rss_bytes", "publish_frequency_per_second", "retry_count", "max_inflight"):
            item = measurements.get(name)
            if not isinstance(item, dict) or type(item.get("count")) is not int or item["count"] <= 0:
                failures.append(f"{name}_unavailable")
                continue
            for statistic in ("p50", "p95", "max"):
                value = item.get(statistic)
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                    failures.append(f"{name}_{statistic}_invalid")
            if name == "max_inflight" and isinstance(item.get("max"), (int, float)) and item["max"] > 32:
                failures.append("mqtt_inflight_bound_exceeded")
    return failures


def _valid_metric_summary(value: Any, *, name: str, failures: list[str]) -> None:
    if not isinstance(value, dict) or type(value.get("count")) is not int or value["count"] <= 0:
        failures.append(f"{name}_unavailable")
        return
    for statistic in ("p50", "p95", "max"):
        item = value.get(statistic)
        if (isinstance(item, bool) or not isinstance(item, (int, float))
                or not math.isfinite(item) or item < 0):
            failures.append(f"{name}_{statistic}_invalid")


def _phase252_acceptance(report: dict[str, Any]) -> list[str]:
    failures: list[str] = []

    witness = report.get("initial_witness_evidence")
    witness_counts = ("witness_count", "gateway_application_ack_count",
        "sqlite_acknowledged_count", "persisted_telemetry_count", "persisted_receipt_count")
    if (not isinstance(witness, dict)
            or any(type(witness.get(key)) is not int or witness[key] < 0 for key in witness_counts)
            or witness.get("witness_count", 0) <= 0
            or any(witness.get(key) != witness.get("witness_count") for key in witness_counts[1:])
            or not isinstance(witness.get("witness_id_set_sha256"), str)
            or len(witness["witness_id_set_sha256"]) != 64
            or any(char not in "0123456789abcdef" for char in witness["witness_id_set_sha256"])
            or any(witness.get(key) is not True for key in (
                "all_gateway_application_acked", "all_sqlite_acknowledged",
                "all_persisted", "all_receipts_present"))
            or witness.get("outbound_pending_count") != 0
            or witness.get("duplicate_telemetry_rows") != 0
            or witness.get("duplicate_receipt_rows") != 0):
        failures.append("initial_witness_ack_and_persistence_unverified")
    drain = report.get("initial_queue_drain_evidence")
    if (not isinstance(drain, dict) or drain.get("drained") is not True
            or drain.get("timed_out") is not False
            or type(drain.get("sample_count")) is not int or drain["sample_count"] <= 0
            or not isinstance(drain.get("queue_at_drain_start"), dict)):
        failures.append("initial_queue_drain_diagnostic_unavailable")
    elif (isinstance(drain.get("delay_probe"), dict)
            and drain["delay_probe"].get("enabled") is True
            and drain["delay_probe"].get("passed") is not True):
        failures.append("initial_drain_delay_probe_failed")

    count_fields = (
        "independent_source_count", "durable_enqueue_count", "attempted_count",
        "application_ack_count", "telemetry_count", "receipt_count",
        "sampled_source_count", "seeded_historical_count", "missing_ids", "unknown_ids",
        "unexpected_receipt_ids", "duplicate_telemetry_rows", "duplicate_receipt_rows",
        "unresolved_ids", "historical_seed_count", "live_source_ids_during_history",
        "unexplained_sqlstate_error_count",
    )
    for field in count_fields:
        value = report.get(field)
        if type(value) is not int or value < 0:
            failures.append(f"{field}_measurement_unavailable")
    six_sets = ("independent_source_count", "durable_enqueue_count", "attempted_count",
                "application_ack_count", "telemetry_count", "receipt_count")
    counts = [report.get(key) for key in six_sets]
    if any(type(value) is not int or value < 0 for value in counts):
        failures.append("required_reconciliation_measurement_unavailable")
    elif len(set(counts)) != 1:
        failures.append("mqtt_id_reconciliation_mismatch")
    if report.get("sampled_source_count") != report.get("independent_source_count", -1) - report.get("seeded_historical_count", -1):
        failures.append("sampled_and_historical_population_count_mismatch")
    if report.get("seeded_historical_count") != 3500 or report.get("historical_seed_count") != 3500:
        failures.append("historical_source_count_not_3500")
    if report.get("sampled_and_historical_disjoint") is not True:
        failures.append("sampled_and_historical_ids_not_disjoint")
    if report.get("historical_manifest_unique") is not True:
        failures.append("historical_manifest_ids_not_unique")
    if report.get("steady_workload_duration_seconds") is None or not isinstance(report.get("steady_workload_duration_seconds"), (int, float)) or isinstance(report.get("steady_workload_duration_seconds"), bool) or not math.isfinite(report["steady_workload_duration_seconds"]) or report["steady_workload_duration_seconds"] < 120:
        failures.append("three_furnace_two_second_window_under_120_seconds")
    if report.get("machine_count") != 3 or report.get("configured_sample_interval_seconds") != 2:
        failures.append("three_furnace_two_second_profile_not_proven")
    overlap_counts = (report.get("live_source_ids_during_history"),
                      report.get("historical_acks_during_live_window"))
    if (any(type(value) is not int or value < 0 for value in overlap_counts)
            or overlap_counts[0] <= 0 or overlap_counts[1] <= 0):
        failures.append("live_and_historical_work_not_overlapped")
    if report.get("broker_outage_seconds") is None or not isinstance(report.get("broker_outage_seconds"), (int, float)) or isinstance(report.get("broker_outage_seconds"), bool) or not math.isfinite(report["broker_outage_seconds"]) or report["broker_outage_seconds"] < 120:
        failures.append("broker_interruption_under_120_seconds")

    set_checks = report.get("id_set_reconciliation")
    if not isinstance(set_checks, dict) or any(set_checks.get(key) is not True for key in PHASE252_SET_CHECKS):
        failures.append("mqtt_id_set_reconciliation_failed")
    for key in ("missing_ids", "unknown_ids", "unexpected_receipt_ids", "duplicate_telemetry_rows",
                "duplicate_receipt_rows"):
        if report.get(key) != 0:
            failures.append(f"{key}_nonzero")
    if report.get("unresolved_ids") != 0:
        failures.append("mqtt_unresolved_ids_present")
    if report.get("unexplained_sqlstate_error_count") != 0:
        failures.append("unexplained_sqlstate_errors_present")
    sqlstate_summary = report.get("database_sqlstate_summary")
    if (not isinstance(sqlstate_summary, dict)
            or type(sqlstate_summary.get("failure_event_count")) is not int
            or sqlstate_summary.get("failure_event_count") != report.get("unexplained_sqlstate_error_count")
            or not isinstance(sqlstate_summary.get("sqlstate_counts"), dict)
            or not isinstance(sqlstate_summary.get("error_category_counts"), dict)):
        failures.append("database_sqlstate_summary_unavailable")

    sender = report.get("sender_health_evidence")
    if (not isinstance(sender, dict) or sender.get("healthy") is not True
            or type(sender.get("metric_sample_count")) is not int or sender["metric_sample_count"] <= 0
            or type(sender.get("application_ack_progress")) is not int
                or sender["application_ack_progress"] <= 0
            or sender.get("network_loop_alive") is not True
            or sender.get("sender_task_alive") is not True):
        failures.append("mqtt_sender_health_evidence_unavailable")
    paho = report.get("paho_failure_summary")
    if (not isinstance(paho, dict)
            or type(paho.get("failure_event_count")) is not int or paho["failure_event_count"] < 0
            or type(paho.get("recoverable_event_count")) is not int or paho["recoverable_event_count"] < 0
            or not isinstance(paho.get("paho_return_codes"), list)
            or not isinstance(paho.get("exception_classes"), list)):
        failures.append("mqtt_paho_diagnostic_summary_unavailable")

    queue = report.get("final_queue_measurements")
    if not isinstance(queue, dict):
        failures.append("final_queue_measurements_missing")
    else:
        for key in PHASE252_QUEUE_KEYS:
            value = queue.get(key)
            if type(value) is not int or value < 0:
                failures.append(f"final_queue_category_not_measured:{key}")
            elif value != 0:
                failures.append(f"final_queue_not_empty:{key}")

    if report.get("sqlite_integrity") != "ok":
        failures.append("mqtt_sqlite_integrity_failed")
    if report.get("sender_lifecycle_healthy") is not True:
        failures.append("mqtt_sender_lifecycle_unhealthy_or_unverified")
    if report.get("snapshots_match_latest_source") is not True:
        failures.append("latest_machine_snapshots_incorrect")
    if report.get("graceful_shutdown") is not True:
        failures.append("graceful_shutdown_failed")
    if report.get("scoped_cleanup_succeeded") is not True:
        failures.append("scoped_cleanup_failed")

    scenarios = report.get("scenario_results")
    if not isinstance(scenarios, dict):
        failures.append("mqtt_scenario_results_missing")
    else:
        for scenario in PHASE252_SCENARIOS:
            item = scenarios.get(scenario)
            if not isinstance(item, dict) or item.get("status") != "passed":
                failures.append(f"scenario_{scenario}_not_passed")

    for flag in (
        "outage_sampling_continued", "broker_restart_reconnected",
        "sender_operational_after_recoverable_failure", "broker_session_loss_recovered",
        "same_file_gateway_restart_recovered", "puback_without_commit_kept_sqlite_pending",
        "commit_without_application_ack_kept_sqlite_pending", "same_id_retry_after_withheld_ack",
        "delete_only_after_valid_application_ack", "duplicate_delivery_idempotent",
        "out_of_order_kept_latest_snapshot", "tenant_isolation_proven",
        "unauthorized_publication_rejected", "forged_ack_rejected",
        "retained_message_rejected", "invalid_credentials_rejected",
        "untrusted_tls_rejected",
    ):
        if report.get(flag) is not True:
            failures.append(f"{flag}_not_proven")

    pool = report.get("connection_budget")
    if not isinstance(pool, dict):
        failures.append("connection_budget_missing")
    elif (any(type(pool.get(key)) is not int for key in (
                "role_limit", "api_pool_size", "max_overflow", "reserved_connections",
                "planned_total_with_reserve", "gateway_direct_database_clients", "peak_runtime_sessions",
                "runtime_session_sample_count", "runtime_session_monitor_error_count",
                "peak_checked_out_connections"))
          or pool.get("role_limit") != 4 or pool.get("api_pool_size") != 3
          or pool.get("max_overflow") != 0 or pool.get("reserved_connections") != 1
          or pool.get("planned_total_with_reserve") != 4
          or pool.get("shared_api_mqtt_engine") is not True
          or pool.get("gateway_direct_database_clients") != 0
          or pool.get("runtime_session_sample_count", 0) < 2
          or pool.get("runtime_session_monitor_error_count") != 0
          or pool.get("peak_checked_out_connections", 4) < 0
          or pool.get("peak_checked_out_connections", 4) > 3
          or pool.get("peak_runtime_sessions", 4) < 1 or pool.get("peak_runtime_sessions", 4) > 3):
        failures.append("connection_budget_exceeded_or_unverified")

    populations = report.get("latency_populations_ms")
    if not isinstance(populations, dict):
        failures.append("latency_population_classification_missing")
    else:
        for name in ("backlog_free_source_to_application_ack_ms",
                     "recovery_period_new_source_to_application_ack_ms",
                     "offline_origin_recovery_to_application_ack_ms"):
            _valid_metric_summary(populations.get(name), name=name, failures=failures)

    comparison = report.get("equivalent_steady_state_comparison")
    if not isinstance(comparison, dict):
        failures.append("equivalent_http_mqtt_comparison_missing")
    else:
        if comparison.get("performed") is not True or comparison.get("winner_claimed") is not False:
            failures.append("unsupported_transport_winner_claim")
        workload = comparison.get("equivalent_workload")
        equivalent_fields = (
            "same_opcua_simulator", "same_machine_set", "same_poll_interval",
            "same_api_postgresql_pool", "same_gateway_build_and_sqlite_audit",
            "same_steady_window_duration",
        )
        if (not isinstance(workload, dict) or comparison.get("comparable_conditions_verified") is not True
                or any(workload.get(key) is not True for key in equivalent_fields)):
            failures.append("equivalent_http_mqtt_workload_unverified")
        mqtt = comparison.get("mqtt")
        http = comparison.get("http")
        if not isinstance(mqtt, dict) or not isinstance(http, dict):
            failures.append("equivalent_http_mqtt_measurements_missing")
        else:
            for name, section in (("mqtt", mqtt), ("http", http)):
                latency_key = "source_to_application_ack_ms" if name == "mqtt" else "source_to_http_ack_ms"
                _valid_metric_summary(section.get(latency_key), name=f"{name}_steady_state_latency", failures=failures)
                _valid_metric_summary(section.get("cpu_percent"), name=f"{name}_steady_state_cpu", failures=failures)
                _valid_metric_summary(section.get("rss_bytes"), name=f"{name}_steady_state_rss", failures=failures)
                count_key = "publish_message_count" if name == "mqtt" else "http_request_count"
                if type(section.get(count_key)) is not int or section[count_key] <= 0:
                    failures.append(f"{name}_steady_state_count_unavailable")

    measurements = report.get("measurements")
    required_measurements = (
        "source_to_application_ack_ms", "mqtt_transport_latency_ms", "gateway_cpu_percent",
        "gateway_rss_bytes", "publish_frequency_per_second", "retry_count", "max_inflight",
        "source_cadence_seconds", "throughput_messages_per_second",
    )
    if not isinstance(measurements, dict):
        failures.append("required_performance_measurements_unavailable")
    else:
        for name in required_measurements:
            _valid_metric_summary(measurements.get(name), name=name, failures=failures)
        inflight = measurements.get("max_inflight")
        if isinstance(inflight, dict) and isinstance(inflight.get("max"), (int, float)) and inflight["max"] > 32:
            failures.append("mqtt_inflight_bound_exceeded")
    return failures


def evaluate_mqtt_acceptance(report: dict[str, Any]) -> list[str]:
    if not isinstance(report, dict):
        return ["mqtt_report_missing"]
    if report.get("schema_version") == 2 or report.get("profile") == "phase252_gateway_mqtt":
        return sorted(set(_phase252_acceptance(report)))
    return sorted(set(_legacy_mqtt_acceptance(report)))
