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
PHASE252_COHORTS = {
    "historical_backlog": False,
    "mqtt_comparison": True,
    "broker_recovery": True,
    "http_comparison": True,
}
PHASE252_COHORT_COUNT_FIELDS = (
    "generated_count", "source_read_count", "attempted_count",
    "gateway_application_ack_count", "gateway_acknowledged_count",
    "persisted_telemetry_count", "receipt_count", "duplicate_telemetry_rows",
    "duplicate_receipt_rows", "cohort_pending_count", "cohort_error_count",
    "queue_pending_count",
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



def _number_is(value: Any, expected: float) -> bool:
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
        and math.isfinite(float(value)) and math.isclose(float(value), expected, rel_tol=0, abs_tol=1e-6))


def _initial_delivery_readiness_failures(report: dict[str, Any]) -> list[str]:
    """Revalidate bounded, fresh live progress; the initial live queue need not be empty."""
    failures: list[str] = []
    readiness = report.get("initial_delivery_readiness")
    if not isinstance(readiness, dict):
        return ["initial_delivery_readiness_unverified"]

    bounds = readiness.get("bounds")
    bounds = bounds if isinstance(bounds, dict) else {}
    machines = report.get("machine_count")
    interval = report.get("configured_sample_interval_seconds")
    source_batch = machines if type(machines) is int and machines > 0 else 0
    poll_interval = (float(interval) if isinstance(interval, (int, float))
        and not isinstance(interval, bool) and math.isfinite(float(interval)) and interval > 0 else 0.0)
    ack_timeout = 5.0
    progress_window = 5.0
    required_windows = 3
    gateway_inflight, gateway_queued = 32, 64
    consumer_queue, consumer_workers, consumer_batch = 32, 2, 32
    poll_batches = math.ceil((ack_timeout + poll_interval) / poll_interval) if poll_interval else 0
    timeout_source_bound = poll_batches * source_batch
    oldest_age_bound = 5.0  # Independent readiness guard; not inferred from a latency percentile.
    gateway_capacity = gateway_inflight + gateway_queued
    consumer_capacity = consumer_queue + consumer_workers * consumer_batch
    capacity_bound = min(gateway_capacity, consumer_capacity)
    max_live_pending = min(timeout_source_bound, capacity_bound)
    min_poll_batches = math.floor(progress_window / poll_interval) if poll_interval else 0
    min_source_delta = min_poll_batches * source_batch
    expected_bounds = {
        "source_messages_per_poll_batch": source_batch,
        "source_poll_interval_seconds": poll_interval,
        "nominal_source_rate_per_second": source_batch / poll_interval if poll_interval else None,
        "application_ack_timeout_seconds": ack_timeout,
        "poll_batches_in_ack_timeout_plus_boundary": poll_batches,
        "ack_timeout_plus_boundary_source_bound": timeout_source_bound,
        "gateway_max_inflight": gateway_inflight,
        "gateway_max_queued": gateway_queued,
        "gateway_outstanding_capacity": gateway_capacity,
        "consumer_queue_capacity": consumer_queue,
        "consumer_workers": consumer_workers,
        "consumer_batch_size": consumer_batch,
        "consumer_processing_capacity": consumer_capacity,
        "capacity_bound": capacity_bound,
        "max_live_pending": max_live_pending,
        "max_oldest_live_pending_age_seconds": oldest_age_bound,
        "boundary_batch_allowance": source_batch,
        "minimum_poll_batches_per_progress_window": min_poll_batches,
        "minimum_source_messages_per_progress_window": min_source_delta,
        "minimum_source_rate_per_progress_window": min_source_delta / progress_window,
        "progress_window_seconds": progress_window,
        "required_successive_progress_windows": required_windows,
        "readiness_sample_interval_seconds": 0.5,
        "gateway_metrics_interval_seconds": 5.0,
        "gateway_metric_stale_after_seconds": 10.0 + poll_interval,
        "consumer_health_interval_seconds": 0.5,
        "consumer_metric_stale_after_seconds": 2.5,
    }
    for key, expected in expected_bounds.items():
        actual = bounds.get(key)
        if expected is None:
            valid = False
        elif isinstance(expected, float):
            valid = _number_is(actual, expected)
        else:
            valid = type(actual) is int and actual == expected
        if not valid:
            failures.append("initial_delivery_bounds_invalid")
            break

    timeout = readiness.get("timeout_seconds")
    waited = readiness.get("waited_seconds")
    sample_count = readiness.get("sample_count")
    samples = readiness.get("samples")
    windows = readiness.get("progress_windows")
    if (readiness.get("readiness_passed") is not True
            or readiness.get("timed_out") is not False
            or not _number_is(timeout, 20.0)
            or not _number_is(readiness.get("sampling_interval_seconds"), 0.5)
            or not isinstance(waited, (int, float)) or isinstance(waited, bool)
            or not math.isfinite(float(waited)) or not 0 <= waited <= 20.0
            or readiness.get("classification") != "bounded_live_progress"
            or readiness.get("initial_witnesses_verified") is not True
            or readiness.get("diagnostic_collection_complete") is not True
            or readiness.get("diagnostic_collection_error_class") is not None
            or readiness.get("reason_codes") != []
            or type(sample_count) is not int or not 1 <= sample_count <= 48
            or not isinstance(samples, list) or len(samples) != sample_count
            or type(readiness.get("queue_samples_unavailable")) is not int
            or readiness["queue_samples_unavailable"] != 0
            or type(readiness.get("progress_window_count")) is not int
            or readiness["progress_window_count"] < required_windows
            or type(readiness.get("successive_progress_windows_required")) is not int
            or readiness["successive_progress_windows_required"] != required_windows
            or not isinstance(windows, list)
            or len(windows) != readiness.get("progress_window_count")
            or type(readiness.get("sender_healthy_sample_count")) is not int
            or readiness["sender_healthy_sample_count"] != sample_count
            or type(readiness.get("sender_observation_count")) is not int
            or readiness["sender_observation_count"] != sample_count
            or type(readiness.get("gateway_process_alive_sample_count")) is not int
            or readiness["gateway_process_alive_sample_count"] != sample_count
            or type(readiness.get("consumer_healthy_sample_count")) is not int
            or readiness["consumer_healthy_sample_count"] != sample_count):
        failures.append("initial_delivery_readiness_unverified")
        return failures

    required_queue_counts = (
        "pending", "live_pending", "history_pending", "failed", "error_queue",
        "blocked_pending", "expired_leases", "retry_deferred", "live_source_count",
        "live_application_ack_count", "live_publish_attempt_count",
        "live_broker_puback_count", "live_inflight_count",
    )
    expected_sender_stale = 10.0 + poll_interval
    expected_consumer_stale = 2.5
    queue_pending: list[int] = []
    queue_live_pending: list[int] = []
    live_ages: list[float] = []
    elapsed_values: list[float] = []
    trace_samples: list[dict[str, Any]] = []
    sender_healthy = 0
    consumer_healthy = 0
    for sample in samples:
        if not isinstance(sample, dict):
            failures.append("initial_delivery_sample_invalid")
            continue
        elapsed_value = sample.get("elapsed_seconds")
        queue = sample.get("queue")
        sender = sample.get("sender")
        consumer = sample.get("consumer")
        if (not isinstance(elapsed_value, (int, float)) or isinstance(elapsed_value, bool)
                or not math.isfinite(float(elapsed_value)) or elapsed_value < 0
                or sample.get("sample_stage") not in {"readiness_sample", "readiness_complete"}
                or sample.get("gateway_process_alive") is not True
                or not isinstance(queue, dict) or not isinstance(sender, dict)
                or not isinstance(consumer, dict)):
            failures.append("initial_delivery_sample_invalid")
            continue
        elapsed_values.append(float(elapsed_value))
        if any(type(queue.get(key)) is not int or queue[key] < 0 for key in required_queue_counts):
            failures.append("initial_delivery_queue_sample_invalid")
            continue
        queue_pending.append(queue["pending"])
        queue_live_pending.append(queue["live_pending"])
        if (queue["pending"] != queue["live_pending"] + queue["history_pending"]
                + queue["blocked_pending"] or queue["failed"] != queue["error_queue"]):
            failures.append("initial_delivery_queue_accounting_invalid")
        if abs(queue["live_inflight_count"] - queue["live_pending"]) > source_batch:
            failures.append("initial_delivery_flow_balance_invalid")
        if (queue["live_application_ack_count"] > queue["live_source_count"]
                or queue["live_inflight_count"] != queue["live_source_count"]
                    - queue["live_application_ack_count"]
                or queue["live_broker_puback_count"] > queue["live_publish_attempt_count"]):
            failures.append("initial_delivery_flow_balance_invalid")
        age = queue.get("oldest_live_pending_age_seconds")
        if queue["live_pending"] > 0:
            if (not isinstance(age, (int, float)) or isinstance(age, bool)
                    or not math.isfinite(float(age)) or age < 0):
                failures.append("initial_delivery_queue_age_unavailable")
            else:
                live_ages.append(float(age))
                if age > oldest_age_bound:
                    failures.append("initial_delivery_age_bound_exceeded")
        if any(queue[key] != 0 for key in (
                "history_pending", "failed", "error_queue", "blocked_pending",
                "expired_leases", "retry_deferred")):
            failures.append("initial_delivery_queue_failure_or_deferred_work")
        if queue["pending"] > max_live_pending or queue["live_pending"] > max_live_pending:
            failures.append("initial_delivery_pending_bound_exceeded")

        sender_age = sender.get("sample_age_seconds")
        if (not isinstance(sender_age, (int, float)) or isinstance(sender_age, bool)
                or not math.isfinite(float(sender_age)) or sender_age < 0
                or sender_age > expected_sender_stale
                or sender.get("healthy") is not True
                or sender.get("network_loop_alive") is not True
                or sender.get("transport_ready") is not True
                or sender.get("sender_task_alive") is not True
                or type(sender.get("consecutive_recoverable_failures")) is not int
                or sender.get("consecutive_recoverable_failures") != 0):
            failures.append("initial_delivery_sender_unhealthy_or_stale")
        else:
            sender_healthy += 1

        consumer_age = consumer.get("sample_age_seconds")
        metrics = consumer.get("metrics") if isinstance(consumer.get("metrics"), dict) else {}
        activity = consumer.get("worker_activity") if isinstance(consumer.get("worker_activity"), dict) else {}
        if (not isinstance(consumer_age, (int, float)) or isinstance(consumer_age, bool)
                or not math.isfinite(float(consumer_age)) or consumer_age < 0
                or consumer_age > expected_consumer_stale
                or consumer.get("enabled") is not True or consumer.get("connected") is not True
                or consumer.get("network_loop_alive") is not True
                or consumer.get("worker_count") != consumer_workers
                or consumer.get("workers_alive") != consumer_workers
                or any(type(metrics.get(key)) is not int or metrics[key] < 0 for key in (
                    "worker_active", "received", "accepted", "rejected", "queue_full",
                    "ack_published", "ack_publish_error", "persist_failure_count"))
                or any(type(activity.get(key)) is not int or activity[key] < 0 for key in (
                    "active_workers", "batches_started", "batches_completed"))):
            failures.append("initial_delivery_consumer_unhealthy_or_stale")
        elif any(metrics.get(key) != 0 for key in (
                "rejected", "queue_full", "ack_publish_error", "persist_failure_count")):
            failures.append("initial_delivery_consumer_reported_failure")
        else:
            consumer_healthy += 1
        if (all(type(metrics.get(key)) is int and metrics[key] >= 0 for key in (
                    "received", "accepted", "ack_published"))
                and type(activity.get("batches_completed")) is int
                and activity["batches_completed"] >= 0):
            trace_samples.append(sample)

    elapsed_span = (elapsed_values[-1] - elapsed_values[0]) if len(elapsed_values) >= 2 else 0.0
    sample_gaps = [right - left for left, right in zip(elapsed_values, elapsed_values[1:])]
    if (len(elapsed_values) != sample_count
            or not elapsed_values
            or any(gap <= 0 or gap > 1.1 for gap in sample_gaps)
            or elapsed_values[0] > 0.5
            or elapsed_values[-1] > 20.0
            or elapsed_span < required_windows * progress_window
            or not _number_is(waited, round(elapsed_span, 3))
            or sender_healthy != sample_count or consumer_healthy != sample_count
            or len(queue_pending) != sample_count or len(queue_live_pending) != sample_count):
        failures.append("initial_delivery_samples_not_fresh_and_complete")
    if trace_samples:
        cumulative_keys = ("live_source_count", "live_application_ack_count",
            "live_publish_attempt_count", "live_broker_puback_count")
        consumer_metric_keys = ("received", "accepted", "ack_published")
        consumer_activity_keys = ("batches_started", "batches_completed")
        for before_sample, after_sample in zip(trace_samples, trace_samples[1:]):
            before, after = before_sample["queue"], after_sample["queue"]
            if any(after[key] < before[key] for key in cumulative_keys):
                failures.append("initial_delivery_flow_counters_not_monotonic")
                break
            before_metrics = before_sample["consumer"]["metrics"]
            after_metrics = after_sample["consumer"]["metrics"]
            before_activity = before_sample["consumer"]["worker_activity"]
            after_activity = after_sample["consumer"]["worker_activity"]
            if (any(after_metrics[key] < before_metrics[key] for key in consumer_metric_keys)
                    or any(after_activity[key] < before_activity[key]
                        for key in consumer_activity_keys)):
                failures.append("initial_delivery_consumer_counters_not_monotonic")
                break
    if queue_pending and readiness.get("peak_pending") != max(queue_pending):
        failures.append("initial_delivery_peak_pending_mismatch")
    if queue_live_pending and readiness.get("peak_live_pending") != max(queue_live_pending):
        failures.append("initial_delivery_peak_live_pending_mismatch")
    if live_ages and not _number_is(readiness.get("peak_oldest_live_pending_age_seconds"), max(live_ages)):
        failures.append("initial_delivery_peak_age_mismatch")
    if readiness.get("max_live_pending_bound") != max_live_pending:
        failures.append("initial_delivery_bounds_invalid")
    if not _number_is(readiness.get("max_oldest_live_pending_age_seconds"), oldest_age_bound):
        failures.append("initial_delivery_bounds_invalid")

    window_count_keys = (
        "source_delta", "minimum_source_delta", "application_ack_delta",
        "publish_attempt_delta", "broker_puback_delta", "consumer_received_delta",
        "consumer_accepted_delta", "consumer_ack_published_delta",
        "consumer_batches_completed_delta",
    )
    expected_pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    if len(trace_samples) == sample_count:
        left_index = 0
        target_elapsed = elapsed_values[0] + progress_window
        for right_index in range(1, len(trace_samples)):
            right_elapsed = elapsed_values[right_index]
            if right_elapsed + 1e-9 < target_elapsed:
                continue
            expected_pairs.append((trace_samples[left_index], trace_samples[right_index]))
            left_index = right_index
            target_elapsed = right_elapsed + progress_window
    if len(expected_pairs) != len(windows):
        failures.append("initial_delivery_progress_window_invalid")

    expected_progress_flags: list[bool] = []
    for index, window in enumerate(windows):
        if not isinstance(window, dict):
            failures.append("initial_delivery_progress_window_invalid")
            expected_progress_flags.append(False)
            continue
        if index >= len(expected_pairs):
            failures.append("initial_delivery_progress_window_invalid")
            expected_progress_flags.append(False)
            continue
        left_sample, right_sample = expected_pairs[index]
        left_queue, right_queue = left_sample["queue"], right_sample["queue"]
        left_metrics = left_sample["consumer"]["metrics"]
        right_metrics = right_sample["consumer"]["metrics"]
        left_activity = left_sample["consumer"]["worker_activity"]
        right_activity = right_sample["consumer"]["worker_activity"]
        start = float(left_sample["elapsed_seconds"])
        end = float(right_sample["elapsed_seconds"])
        deltas = {
            "source_delta": right_queue["live_source_count"] - left_queue["live_source_count"],
            "application_ack_delta": (right_queue["live_application_ack_count"]
                - left_queue["live_application_ack_count"]),
            "publish_attempt_delta": (right_queue["live_publish_attempt_count"]
                - left_queue["live_publish_attempt_count"]),
            "broker_puback_delta": (right_queue["live_broker_puback_count"]
                - left_queue["live_broker_puback_count"]),
            "consumer_received_delta": right_metrics["received"] - left_metrics["received"],
            "consumer_accepted_delta": right_metrics["accepted"] - left_metrics["accepted"],
            "consumer_ack_published_delta": (right_metrics["ack_published"]
                - left_metrics["ack_published"]),
            "consumer_batches_completed_delta": (right_activity["batches_completed"]
                - left_activity["batches_completed"]),
        }
        backlog_delta = right_queue["live_inflight_count"] - left_queue["live_inflight_count"]
        computed_progress = (end - start >= progress_window
            and deltas["source_delta"] >= min_source_delta
            and all(deltas[key] > 0 for key in deltas if key != "source_delta"))
        expected_progress_flags.append(computed_progress)
        if (not _number_is(window.get("start_elapsed_seconds"), start)
                or not _number_is(window.get("end_elapsed_seconds"), end)
                or any(type(window.get(key)) is not int or window[key] < 0 for key in window_count_keys)
                or window.get("minimum_source_delta") != min_source_delta
                or any(window.get(key) != value for key, value in deltas.items())
                or type(window.get("live_backlog_delta")) is not int
                or window["live_backlog_delta"] != backlog_delta
                or window.get("progress") is not computed_progress):
            failures.append("initial_delivery_progress_window_invalid")
    if (len(expected_progress_flags) < required_windows
            or not all(expected_progress_flags[-required_windows:])):
        failures.append("initial_delivery_progress_window_invalid")

    source_delta = readiness.get("source_delta")
    ack_delta = readiness.get("application_ack_delta")
    backlog_growth = readiness.get("net_backlog_growth")
    if (type(source_delta) is not int or source_delta < 0
            or type(ack_delta) is not int or ack_delta < 0
            or type(backlog_growth) is not int
            or backlog_growth != source_delta - ack_delta
            or backlog_growth > source_batch):
        failures.append("initial_delivery_backlog_bound_or_flow_balance_invalid")

    queue_start = readiness.get("queue_at_start")
    queue_end = readiness.get("queue_at_readiness")
    if not isinstance(queue_start, dict) or not isinstance(queue_end, dict):
        failures.append("initial_delivery_queue_endpoints_missing")
    elif len(trace_samples) == sample_count:
        first_queue, last_queue = trace_samples[0]["queue"], trace_samples[-1]["queue"]
        endpoint_keys = required_queue_counts + (
            "oldest_pending_age_seconds", "oldest_live_pending_age_seconds")
        if (any(queue_start.get(key) != first_queue.get(key) for key in endpoint_keys)
                or any(queue_end.get(key) != last_queue.get(key) for key in endpoint_keys)):
            failures.append("initial_delivery_queue_endpoints_mismatch")
        expected_source_delta = last_queue["live_source_count"] - first_queue["live_source_count"]
        expected_ack_delta = (last_queue["live_application_ack_count"]
            - first_queue["live_application_ack_count"])
        expected_backlog_growth = last_queue["live_inflight_count"] - first_queue["live_inflight_count"]
        if (source_delta != expected_source_delta or ack_delta != expected_ack_delta
                or backlog_growth != expected_backlog_growth
                or readiness.get("initial_live_inflight") != first_queue["live_inflight_count"]
                or readiness.get("final_live_inflight") != last_queue["live_inflight_count"]):
            failures.append("initial_delivery_backlog_bound_or_flow_balance_invalid")
        elapsed_span = elapsed_values[-1] - elapsed_values[0]
        if elapsed_span > 0 and (
                not _number_is(readiness.get("source_rate_per_second"),
                    round(expected_source_delta / elapsed_span, 3))
                or not _number_is(readiness.get("application_ack_rate_per_second"),
                    round(expected_ack_delta / elapsed_span, 3))):
            failures.append("initial_delivery_progress_summary_mismatch")
    delay_probe = readiness.get("delay_probe")
    if (isinstance(delay_probe, dict) and delay_probe.get("enabled") is True
            and delay_probe.get("passed") is not True):
        failures.append("initial_drain_delay_probe_failed")
    return list(dict.fromkeys(failures))


def _phase252_cohort_reconciliation_failures(report: dict[str, Any]) -> list[str]:
    """Independently validate every closed phase cohort without requiring a global-zero queue."""
    evidence = report.get("phase_cohort_reconciliation")
    if not isinstance(evidence, dict):
        return ["phase_cohort_reconciliation_missing"]

    failures: list[str] = []
    observed_fingerprints: dict[str, str] = {}
    observed_counts: dict[str, int] = {}
    required_total_fields = (
        "generated_count", "attempted_count", "gateway_application_ack_count",
        "gateway_acknowledged_count", "persisted_telemetry_count", "receipt_count",
    )
    for phase, require_source_read in PHASE252_COHORTS.items():
        item = evidence.get(phase)
        if not isinstance(item, dict):
            failures.append(f"phase_cohort_{phase}_missing")
            continue
        prefix = f"phase_cohort_{phase}"
        fingerprint = item.get("cohort_id_set_sha256")
        if (not isinstance(fingerprint, str) or len(fingerprint) != 64
                or any(char not in "0123456789abcdef" for char in fingerprint)):
            failures.append(f"{prefix}_fingerprint_invalid")
        else:
            observed_fingerprints[phase] = fingerprint
        if item.get("require_source_read") is not require_source_read:
            failures.append(f"{prefix}_source_read_requirement_invalid")
        if item.get("passed") is not True:
            failures.append(f"{prefix}_not_passed")

        cohort_count = item.get("cohort_count")
        counts = {key: item.get(key) for key in PHASE252_COHORT_COUNT_FIELDS}
        if (type(cohort_count) is not int or cohort_count <= 0
                or any(type(value) is not int or value < 0 for value in counts.values())):
            failures.append(f"{prefix}_counts_unavailable")
        else:
            observed_counts[phase] = cohort_count
            if any(counts[key] != cohort_count for key in required_total_fields):
                failures.append(f"{prefix}_id_reconciliation_mismatch")
            if (counts["source_read_count"] > cohort_count
                    or (require_source_read and counts["source_read_count"] != cohort_count)):
                failures.append(f"{prefix}_source_read_mismatch")
            if (counts["duplicate_telemetry_rows"] != 0
                    or counts["duplicate_receipt_rows"] != 0):
                failures.append(f"{prefix}_duplicate_rows_present")
            if counts["cohort_pending_count"] != 0 or counts["cohort_error_count"] != 0:
                failures.append(f"{prefix}_cohort_not_drained")

        elapsed = item.get("elapsed_seconds")
        deadline = item.get("deadline_seconds")
        def finite_number(value: Any) -> bool:
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                return False
            try:
                return math.isfinite(float(value))
            except (OverflowError, ValueError):
                return False

        valid_elapsed = finite_number(elapsed) and elapsed >= 0
        valid_deadline = finite_number(deadline) and deadline > 0
        if not valid_elapsed or not valid_deadline:
            failures.append(f"{prefix}_timing_unavailable")
        elif elapsed > deadline:
            failures.append(f"{prefix}_deadline_exceeded")

    if (len(observed_fingerprints) == len(PHASE252_COHORTS)
            and len(set(observed_fingerprints.values())) != len(PHASE252_COHORTS)):
        failures.append("phase_cohort_fingerprints_not_disjoint")

    seeded_historical = report.get("seeded_historical_count")
    if (type(seeded_historical) is not int or seeded_historical != 3500
            or observed_counts.get("historical_backlog") != seeded_historical):
        failures.append("phase_cohort_historical_count_mismatch")

    comparison = report.get("equivalent_steady_state_comparison")
    mqtt_comparison = comparison.get("mqtt") if isinstance(comparison, dict) else None
    http_comparison = comparison.get("http") if isinstance(comparison, dict) else None
    if (not isinstance(mqtt_comparison, dict)
            or type(mqtt_comparison.get("source_message_count")) is not int
            or mqtt_comparison.get("source_message_count") != observed_counts.get("mqtt_comparison")
            or type(mqtt_comparison.get("publish_message_count")) is not int
            or mqtt_comparison.get("publish_message_count") != observed_counts.get("mqtt_comparison")):
        failures.append("phase_cohort_mqtt_comparison_count_mismatch")
    if (not isinstance(http_comparison, dict)
            or type(http_comparison.get("source_message_count")) is not int
            or http_comparison.get("source_message_count") != observed_counts.get("http_comparison")):
        failures.append("phase_cohort_http_comparison_count_mismatch")
    return list(dict.fromkeys(failures))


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
    failures.extend(_initial_delivery_readiness_failures(report))
    failures.extend(_phase252_cohort_reconciliation_failures(report))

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

    post_shutdown_queue = report.get("queue_after_graceful_shutdown")
    if not isinstance(post_shutdown_queue, dict):
        failures.append("post_shutdown_queue_measurements_missing")
    else:
        for key in PHASE252_QUEUE_KEYS:
            value = post_shutdown_queue.get(key)
            if type(value) is not int or value < 0:
                failures.append(f"post_shutdown_queue_category_not_measured:{key}")
            elif value != 0:
                failures.append(f"post_shutdown_queue_not_empty:{key}")
            if isinstance(queue, dict) and type(queue.get(key)) is int and value != queue[key]:
                failures.append(f"post_shutdown_queue_snapshot_mismatch:{key}")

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
