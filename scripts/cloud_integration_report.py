#!/usr/bin/env python3
"""Create allowlisted, credential-free JSON and Markdown summaries for the cloud workflow."""
from __future__ import annotations
import argparse, json, math, re, time
from pathlib import Path

from mqtt_acceptance import evaluate_mqtt_acceptance

BENCH_KEYS = (
    "run_id", "scope", "fixture_profile", "duration_seconds", "normal_window_duration_seconds",
    "normal_sampling_seconds", "virtual_machines", "normal_generated", "total_generated_including_burst",
    "accepted", "inserted", "duplicates", "duplicate_db_records", "duplicate_telemetry_records",
    "duplicate_receipt_records", "idempotent_duplicate_acks", "retry", "failed_attempt_count",
    "rejected", "http_errors", "unresolved_http_errors", "transport_exception_attempts",
    "transport_error_categories", "http_status_error_attempts", "retryable_server_error_count",
    "missing_ack_occurrences", "missing_ack_ids_count", "failure_categories", "normal_message_rate",
    "normal_acknowledged_rate", "capacity_burst_messages_per_second", "burst_generated_rate_per_second",
    "burst_elapsed_seconds", "normal", "burst", "api_ack_ms", "burst_api_ack_ms",
    "source_to_api_ack_ms", "burst_source_to_api_ack_ms", "server_persistence_ms", "burst_server_persistence_ms",
    "sql_statement_calls_per_batch", "burst_sql_statement_calls_per_batch", "database_pool_acquisition_ms",
    "burst_database_pool_acquisition_ms", "authentication_ms", "burst_authentication_ms",
    "transaction_execution_ms", "burst_transaction_execution_ms", "commit_ms", "burst_commit_ms",
    "batch_response_ms", "burst_batch_response_ms", "retry_scheduling_delay_ms",
    "normal_sample_delay_ms", "normal_sample_interval_ms", "normal_sample_delays_over_100ms",
    "normal_sample_delays_over_1000ms", "missed_or_delayed_sample_count", "generated_ids_count",
    "attempted_ids_count", "acknowledged_ids_count", "persisted_telemetry_ids_count",
    "persisted_receipt_ids_count", "persisted_but_ack_missing_ids_count",
    "acknowledged_but_not_persisted_ids_count", "unsent_ids_count", "confirmed_missing_ids_count",
    "unknown_unverified_ids_count", "database_reconciliation_available",
    "database_reconciliation_error_category", "message_id_integrity", "cleanup_succeeded",
    "cleanup_error_category", "run_error", "batches_submitted", "batches_successfully_acknowledged",
    "gateway_sqlite_queue", "history_backlog_test", "browser_render_latency", "note",
    "burst_batches_submitted", "burst_batch_size", "burst_workers", "normal_delivery_window_seconds",
    "normal_queue_capacity_batches", "normal_queue_peak_batches", "normal_queue_depth_at_window_end",
    "normal_ending_queue_batches", "normal_in_flight_at_window_end", "normal_producer_backpressure_ticks",
    "normal_queue_full_events", "normal_unattempted_batch_count", "normal_final_drain_seconds",
    "normal_drain_deadline_exceeded", "server_transactions_settled", "server_settlement_available",
    "server_settlement_error_category", "server_settlement_wait_ms", "server_requests_started",
    "server_requests_completed", "server_requests_active", "server_failure_categories",
    "server_failure_diagnostics", "diagnostic_only", "diagnostic_profile", "diagnostic_passed",
)
BENCH_SUMMARY_KEYS = ("count", "p50", "p95", "p99", "max")
LANE_KEYS = ("generated", "attempted", "acknowledged", "inserted_acknowledgements",
    "idempotent_duplicate_acks", "rejected", "unresolved_http_errors", "retry_count",
    "failed_attempt_count", "throughput_generated_per_second", "throughput_acknowledged_per_second",
    "api_ack_ms", "request_response_ms", "batch_completion_ms", "retry_scheduling_delay_ms", "database_metrics",
    "queue_wait_ms", "generation_schedule_delay_ms", "source_to_api_ack_ms", "server_failure_categories",
    "server_failure_diagnostics", "database_query_counts",
    "generation_window_seconds", "delivery_window_seconds", "queue_capacity_batches", "queue_peak_batches",
    "queue_depth_at_window_end", "queue_ending_batches", "in_flight_at_window_end",
    "producer_backpressure_ticks", "queue_full_events", "unattempted_batch_count", "final_drain_seconds",
    "drain_deadline_exceeded")
DB_METRIC_KEYS = ("sql_statements_per_batch", "authentication_sql_statements", "ingestion_sql_statements",
    "server_persistence_ms", "database_execute_ms", "database_transaction_ms",
    "database_pool_acquisition_ms", "authentication_ms",
    "transaction_execution_ms", "commit_ms", "advisory_lock_wait_ms", "advisory_lock_query_ms",
    "advisory_lock_round_trip_ms", "snapshot_lock_wait_ms")
SAFE_EXCEPTION_NAMES = {"ReadError", "ReadTimeout", "WriteError", "WriteTimeout", "ConnectError",
    "ConnectTimeout", "PoolTimeout", "RemoteProtocolError", "ProtocolError", "TimeoutException",
    "IntegrityError", "OperationalError", "ProgrammingError", "DatabaseError", "HTTPStatusError",
    "InterfaceError", "ConnectionError", "ConnectionResetError", "ConnectionAbortedError",
    "ConnectionRefusedError", "BrokenPipeError", "OSError", "SSLError", "EOFError", "Other",
    "ValueError", "RuntimeError", "ReadError", "TooManyConnections", "worker_result_missing", "worker_exception",
    "missing_ack", "application_rejected", "server_settlement_timeout", "settlement_endpoint_unavailable",
    "server_transactions_unsettled", "client_responses_complete"}
AUTH_KEYS = ("test", "project_ref", "duration_seconds", "login", "tenant_isolation", "http_statuses", "passed", "failure")
BROWSER_KEYS = ("test", "project_ref", "duration_seconds", "stage", "error_category", "browser_started", "auth_form_rendered", "login_succeeded", "dashboard_rendered", "passed", "secrets_written")
SHUTDOWN_STAGE_KEYS = (
    "signal_received", "collector_stopped", "drain_started", "drain_finished",
    "sender_workers_stopped", "heartbeat_stopped", "opcua_disconnected", "http_client_closed",
    "sqlite_closed", "main_coroutine_finished", "asyncio_run_shutdown_started",
    "default_executor_shutdown", "process_exited",
)
GATEWAY_BACKLOG_NUMERIC_KEYS = (
    "duration_seconds", "historical_source_count", "live_source_count", "total_source_ids",
    "independent_live_manifest_count", "source_manifest_witness_mismatch_count",
    "historical_acknowledged", "live_acknowledged", "missing_ids", "unknown_ids", "unsent_ids",
    "unresolved_ids", "ending_queue_count", "peak_history_queue_depth", "peak_live_queue_depth",
    "live_origin_peak_pending_count", "live_origin_oldest_pending_age_seconds_max",
    "gateway_active_duration_seconds", "live_generation_window_seconds",
    "historical_ack_throughput_per_second", "live_ack_throughput_per_second",
    "live_source_to_ack_p50_ms", "live_source_to_ack_p95_ms", "sampling_delay_p95_ms",
    "source_sampling_gap_count", "ack_delivery_gap_count", "db_arrival_gap_count",
    "latest_snapshot_update_gap_count", "latest_snapshot_age_ms", "clock_or_stamp_anomaly_count",
    "clock_uncertainty_ms", "demoted_message_count", "live_ack_over_10s_count",
    "server_receive_timestamp_count",
)
GATEWAY_BACKLOG_BOOL_KEYS = ("passed", "server_settlement", "real_supabase_execution", "supavisor_behavior_verified")
GATEWAY_BACKLOG_STR_KEYS = ("test", "profile", "status", "failure_category", "timing_coverage_notes")


RECOVERY_FAILURE_CATEGORIES = {
    "cloud_execution_disabled", "project_scope_mismatch", "opcua_authorization_missing_or_disabled",
    "offline_recovery_profile_missing_or_disabled", "required_credential_unavailable",
    "preparation_configuration_invalid",
    "connection_budget_mismatch", "preflight_or_environment_blocked", "recovery_acceptance_conditions_failed",
    "server_settlement_unconfirmed", "abrupt_scenario_no_committed_inflight_row",
    "manifest_changed_while_gateway_stopped", "restart_database_or_config_identity_changed",
    "lost_ack_fault_not_observed", "lost_ack_server_commit_status_not_success",
    "scoped_cleanup_failed", "cleanup_inventory_not_reconciled", "workload_failed",
    "local_regression_failed", "local_regression_cancelled", "local_regression_skipped",
    "main_branch_only", "cloud_environment_disabled", "preflight_blocked",
    "RuntimeError", "TimeoutError", "OSError", "OperationalError", "InterfaceError",
}
UPSTREAM_JOB_RESULTS = {"success", "failure", "cancelled", "skipped", "unknown"}
RECOVERY_SCENARIOS = ("scenario_a", "scenario_b", "scenario_c")
RECOVERY_SCENARIO_NUMERIC = {
    "scenario_a": ("outage_seconds", "source_ids", "generated_ids", "acknowledged_ids",
        "offline_queue_initial", "offline_queue_peak", "offline_queue_growth", "retry_count",
        "expected_transport_failure_count", "unexpected_transport_failure_count", "drain_after_minimum_sampling_seconds"),
    "scenario_b": ("source_ids", "generated_ids", "acknowledged_count", "committed_inflight_at_kill",
        "recovered_lease_count", "gateway_downtime_seconds", "gateway_restart_startup_seconds",
        "lease_recovery_seconds", "restart_to_first_ack_seconds", "expected_transport_failure_count",
        "unexpected_transport_failure_count"),
    "scenario_c": ("source_ids", "generated_ids", "acknowledged_count", "retry_count",
        "committed_ack_lost_count", "lost_ack_ids_retained_before_retry", "same_ids_retried"),
}


def sanitize_gateway_offline_recovery(raw, requested=False):
    if not isinstance(raw, dict):
        return {"status": "report missing" if requested else "not selected",
                "profile_selected": bool(requested), "report_missing": bool(requested),
                "passed": False if requested else None, "workload_duration_seconds": None,
                "failure_category": "report_missing" if requested else None,
                "failed_conditions": ["recovery_report_missing"] if requested else [],
                "scenario_a": {"status": "blocked"}, "scenario_b": {"status": "blocked"},
                "scenario_c": {"status": "blocked"}, "durable_reconciliation": None,
                "cleanup_attempted": None, "cleanup_succeeded": None}
    status = raw.get("status")
    status = status if isinstance(status, str) and status in {"blocked", "failed", "passed", "running"} else "failed"
    failure = raw.get("failure_category")
    failure = failure if isinstance(failure, str) and failure in RECOVERY_FAILURE_CATEGORIES else (
        "other" if failure else None)
    allowed_conditions = RECOVERY_FAILURE_CATEGORIES | {"recovery_report_missing", "recovery_acceptance_conditions_failed"}
    conditions = raw.get("failed_conditions")
    conditions = [v for v in conditions if isinstance(v, str) and v in allowed_conditions] if isinstance(conditions, list) else []
    scenarios = {}
    for key in RECOVERY_SCENARIOS:
        value = raw.get(key) if isinstance(raw.get(key), dict) else {}
        item_status = value.get("status")
        item_failure = value.get("failure_category")
        scenarios[key] = {"status": item_status if isinstance(item_status, str) and item_status in {"blocked", "failed", "passed", "running"} else "blocked",
            "failure_category": item_failure if isinstance(item_failure, str) and item_failure in RECOVERY_FAILURE_CATEGORIES else None,
            **{metric: _safe_number(value.get(metric)) for metric in RECOVERY_SCENARIO_NUMERIC[key]},
            **{flag: value.get(flag) if isinstance(value.get(flag), bool) else None for flag in (
                "queue_empty", "sqlite_integrity_ok", "same_sqlite_and_config_reused", "retry_ids_match")}}
    reconciliation_keys = ("independent_source_read_count", "durable_generated_count", "acknowledged_count",
        "persisted_telemetry_count", "persisted_receipt_count", "missing_telemetry_ids",
        "missing_receipt_ids", "unknown_persisted_ids", "duplicate_telemetry_rows",
        "source_manifest_witness_mismatch_count", "read_to_enqueue_gap_count")
    reconciliation = {key: _safe_number(raw.get(key)) for key in reconciliation_keys}
    known_counts = [reconciliation[k] for k in ("durable_generated_count", "acknowledged_count",
        "persisted_telemetry_count", "persisted_receipt_count")]
    workload_started = raw.get("workload_started") is True
    reconciliation["matched"] = ((all(isinstance(n, (int, float)) for n in known_counts)
        and len(set(known_counts)) == 1 and reconciliation.get("missing_telemetry_ids") == 0
        and reconciliation.get("missing_receipt_ids") == 0 and reconciliation.get("duplicate_telemetry_rows") == 0)
        if workload_started else None)
    duration = _safe_number(raw.get("workload_duration_seconds"))
    if not workload_started:
        duration = None
    return {"status": status, "profile_selected": bool(requested), "report_missing": False,
        "passed": raw.get("passed") is True and status == "passed",
        "workload_started": workload_started,
        "workload_duration_seconds": duration, "failure_category": failure,
        "upstream_local_regression_result": (raw.get("upstream_local_regression_result")
            if raw.get("upstream_local_regression_result") in UPSTREAM_JOB_RESULTS else None),
        "cloud_workload_started": (raw.get("cloud_workload_started")
            if isinstance(raw.get("cloud_workload_started"), bool) else None),
        "failed_conditions": conditions, "scenario_a": scenarios["scenario_a"],
        "scenario_b": scenarios["scenario_b"], "scenario_c": scenarios["scenario_c"],
        "durable_reconciliation": reconciliation,
        "queue_empty": raw.get("queue_empty") if isinstance(raw.get("queue_empty"), bool) else None,
        "sqlite_integrity": ({k: v if v == "ok" else None for k, v in raw.get("sqlite_integrity", {}).items()}
            if isinstance(raw.get("sqlite_integrity"), dict) else None),
        "cleanup_attempted": raw.get("cleanup_attempted") if isinstance(raw.get("cleanup_attempted"), bool) else None,
        "cleanup_succeeded": raw.get("cleanup_succeeded") if isinstance(raw.get("cleanup_succeeded"), bool) else None}


def sanitize_gateway_backlog(raw):
    if not isinstance(raw, dict):
        return {}
    clean = {key: _safe_number(raw.get(key)) for key in GATEWAY_BACKLOG_NUMERIC_KEYS}
    clean.update({key: raw.get(key) is True if key in raw else None for key in GATEWAY_BACKLOG_BOOL_KEYS})
    allowed = {"gateway_historical_backlog_with_live_opcua", "phase232_gateway_backlog",
               "passed", "failed", "blocked", "running", "delivering", "reconciled",
               "settlement_unconfirmed", "preflight_scope_blocked", "gateway_backlog_feature_gate_blocked",
               "cloud_credentials_missing", "initial_queue_validation_failed", "server_settlement_unconfirmed",
               "scoped_cleanup_failed", "acceptance_conditions_failed", "workload_failed", "RuntimeError",
               "TimeoutError", "OSError", "OperationalError", "InterfaceError", "HTTPStatusError",
               "Latest snapshot source-data ages are measured; snapshot-update gaps, API auth/pool/transaction stage timing, and cross-host clock uncertainty are unmeasured.",
               "Gateway stages use monotonic clocks; FastAPI reports per-batch auth/pool/transaction/commit durations and server-receive UTC. Latest-snapshot update gaps/ages are inferred from persisted source timestamps and DB arrival times; cross-host clock uncertainty remains unmeasured. API durations are batch-level mapped to each message.",
               "not measured"}
    for key in GATEWAY_BACKLOG_STR_KEYS:
        value = raw.get(key)
        clean[key] = value if isinstance(value, str) and value in allowed else None
    raw_ages = raw.get("per_machine_latest_state_gaps")
    clean["per_machine_latest_state_gaps"] = {
        f"machine_{i}": {
            "latest_snapshot_age_ms": _safe_number(raw_ages[f"machine_{i}"].get("latest_snapshot_age_ms")),
            "source_sampling_gap_count": _safe_number(raw_ages[f"machine_{i}"].get("source_sampling_gap_count")),
            "snapshot_update_gap_count": _safe_number(raw_ages[f"machine_{i}"].get("snapshot_update_gap_count")),
        }
        for i in range(1, 4) if isinstance(raw_ages, dict)
        and isinstance(raw_ages.get(f"machine_{i}"), dict)
    } if isinstance(raw_ages, dict) else None
    delays = raw.get("live_delivery_delays")
    allowed_delay_keys = {"over_5s", "over_10s", "over_30s", "over_60s"}
    clean["live_delivery_delays"] = ({key: _safe_number(delays.get(key)) for key in allowed_delay_keys}
                                      if isinstance(delays, dict) else None)
    lane_fields = ("live", "history", "superseded", "window_expired")
    for name in ("lane_transition_message_count_by_reason", "initial_lane_assignment_count", "delivery_claimed_by_lane"):
        raw_counts = raw.get(name)
        clean[name] = ({key: _safe_number(raw_counts.get(key)) for key in lane_fields if key in raw_counts}
                       if isinstance(raw_counts, dict) else None)
    gateway_stages = ("source_sample_to_gateway_receive_ms", "gateway_receive_to_enqueue_ms", "source_to_enqueue_ms",
        "enqueue_to_first_claim_ms", "claim_to_request_ms", "request_round_trip_ms",
        "response_to_valid_ack_ms", "response_to_ack_commit_ms", "gateway_source_read_to_ack_ms",
        "source_sample_to_ack_ms")
    api_stages = ("api_authentication_ms", "api_pool_acquisition_ms", "api_transaction_execution_ms",
        "api_commit_ms", "api_advisory_lock_wait_ms", "api_snapshot_lock_wait_ms",
        "api_persistence_ms", "api_request_total_ms")
    summary_fields = ("count", "p50", "p95", "p99", "max")
    for name, allowed_stages in (("gateway_stage_durations_ms", gateway_stages),
                                 ("api_reported_stage_durations_ms", api_stages)):
        raw_stages = raw.get(name)
        clean[name] = {stage: {stat: _safe_number(raw_stages[stage].get(stat)) for stat in summary_fields}
                       for stage in allowed_stages if isinstance(raw_stages, dict)
                       and isinstance(raw_stages.get(stage), dict)} if isinstance(raw_stages, dict) else None
    return clean


E2E_KEYS = ("test", "project_ref", "duration_seconds", "simulator_started", "gateway_started",
    "fastapi_ready", "gateway_process_exit_zero", "gateway_exit_code", "shutdown_reason",
    "shutdown_duration_seconds", "queue_drain_duration_seconds", "shutdown_parent_budget_seconds",
    "shutdown_stages", "shutdown_failure_stage", "opcua_disconnect_fallback", "total_generated_messages",
    "unique_telemetry_ids", "unique_receipt_ids", "acknowledged_messages", "pending_messages",
    "in_flight_messages", "in_flight_messages_at_shutdown", "retry_count", "duplicate_count", "duplicate_enqueue_count",
    "lost_unaccounted_messages", "telemetry_count", "receipt_count", "machine_count",
    "source_opcua_only", "message_id_integrity", "gateway_sqlite_queue_start", "gateway_sqlite_queue_end",
    "gateway_sqlite_error_queue_end", "gateway_sqlite_blocked_end", "opcua_to_db_persist_ms_p50",
    "opcua_to_db_persist_ms_p95", "cleanup_attempted", "cleanup_succeeded", "e2e_passed",
    "failed_conditions", "passed", "failure")


def _safe_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if isinstance(value, int) or math.isfinite(value) else None


def _dict_or_empty(value):
    return value if isinstance(value, dict) else {}


def _nonnegative_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def sanitize_metric_summary(raw):
    raw = raw if isinstance(raw, dict) else {}
    return {key: _safe_number(raw.get(key)) for key in BENCH_SUMMARY_KEYS}


def sanitize_category_counts(raw, status_codes=False):
    raw = raw if isinstance(raw, dict) else {}
    clean = {}
    for name, value in raw.items():
        if status_codes and str(name).isdigit() and len(str(name)) == 3:
            key = str(name)
        elif str(name) in SAFE_EXCEPTION_NAMES or str(name) in {
                "database_retry", "idempotency_conflict", "identity_mismatch", "source_not_allowed",
                "invalid_payload", "validation_rejected", "http_400", "http_401", "http_403",
                "http_404", "http_408", "http_409", "http_413", "http_425", "http_429",
                "http_422", "http_500", "http_502", "http_503", "http_504", "http_505",
                "deadlock", "serialization_failure", "lock_timeout", "integrity_violation",
                "connection_failure", "postgres_connection_limit", "database_authentication_failure", "database_operational_error",
                "statement_timeout", "unexpected_application_error", "pool_timeout", "database_timeout", "settlement_endpoint_unavailable",
                "server_settlement_timeout", "server_transactions_unsettled", "client_responses_complete"}:
            key = str(name)
        else:
            key = "other"
        count = _safe_number(value)
        if count is not None:
            clean[key] = clean.get(key, 0) + count
    return clean


def sanitize_server_failure_diagnostics(raw):
    raw = raw if isinstance(raw, list) else []
    allowed_categories = {"deadlock", "serialization_failure", "lock_timeout", "integrity_violation",
        "connection_failure", "postgres_connection_limit", "database_authentication_failure", "database_operational_error",
        "statement_timeout", "unexpected_application_error", "pool_timeout",
        "database_timeout", "database_retry", "idempotency_conflict", "identity_mismatch",
        "source_not_allowed", "invalid_payload", "validation_rejected"}
    allowed_stages = {"gateway_authorization", "auth_pool_checkout", "auth_connection_open", "auth_pre_ping",
        "auth_query", "auth_transaction_rollback", "auth_connection_return", "pool_connect", "pool_checkout",
        "pool_checkin", "pool_invalidate", "scope_validation", "machine_lookup",
        "receipt_lookup", "advisory_lock", "snapshot_lock", "telemetry_insert", "receipt_insert",
        "snapshot_upsert", "transaction_commit", "post_commit_fanout", "batch_persistence"}
    counts = {}
    for item in raw:
        if not isinstance(item, dict):
            continue
        category = item.get("error_category")
        category = category if isinstance(category, str) and category in allowed_categories else "other"
        stage = item.get("failure_stage")
        stage = stage if isinstance(stage, str) and stage in allowed_stages else None
        state = item.get("sqlstate")
        state = state.upper() if isinstance(state, str) and re.fullmatch(r"[0-9A-Za-z]{5}", state) else None
        classes = {"OperationalError", "InterfaceError", "DatabaseError", "IntegrityError", "ProgrammingError",
            "PoolTimeout", "TimeoutError", "ConnectionError", "ConnectionResetError", "ConnectionAbortedError",
            "ConnectionRefusedError", "BrokenPipeError", "OSError", "SSLError", "EOFError",
            "SerializationFailure", "DeadlockDetected", "LockNotAvailable", "TooManyConnections", "Other"}
        subtypes = {"connection_refused", "connection_timeout", "connection_reset", "connection_aborted",
            "server_closed_connection", "dns_resolution_failure", "tls_certificate_failure", "tls_handshake_failure",
            "tls_transport_failure", "pool_checkout_timeout", "postgres_connection_limit",
            "postgres_authentication_rejected", "postgres_connection_sqlstate", "stale_connection_detected", "stale_connection_recovered",
            "connection_error_unclassified", "database_operational_error", "database_interface_error", "other_database_error"}
        exception_class = item.get("exception_class")
        exception_class = exception_class if exception_class in classes else None
        driver_class = item.get("driver_exception_class")
        driver_class = driver_class if driver_class in classes else None
        subtype = item.get("failure_subtype")
        subtype = subtype if subtype in subtypes else None
        invalidated = item.get("connection_invalidated") is True
        retryable = item.get("retryable") if isinstance(item.get("retryable"), bool) else None
        key = (category, stage, state, exception_class, driver_class, subtype, invalidated, retryable)
        count = _safe_number(item.get("count", 1))
        if count is not None:
            counts[key] = counts.get(key, 0) + count
    return [{"error_category": category, "failure_stage": stage, "sqlstate": state,
        "exception_class": exception_class, "driver_exception_class": driver_class,
        "failure_subtype": subtype, "connection_invalidated": invalidated, "retryable": retryable,
        "count": count}
        for (category, stage, state, exception_class, driver_class, subtype, invalidated, retryable), count
        in sorted(counts.items(), key=lambda row: tuple(str(v or "") for v in row[0]))]


def sanitize_retry_delays(raw):
    raw = raw if isinstance(raw, dict) else {}
    return {"total": _safe_number(raw.get("total")),
            "per_batch": sanitize_metric_summary(raw.get("per_batch"))}


def sanitize_lane(raw):
    raw = raw if isinstance(raw, dict) else {}
    nested = {"api_ack_ms", "request_response_ms", "batch_completion_ms", "retry_scheduling_delay_ms",
        "database_metrics", "queue_wait_ms", "generation_schedule_delay_ms", "source_to_api_ack_ms",
        "server_failure_categories", "server_failure_diagnostics", "database_query_counts", "drain_deadline_exceeded"}
    lane = {key: _safe_number(raw.get(key)) for key in LANE_KEYS if key not in nested}
    lane["drain_deadline_exceeded"] = raw.get("drain_deadline_exceeded") is True
    lane.update({"api_ack_ms": sanitize_metric_summary(raw.get("api_ack_ms")),
        "request_response_ms": sanitize_metric_summary(raw.get("request_response_ms")),
        "batch_completion_ms": sanitize_metric_summary(raw.get("batch_completion_ms")),
        "retry_scheduling_delay_ms": sanitize_retry_delays(raw.get("retry_scheduling_delay_ms")),
        "queue_wait_ms": sanitize_metric_summary(raw.get("queue_wait_ms")),
        "generation_schedule_delay_ms": sanitize_metric_summary(raw.get("generation_schedule_delay_ms")),
        "source_to_api_ack_ms": sanitize_metric_summary(raw.get("source_to_api_ack_ms")),
        "server_failure_categories": sanitize_category_counts(raw.get("server_failure_categories")),
        "server_failure_diagnostics": sanitize_server_failure_diagnostics(raw.get("server_failure_diagnostics")),
        "database_query_counts":{key:_safe_number(value) for key,value in
            (raw.get("database_query_counts") if isinstance(raw.get("database_query_counts"),dict) else {}).items()
            if key in {"all_sql_statements", "authentication_sql_statements", "ingestion_sql_statements"}}})
    raw_db = raw.get("database_metrics") if isinstance(raw.get("database_metrics"), dict) else {}
    lane["database_metrics"] = {key: sanitize_metric_summary(raw_db.get(key)) for key in DB_METRIC_KEYS}
    return lane


def sanitize_benchmark(raw):
    if not isinstance(raw, dict):
        return {}
    nested_keys = {"normal", "burst", "api_ack_ms", "burst_api_ack_ms", "source_to_api_ack_ms",
        "server_persistence_ms", "burst_server_persistence_ms", "sql_statement_calls_per_batch",
        "burst_sql_statement_calls_per_batch", "database_pool_acquisition_ms",
        "burst_database_pool_acquisition_ms", "authentication_ms", "burst_authentication_ms",
        "transaction_execution_ms", "burst_transaction_execution_ms", "commit_ms", "burst_commit_ms",
        "batch_response_ms", "burst_batch_response_ms", "retry_scheduling_delay_ms",
        "normal_sample_delay_ms", "normal_sample_interval_ms", "transport_error_categories",
        "server_failure_categories", "server_failure_diagnostics",
        "http_status_error_attempts", "failure_categories", "database_reconciliation_error_category",
        "cleanup_error_category", "run_error", "gateway_sqlite_queue", "note",
        "history_backlog_test", "browser_render_latency"}
    count_keys = {"duration_seconds", "normal_window_duration_seconds", "normal_sampling_seconds",
        "virtual_machines", "normal_generated", "total_generated_including_burst", "accepted", "inserted",
        "duplicates", "duplicate_db_records", "duplicate_telemetry_records", "duplicate_receipt_records",
        "idempotent_duplicate_acks", "retry", "failed_attempt_count", "rejected", "http_errors",
        "unresolved_http_errors", "transport_exception_attempts", "retryable_server_error_count",
        "missing_ack_occurrences", "missing_ack_ids_count", "normal_message_rate", "normal_acknowledged_rate",
        "capacity_burst_messages_per_second", "burst_generated_rate_per_second", "burst_elapsed_seconds",
        "normal_sample_delays_over_100ms", "normal_sample_delays_over_1000ms",
        "missed_or_delayed_sample_count", "generated_ids_count", "attempted_ids_count",
        "acknowledged_ids_count", "persisted_telemetry_ids_count", "persisted_receipt_ids_count",
        "persisted_but_ack_missing_ids_count", "acknowledged_but_not_persisted_ids_count", "unsent_ids_count",
        "confirmed_missing_ids_count", "unknown_unverified_ids_count", "batches_submitted",
        "batches_successfully_acknowledged", "burst_batches_submitted", "burst_batch_size", "burst_workers",
        "normal_queue_capacity_batches", "normal_queue_peak_batches", "normal_queue_depth_at_window_end",
        "normal_ending_queue_batches", "normal_in_flight_at_window_end", "normal_producer_backpressure_ticks",
        "normal_queue_full_events", "normal_unattempted_batch_count", "server_settlement_wait_ms",
        "server_requests_started", "server_requests_completed", "server_requests_active",
        "normal_delivery_window_seconds", "normal_final_drain_seconds"}
    bool_keys = {"database_reconciliation_available", "message_id_integrity", "cleanup_succeeded",
        "normal_drain_deadline_exceeded", "server_transactions_settled", "server_settlement_available",
        "diagnostic_only", "diagnostic_passed"}
    clean = {}
    for key in BENCH_KEYS:
        if key not in raw or key in nested_keys:
            continue
        if key in count_keys:
            clean[key] = _safe_number(raw[key])
        elif key in bool_keys:
            clean[key] = raw[key] if isinstance(raw[key], bool) else None
        elif key == "run_id":
            run_id = raw[key]
            clean[key] = run_id if isinstance(run_id, str) and len(run_id) == 12 and all(
                character in "0123456789abcdef" for character in run_id.lower()) else None
        elif key == "fixture_profile":
            clean[key] = raw[key] if isinstance(raw[key], str) and raw[key] in {"phase22", "phase231_ci"} else None
        elif key == "diagnostic_profile":
            clean[key] = raw[key] if raw[key] == "http_burst_600_12x50_workers6" else None
        elif key == "scope":
            clean[key] = "fixed synthetic test fixture only"
    if "normal" in raw: clean["normal"] = sanitize_lane(raw.get("normal"))
    if "burst" in raw: clean["burst"] = sanitize_lane(raw.get("burst"))
    for key in ("api_ack_ms", "burst_api_ack_ms", "source_to_api_ack_ms", "server_persistence_ms",
                "burst_server_persistence_ms", "sql_statement_calls_per_batch",
                "burst_sql_statement_calls_per_batch", "database_pool_acquisition_ms",
                "burst_database_pool_acquisition_ms", "authentication_ms", "burst_authentication_ms",
                "burst_source_to_api_ack_ms",
                "transaction_execution_ms", "burst_transaction_execution_ms", "commit_ms",
                "burst_commit_ms", "batch_response_ms", "burst_batch_response_ms",
                "normal_sample_delay_ms", "normal_sample_interval_ms"):
        if key in raw: clean[key] = sanitize_metric_summary(raw.get(key))
    if "retry_scheduling_delay_ms" in raw:
        clean["retry_scheduling_delay_ms"] = sanitize_retry_delays(raw.get("retry_scheduling_delay_ms"))
    if "transport_error_categories" in raw:
        clean["transport_error_categories"] = sanitize_category_counts(raw.get("transport_error_categories"))
    if "server_failure_categories" in raw:
        clean["server_failure_categories"] = sanitize_category_counts(raw.get("server_failure_categories"))
    if "server_failure_diagnostics" in raw:
        clean["server_failure_diagnostics"] = sanitize_server_failure_diagnostics(raw.get("server_failure_diagnostics"))
    if "http_status_error_attempts" in raw:
        clean["http_status_error_attempts"] = sanitize_category_counts(raw.get("http_status_error_attempts"), True)
    if "failure_categories" in raw:
        clean["failure_categories"] = sanitize_category_counts(raw.get("failure_categories"))
    if "gateway_sqlite_queue" in raw:
        queue = raw.get("gateway_sqlite_queue") if isinstance(raw.get("gateway_sqlite_queue"), dict) else {}
        clean["gateway_sqlite_queue"] = {"before": _safe_number(queue.get("before")),
            "after": _safe_number(queue.get("after")), "touched": queue.get("touched") is True}
    for key in ("database_reconciliation_error_category", "cleanup_error_category", "run_error",
                "server_settlement_error_category"):
        if key in raw:
            value = raw.get(key)
            clean[key] = value if isinstance(value, str) and value in SAFE_EXCEPTION_NAMES else ("other" if value else None)
    return clean


def sanitize_shutdown_stages(raw):
    raw = raw if isinstance(raw, dict) else {}
    stages = {}
    for name in SHUTDOWN_STAGE_KEYS:
        value = raw.get(name, {})
        value = value if isinstance(value, dict) else {}
        item = {"completed": value.get("completed") is True}
        for key in ("elapsed_seconds", "duration_seconds"):
            number = value.get(key)
            item[key] = number if isinstance(number, (int, float)) and not isinstance(number, bool) else None
        stages[name] = item
    return stages


API_POOL_NUMBER_KEYS = {
    "configured_pool_size", "configured_max_overflow", "configured_pool_timeout_seconds",
    "configured_connect_timeout_seconds", "pool_capacity", "active_checked_out_connections",
    "pool_size", "pool_checked_out", "pool_overflow", "peak_checked_out_connections", "peak_overflow",
    "new_connection_count", "connection_attempt_count", "invalidated_connection_count",
    "failed_connection_count", "checkout_count", "checkin_count", "physical_close_count", "event_dropped_count",
    "connection_identity_checks", "protocol_pid_matches_server_count",
    "application_name_matches_expected_count", "supavisor_prefixed_application_name_count",
}
API_TIMINGS = {"checkout_wait_ms", "connection_establishment_ms", "auth_query_ms", "auth_rollback_ms", "auth_return_ms"}
API_STAGES = {"gateway_authorization", "auth_pool_checkout", "auth_connection_open", "auth_pre_ping",
    "auth_query", "auth_transaction_rollback", "auth_connection_return", "pool_connect", "pool_checkout",
    "pool_checkin", "pool_invalidate", "scope_validation", "machine_lookup", "receipt_lookup",
    "advisory_lock", "snapshot_lock", "telemetry_insert", "receipt_insert", "snapshot_upsert",
    "transaction_commit", "batch_persistence", "post_commit_fanout"}


def _summary_values(values):
    ordered = sorted(values)
    if not ordered:
        return sanitize_metric_summary({})
    def pick(fraction):
        return round(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * fraction))], 3)
    return {"count": len(ordered), "p50": pick(.50), "p95": pick(.95), "p99": pick(.99), "max": round(ordered[-1], 3)}


def sanitize_api_database_diagnostics(path):
    """Read bounded JSONL from the API and retain only fixed operational fields."""
    source = Path(path) if path else None
    if source is None or not source.is_file():
        return {"available": False, "scope": "api_process_pool_only", "event_count": 0, "pool": {}, "stage_timings": {},
            "stage_failure_counts": {}, "authorization_outcomes": {}, "connection_failures": [],
            "invalidations": []}
    try:
        if source.stat().st_size > 256 * 1024:
            raw_lines = source.open("rb").read(256 * 1024).splitlines()[:1024]
            truncated = True
        else:
            raw_lines = source.read_bytes().splitlines()[:1024]
            truncated = False
    except OSError:
        return {"available": False, "scope": "api_process_pool_only", "event_count": 0, "pool": {}, "stage_timings": {},
            "stage_failure_counts": {}, "authorization_outcomes": {}, "connection_failures": [],
            "invalidations": []}
    pool = {}
    timings = {}
    failures = []
    invalidations = []
    outcomes = {}
    event_count = 0
    dropped_count = 0
    for line in raw_lines:
        try:
            event = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(event, dict):
            continue
        event_count += 1
        name = event.get("event")
        if name == "database_pool_summary":
            pool = {key: _safe_number(event.get(key)) for key in API_POOL_NUMBER_KEYS if key in event}
            process_label = event.get("process_label")
            pool["process_label"] = process_label if process_label in {"cloud_api", "cloud_preflight", "phase231_benchmark", "opcua_e2e", "other"} else "other"
            pool["connection_invalidated"] = event.get("connection_invalidated") is True
            for metric in API_TIMINGS:
                if metric in event:
                    pool[metric] = sanitize_metric_summary(event.get(metric))
            if isinstance(event.get("stage_timings"), dict):
                pool["stage_timings"] = {key: sanitize_metric_summary(value)
                    for key, value in event["stage_timings"].items() if key in API_TIMINGS}
            counts = event.get("stage_failure_counts") if isinstance(event.get("stage_failure_counts"), dict) else {}
            pool["stage_failure_counts"] = {key: _safe_number(value) for key, value in counts.items()
                if key in API_STAGES}
            timing_counts = event.get("stage_timing_counts") if isinstance(event.get("stage_timing_counts"), dict) else {}
            pool["stage_timing_counts"] = {key: _safe_number(value) for key, value in timing_counts.items()
                if key in API_STAGES}
            failures = sanitize_server_failure_diagnostics(event.get("connection_failures", []))
            dropped_count = int(_safe_number(event.get("event_dropped_count")) or 0)
            raw_auth = event.get("authorization_outcomes")
            if isinstance(raw_auth, dict):
                outcomes = {key: int(_safe_number(raw_auth.get(key)) or 0) for key in
                    ("authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token", "recovered", "failed", "other")}
                pool["authorization_outcomes"] = outcomes
        elif name == "database_connection_failure":
            failures.extend(sanitize_server_failure_diagnostics([event]))
        elif name in {"database_connection_invalidated", "database_connection_recovered"}:
            subtype = event.get("failure_subtype")
            subtype = subtype if subtype in {"connection_refused", "connection_timeout", "connection_reset",
                "connection_aborted", "server_closed_connection", "dns_resolution_failure", "tls_certificate_failure",
                "tls_handshake_failure", "tls_transport_failure", "pool_checkout_timeout", "postgres_connection_limit",
                "postgres_authentication_rejected", "postgres_connection_sqlstate", "stale_connection_detected", "stale_connection_recovered",
                "connection_error_unclassified", "database_operational_error", "database_interface_error",
                "other_database_error"} else "other_database_error"
            invalidations.append({"failure_stage": event.get("failure_stage") if event.get("failure_stage") in API_STAGES else None,
                "failure_subtype": subtype, "connection_invalidated": event.get("connection_invalidated") is True,
                "recovered": name == "database_connection_recovered"})
        elif name == "gateway_authorization":
            outcome = event.get("outcome")
            outcome = outcome if outcome in {"authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token"} else "other"
            outcomes[outcome] = outcomes.get(outcome, 0) + 1
        elif name in {"database_stage_timing", "database_connection_opened"}:
            stage = event.get("failure_stage")
            duration = _safe_number(event.get("duration_ms"))
            if stage in API_STAGES and duration is not None:
                timings.setdefault(stage, []).append(float(duration))
    summarized_timings = {stage: _summary_values(values) for stage, values in timings.items()}
    return {"available": True, "scope": "api_process_pool_only", "event_count": event_count,
        "truncated": bool(truncated or dropped_count > 0),
        "dropped_event_count": dropped_count, "pool": pool, "stage_timings": summarized_timings,
        "stage_failure_counts": pool.get("stage_failure_counts", {}),
        "authorization_outcomes": outcomes, "connection_failures": failures[:128],
        "invalidations": invalidations[:128]}


CONNECTION_BUDGET_NUMBERS = {
    "runtime_role_connection_limit", "configured_pool_size", "configured_max_overflow",
    "api_process_count", "api_pool_connection_budget", "other_runtime_pool_budget",
    "other_concurrent_runtime_connections", "reserved_connection_budget", "planned_connection_budget",
    "remaining_connection_budget", "configured_pool_timeout_seconds",
    "configured_connect_timeout_seconds", "observed_other_runtime_connections",
    "api_labeled_runtime_connections", "api_owned_runtime_connections",
    "api_connections_included_in_pool_budget", "unverified_api_label_connections",
    "additional_runtime_labeled_connections", "additional_runtime_owned_connections",
    "additional_connections_in_pool_budget", "unverified_additional_runtime_connections",
    "preflight_pool_wait_ms", "initial_external_session_count",
    "maximum_external_session_count_over_window", "initial_planned_connection_budget",
    "final_planned_connection_budget", "budget_observation_samples", "budget_observation_window_ms",
    "preflight_connection_checkouts", "preflight_physical_connections_created",
}


def sanitize_connection_budget(path):
    if not path or not Path(path).is_file():
        return {"available": False}
    try:
        if Path(path).stat().st_size > 16 * 1024:
            return {"available": False}
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {"available": False}
    if not isinstance(raw, dict):
        return {"available": False}
    clean = {"available": True, "role": "erp_cloud_ci_runtime"}
    for key in CONNECTION_BUDGET_NUMBERS:
        value = _safe_number(raw.get(key))
        if value is not None:
            clean[key] = value
    for key in ("within_role_limit", "preflight_connection_excluded_from_observed_count",
                "preflight_client_engine_disposed", "preflight_connection_reused",
                "budget_wait_resolved", "write_performed"):
        if isinstance(raw.get(key), bool):
            clean[key] = raw[key]
    session_counts = raw.get("runtime_sessions_by_process_label")
    safe_labels = {"cloud_api", "cloud_api_unverified", "opcua_e2e", "opcua_e2e_unverified",
        "cloud_preflight", "unlabelled", "other"}
    safe_states = {"active", "idle", "idle in transaction", "fastpath function call", "disabled", "other"}
    if isinstance(session_counts, dict):
        clean["runtime_sessions_by_process_label"] = {
            label: {state: int(value) for state, value in states.items()
                if state in safe_states and isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 100000}
            for label, states in session_counts.items() if label in safe_labels and isinstance(states, dict)
        }
    counts_over_window = raw.get("external_session_counts_over_window")
    if isinstance(counts_over_window, list) and len(counts_over_window) <= 5:
        clean["external_session_counts_over_window"] = [int(value) for value in counts_over_window
            if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 100000]
    age_buckets = raw.get("other_idle_session_age_buckets")
    safe_age_buckets = {"under_5_seconds", "5_to_30_seconds", "30_to_120_seconds",
        "120_seconds_or_more", "unknown"}
    if isinstance(age_buckets, dict):
        clean["other_idle_session_age_buckets"] = {key: int(value) for key, value in age_buckets.items()
            if key in safe_age_buckets and isinstance(value, int) and not isinstance(value, bool)
            and 0 <= value <= 100000}
    return clean


def _unavailable_soak_resource_report():
    summary = {"count": 0, "p50": None, "p95": None, "p99": None,
               "max": None, "end": None, "trend_per_hour": None}
    def process_metrics():
        metrics = {name: {"baseline": dict(summary), "warmup": dict(summary), "full_run": dict(summary)}
                  for name in ("rss_bytes", "vms_bytes", "thread_count", "fd_count")}
        metrics["cpu_percent"] = {"baseline": dict(summary), "warmup": dict(summary), "full_run": dict(summary)}
        return metrics
    return {"available": False, "availability_reason": "workload_not_started_or_metrics_unavailable",
        "gateway": {"availability": False, "sample_count": 0, **process_metrics()},
        "api": {"availability": False, "sample_count": 0, **process_metrics()},
        "queue": {"availability": {"backlog_growth_during_generation": False,
            "drain_growth_after_generation_end": False, "post_drain_growth": False},
            "backlog_growth_during_generation": None, "drain_growth_after_generation_end": None,
            "post_drain_growth": None},
        "sampling": {"availability": False, "sample_count": 0}}


def sanitize_resource_measurement_validation(raw):
    if not isinstance(raw, dict):
        return {"available": False, "failed_measurements": [], "measurements": {},
                "performance_criteria": {}}
    allowed_reasons = {"missing", "null", "not_boolean", "not_available", "boolean_not_numeric",
        "not_numeric", "non_finite", "not_positive", "negative", "not_integer", "not_ok",
        "wrong_machine_count", "sample_count_mismatch", "clock_anomaly_observed", "measurement_unavailable_or_invalid",
        "nonzero_growth", "invalid_value"}
    measurements = {}
    source = raw.get("measurements") if isinstance(raw.get("measurements"), dict) else {}
    for name, item in list(source.items())[:128]:
        if (not isinstance(name, str) or len(name) > 96
                or not all(char.isalnum() or char in "_." for char in name)
                or not isinstance(item, dict)):
            continue
        value = item.get("value")
        safe_value = value if isinstance(value, bool) else _safe_number(value)
        reason = item.get("reason")
        measurements[name] = {"valid": item.get("valid") is True, "value": safe_value,
            "reason": reason if isinstance(reason, str) and reason in allowed_reasons else
                (None if reason is None else "invalid_value")}
    failed = raw.get("failed_measurements") if isinstance(raw.get("failed_measurements"), list) else []
    failed_measurements = [name for name in failed if isinstance(name, str)
        and name in measurements and measurements[name]["valid"] is False][:128]
    raw_performance = raw.get("performance_criteria") if isinstance(raw.get("performance_criteria"), dict) else {}
    zero_growth = raw_performance.get("post_drain_growth_zero")
    performance = {}
    if isinstance(zero_growth, dict):
        value = zero_growth.get("value")
        reason = zero_growth.get("reason")
        performance["post_drain_growth_zero"] = {"passed": zero_growth.get("passed") is True,
            "value": value if isinstance(value, bool) else _safe_number(value),
            "reason": reason if isinstance(reason, str) and reason in allowed_reasons else
                (None if reason is None else "invalid_value")}
    return {"available": raw.get("available") is True,
        "failed_measurements": failed_measurements, "measurements": measurements,
        "performance_criteria": performance}


def sanitize_gateway_soak(raw, requested=False):
    if not isinstance(raw, dict):
        return {"status": "report missing" if requested else "not selected",
                "profile_selected": bool(requested), "passed": False if requested else None,
                "generation_measured_seconds": None, "failure_category": "report_missing" if requested else None,
                "failed_conditions": ["soak_report_missing"] if requested else [],
                "cleanup_succeeded": None, "resource_report": _unavailable_soak_resource_report(),
                "resource_report_available": False}
    strings = {"test", "profile", "status", "failure_category"}
    booleans = {"passed", "workload_started", "source_reads_continue_during_fault",
                "snapshot_ordering_verified", "secret_free", "resource_report_available",
                "gateway_process_terminated_by_harness"}
    numbers = {"generation_target_seconds", "generation_measured_seconds", "machine_count",
        "poll_interval_seconds", "drain_measured_seconds", "bounded_drain_seconds",
        "source_read_ids_count", "independent_manifest_ids_count", "durably_queued_ids_count", "generated_ids_count",
        "attempted_ids_count", "acknowledged_ids_count", "sqlite_deleted_ids_count", "persisted_telemetry_ids_count",
        "persisted_receipt_ids_count", "missing_ids_count", "unknown_ids_count", "duplicate_rows",
        "source_read_manifest_mismatch_count", "machine_snapshot_count", "generated_machine_latest_ids_count",
        "database_health_rows_count", "duration_seconds", "sqlite_bytes", "sqlite_wal_bytes",
        "missing_receipt_ids_count", "unknown_receipt_ids_count", "missing_attempted_ids_count",
        "unknown_attempted_ids_count", "missing_acknowledged_ids_count", "unknown_acknowledged_ids_count",
        "unresolved_queue_ids_count", "sampling_interval_seconds"}
    clean = {"profile_selected": bool(requested), "failed_conditions": []}
    safe_failures = {"cloud_soak_preflight_blocked", "unsupported_soak_profile",
        "protected_cloud_scope_blocked", "gateway_soak_feature_gate_blocked",
        "opcua_owner_authorization_missing", "cloud_credentials_missing",
        "connection_budget_profile_mismatch", "connection_budget_preflight_blocked", "server_settlement_unconfirmed",
        "source_manifest_enqueue_reconciliation_failed", "unexpected_transport_failure_observed",
        "healthy_recovery_window_not_observed_before_next_fault",
        "final_healthy_recovery_window_not_observed", "fault_window_exceeded_generation_boundary",
        "generation_window_short", "gateway_attempt_ack_id_reconciliation_failed",
        "database_telemetry_receipt_reconciliation_failed", "database_missing_or_unknown_ids",
        "durable_queue_id_settlement_mismatch", "strict_final_queue_categories_not_empty_or_unavailable",
        "sqlite_integrity_failed", "gateway_shutdown_not_graceful", "gateway_process_forced_termination",
        "polling_or_live_recovery_not_proven", "latest_snapshot_ordering_not_verified",
        "required_resource_measurement_unavailable", "post_drain_queue_growth_nonzero",
        "fault_measurement_not_observed",
        "minimum_generation_cardinality_not_met", "scoped_cleanup_failed",
        "preflight_or_environment_blocked", "main_branch_only", "cloud_environment_disabled",
        "local_regression_cancelled", "local_regression_skipped", "local_regression_failed",
        "approval_or_cloud_job_cancelled", "approval_or_cloud_job_failed_before_runner",
        "protected_cloud_job_skipped",
        "preflight_blocked", "RuntimeError", "TimeoutError", "OSError", "OperationalError",
        "InterfaceError", "other"}
    for key in strings:
        if not isinstance(raw.get(key), str): continue
        value = raw[key]
        if key == "profile": value = value if value in {"short", "long"} else "other"
        elif key == "status": value = value if value in {"passed", "failed", "blocked", "running"} else "other"
        elif key == "failure_category": value = value if value in safe_failures else "other"
        elif key == "test": value = "phase242_gateway_soak"
        if len(value) <= 128: clean[key] = value
    for key in booleans:
        if isinstance(raw.get(key), bool): clean[key] = raw[key]
    for key in numbers:
        value = _safe_number(raw.get(key))
        if value is not None: clean[key] = value
    failures = raw.get("failed_conditions")
    if isinstance(failures, list):
        clean["failed_conditions"] = [x if isinstance(x, str) and x in safe_failures else "other"
                                       for x in failures[:30]]
        if raw.get("status") == "passed" and len(failures) != len(clean["failed_conditions"]):
            clean["failed_conditions"].append("other")
    else:
        clean["failed_conditions"] = ["other"] if raw.get("status") == "passed" else []
    for key in ("cleanup_attempted", "cleanup_succeeded"):
        clean[key] = raw.get(key) if isinstance(raw.get(key), bool) else None
    queue = raw.get("final_queue")
    queue_keys = ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")
    clean["final_queue"] = {key: _safe_number(queue.get(key)) if isinstance(queue, dict) else None for key in queue_keys}
    clean["sqlite_integrity"] = raw.get("sqlite_integrity") if raw.get("sqlite_integrity") in {"ok", "failed"} else None
    for key in ("settlement", "queue_id_reconciliation", "runtime_connection_budget", "resource_report",
                "resource_measurement_validation", "retry_populations", "proxy", "resource_targets", "resource_samples", "queue_peak",
                "http_metrics", "opcua_metrics", "scheduling_metrics", "sampling_metrics", "gateway_timing_aggregates",
                "post_drain_queue_observation", "live_latency_populations_ms", "queue_initial",
                "gateway_shutdown"):
        value = raw.get(key)
        if key == "resource_samples" and isinstance(value, list) and len(value) <= 800:
            clean[key] = [{k: item.get(k) for k in ("elapsed_seconds", "phase", "queue_depth", "gateway", "api")
                           if k in item} for item in value if isinstance(item, dict)]
        elif isinstance(value, dict) and key in {"settlement", "queue_id_reconciliation", "runtime_connection_budget",
                "resource_report", "resource_measurement_validation", "retry_populations", "proxy", "resource_targets", "queue_peak",
                "http_metrics", "opcua_metrics", "scheduling_metrics", "sampling_metrics", "gateway_timing_aggregates",
                "post_drain_queue_observation", "live_latency_populations_ms", "queue_initial",
                "gateway_shutdown"}:
            clean[key] = _sanitize_numeric_tree(value)
    sampling = raw.get("sampling_metrics")
    if isinstance(sampling, dict):
        counts = sampling.get("source_read_count_by_machine")
        clean["sampling_metrics"] = {key: _sanitize_numeric_tree(sampling.get(key)) for key in (
            "available", "machine_count", "interval_seconds", "delay_ms", "clock_anomaly_count",
            "reference_delay_p95_ms", "reference_is_acceptance_gate",
            "nominal_expected_source_reads_per_machine", "source_count_delta_from_nominal") if key in sampling}
        if isinstance(counts, dict) and len(counts) <= 3:
            clean["sampling_metrics"]["source_read_count_by_machine"] = {
                f"machine_{index+1}": _safe_number(value) for index, value in enumerate(counts.values())}
        deltas = sampling.get("source_count_delta_from_nominal")
        if isinstance(deltas, dict) and len(deltas) <= 3:
            clean["sampling_metrics"]["source_count_delta_from_nominal"] = {
                f"machine_{index+1}": _safe_number(value) for index, value in enumerate(deltas.values())}
    clean["resource_measurement_validation"] = sanitize_resource_measurement_validation(
        raw.get("resource_measurement_validation"))
    if not isinstance(clean.get("resource_report"), dict):
        clean["resource_report"] = _unavailable_soak_resource_report()
    plan = raw.get("interruption_plan")
    if isinstance(plan, list) and len(plan) <= 10:
        clean["interruption_plan"] = [{k: _safe_number(item.get(k)) for k in
            ("scheduled_generation_second", "requested_duration_seconds") if k in item}
            for item in plan if isinstance(item, dict)]
    for key in ("interruptions", "recovery_proofs"):
        values = raw.get(key)
        if isinstance(values, list) and len(values) <= 10:
            allowed = {"index", "requested_start_seconds", "requested_duration_seconds", "started_elapsed_seconds",
                "first_blocked_request_seconds", "blocked_requests", "blocked_batches",
                "blocked_heartbeat_requests", "blocked_other_requests", "blocked_messages",
                "blocked_http_requests_per_second", "blocked_batch_requests_per_second",
                "blocked_heartbeat_requests_per_second", "gateway_cpu_percent_during_fault",
                "api_cpu_percent_during_fault",
                "ended_elapsed_seconds", "measured_duration_seconds", "queue_depth_at_start",
                "queue_depth_before_recovery", "queue_growth_during_fault",
                "healthy_window_target_seconds", "healthy_window_observed_seconds", "recovery_observed",
                "recovery_latency_seconds", "first_fresh_live_ack_latency_seconds",
                "recovery_window_ended_elapsed_seconds", "recovery_window_ended_epoch",
                "successful_live_response_count", "offline_origin_source_count",
                "offline_origin_acknowledged_count", "offline_origin_backlog_completion_seconds"}
            clean[key] = [{k: (_sanitize_numeric_tree(item.get(k))
                    if k in {"gateway_cpu_percent_during_fault", "api_cpu_percent_during_fault"}
                    else item.get(k) if k == "recovery_observed" else _safe_number(item.get(k)))
                for k in allowed if k in item and (k != "recovery_observed" or isinstance(item.get(k), bool))}
                for item in values if isinstance(item, dict)]
    return clean


def _sanitize_numeric_tree(value, depth=0):
    if depth > 6: return None
    if isinstance(value, dict):
        return {str(k)[:64]: _sanitize_numeric_tree(v, depth+1) for k, v in list(value.items())[:100]
                if isinstance(k, str) and k.replace("_", "").isalnum()}
    if isinstance(value, list): return [_sanitize_numeric_tree(v, depth+1) for v in value[:800]]
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value if not isinstance(value, str) or len(value) <= 128 else None
    if isinstance(value, (int, float)):
        return _safe_number(value)
    return None


def load(path):
    if not path or not Path(path).is_file():
        return None
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def benchmark_acceptance_passed(data):
    if not isinstance(data, dict):
        return False
    return (data.get("diagnostic_only") is not True
        and data.get("server_transactions_settled") is True
        and data.get("normal_drain_deadline_exceeded") is False
        and data.get("normal_ending_queue_batches") == 0
        and data.get("message_id_integrity") is True and data.get("cleanup_succeeded") is True
        and data.get("database_reconciliation_available") is True
        and data.get("normal_window_duration_seconds", 0) >= 600
        and data.get("normal_sampling_seconds") == 2
        and data.get("normal_generated") == 900 and data.get("total_generated_including_burst") == 1500
        and data.get("burst_batches_submitted") == 12 and data.get("burst_batch_size") == 50
        and data.get("burst_workers") == 6
        and data.get("accepted") == 1500 and data.get("persisted_telemetry_ids_count") == 1500
        and data.get("persisted_receipt_ids_count") == 1500
        and data.get("unsent_ids_count") == 0 and data.get("confirmed_missing_ids_count") == 0
        and data.get("unknown_unverified_ids_count") == 0
        and data.get("persisted_but_ack_missing_ids_count") == 0
        and data.get("acknowledged_but_not_persisted_ids_count") == 0
        and data.get("retry") == 0
        and data.get("duplicate_db_records") == 0 and data.get("http_errors") == 0
        and data.get("rejected") == 0 and not data.get("run_error"))


def burst_diagnostic_passed(data):
    if not isinstance(data, dict) or data.get("diagnostic_only") is not True:
        return False
    return (data.get("diagnostic_passed") is True
        and data.get("diagnostic_profile") == "http_burst_600_12x50_workers6"
        and data.get("fixture_profile") == "phase231_ci"
        and data.get("normal_generated") == 0
        and data.get("total_generated_including_burst") == 600
        and data.get("generated_ids_count") == 600
        and data.get("attempted_ids_count") == 600
        and data.get("acknowledged_ids_count") == 600
        and data.get("persisted_telemetry_ids_count") == 600
        and data.get("persisted_receipt_ids_count") == 600
        and data.get("database_reconciliation_available") is True
        and data.get("message_id_integrity") is True and data.get("cleanup_succeeded") is True
        and data.get("server_transactions_settled") is True
        and data.get("unsent_ids_count") == 0 and data.get("unknown_unverified_ids_count") == 0
        and data.get("confirmed_missing_ids_count") == 0
        and data.get("duplicate_db_records") == 0 and data.get("retry") == 0
        and data.get("http_errors") == 0 and data.get("rejected") == 0
        and data.get("burst_batches_submitted") == 12 and data.get("burst_batch_size") == 50
        and data.get("burst_workers") == 6)



PHASE252_MQTT_SCENARIOS = (
    "normal_120s", "historical_3500_live", "broker_120s_recovery",
    "same_sqlite_gateway_restart", "commit_lost_ack_retry",
    "puback_before_persistence", "duplicate_out_of_order_latest",
    "tenant_and_transport_security",
)
PHASE252_MQTT_QUEUE_KEYS = (
    "pending", "live_pending", "history_pending", "in_flight",
    "blocked_pending", "failed", "error_queue", "retry_deferred",
)
PHASE252_MQTT_MEASUREMENTS = (
    "source_to_application_ack_ms", "mqtt_transport_latency_ms", "gateway_cpu_percent",
    "gateway_rss_bytes", "publish_frequency_per_second", "retry_count", "max_inflight",
    "source_cadence_seconds", "throughput_messages_per_second",
)
PHASE252_MQTT_FAILURE_CODES = frozenset({
    "api_mqtt_readiness_timeout",
    "api_server_exited_before_readiness",
    "mqtt_initial_source_read_timeout",
    "mqtt_backlog_free_initial_ack_timeout",
    "mqtt_initial_queue_not_empty_before_history",
    "mqtt_initial_delivery_readiness_timeout",
    "mqtt_initial_drain_delay_not_observed",
    "mqtt_initial_witness_persistence_incomplete",
    "mqtt_precommit_hold_not_observed",
    "mqtt_precommit_release_ack_timeout",
    "mqtt_postcommit_ack_drop_not_observed",
    "mqtt_lost_ack_same_id_retry_timeout",
    "mqtt_history_backlog_drain_timeout",
    "mqtt_broker_restart_reconnect_timeout",
    "mqtt_outage_backlog_drain_timeout",
    "mqtt_gateway_exited_during_steady_window",
    "mqtt_live_sampling_did_not_overlap_history",
    "mqtt_gateway_exited_during_comparison_window",
    "mqtt_equivalent_steady_window_unreconciled",
    "mqtt_gateway_process_missing_before_restart",
    "http_control_queue_drain_timeout",
    "gateway_already_running", "gateway_config_unavailable", "gateway_transport_invalid",
    "gateway_exited_during_startup", "gateway_startup_timeout",
    "phase252_execution_profile_invalid", "runner_import_failed",
}) | frozenset({
    # Preserve path-free, stable runner reason codes so failed service-backed phases remain
    # diagnosable even when Actions log/artifact blob storage is temporarily unavailable.
    "api_diagnostic_failure_count_invalid",
    "api_diagnostics_missing",
    "api_diagnostics_size_limit_exceeded",
    "api_diagnostics_unavailable",
    "api_evidence_id_set_incomplete",
    "api_evidence_id_set_mismatch",
    "api_evidence_query_timing_invalid",
    "api_evidence_pool_mismatch",
    "api_evidence_process_mismatch",
    "api_evidence_requires_message_ids",
    "api_message_evidence_invalid",
    "api_mqtt_consumer_lifecycle_unverified",
    "api_mqtt_engine_not_shared",
    "api_mqtt_evidence_invalid",
    "api_mqtt_evidence_query_failed",
    "api_mqtt_health_invalid",
    "api_mqtt_health_unavailable",
    "api_pool_configuration_changed_after_preflight",
    "api_pool_peak_unavailable",
    "api_process_changed_during_run",
    "api_process_identity_unavailable",
    "api_recent_identity_evidence_invalid",
    "api_runtime_role_session_measurement_unavailable",
    "api_runtime_session_monitor_already_started",
    "api_snapshot_evidence_invalid",
    "api_synthetic_ack_trace_reset_invalid",
    "api_synthetic_ack_trace_reset_unavailable",
    "cloud_connection_budget_profile_mismatch",
    "cloud_connection_budget_report_invalid",
    "cloud_connection_budget_report_missing",
    "cloud_fixture_gateway_token_invalid",
    "disposable_cleanup_database_invalid",
    "disposable_cleanup_database_scope_invalid",
    "disposable_cleanup_fixture_identity_invalid",
    "disposable_cleanup_fixture_invalid",
    "disposable_cleanup_health_id_invalid",
    "disposable_cleanup_machine_scope_invalid",
    "disposable_cleanup_message_id_invalid",
    "disposable_cleanup_profile_invalid",
    "disposable_cleanup_recent_heartbeat",
    "disposable_cleanup_runtime_role_invalid",
    "disposable_cleanup_verification_failed",
    "gateway_direct_database_client_detected",
    "historical_durable_enqueue_set_mismatch",
    "historical_manifest_count_invalid",
    "historical_manifest_exceeds_limit",
    "historical_manifest_id_set_mismatch",
    "historical_manifest_not_unique",
    "historical_manifest_record_invalid",
    "historical_manifest_unavailable",
    "historical_manifest_witness_mismatch",
    "historical_profile_constant_invalid",
    "history_and_live_source_ids_overlap",
    "http_comparison_id_reconciliation_failed",
    "http_equivalent_steady_window_source_missing",
    "http_gateway_database_client_isolation_unverified",
    "http_gateway_exited_during_comparison_window",
    "http_gateway_sqlite_evidence_missing",
    "mqtt_commit_without_application_ack_pending_not_proven",
    "mqtt_duplicate_replay_not_idempotent",
    "mqtt_duplicate_replay_persistence_count_invalid",
    "mqtt_equivalent_steady_window_source_missing",
    "mqtt_evidence_probe_connect_failed",
    "mqtt_evidence_probe_subscribe_denied",
    "mqtt_evidence_probe_subscribe_failed",
    "mqtt_fault_control_reset_failed",
    "mqtt_fault_directory_outside_runner_temp",
    "mqtt_forged_ack_probe_not_published",
    "mqtt_forged_ack_probe_publish_failed",
    "mqtt_forged_ack_probe_publish_timeout",
    "mqtt_forged_ack_removed_pending_outbox",
    "mqtt_gateway_database_client_isolation_unverified",
    "mqtt_gateway_sqlite_evidence_missing",
    "mqtt_newest_snapshot_not_preserved",
    "mqtt_out_of_order_probe_commit_ack_missing",
    "mqtt_out_of_order_probe_publish_failed",
    "mqtt_outage_did_not_create_durable_backlog",
    "mqtt_payload_identity_mismatch_not_rejected",
    "mqtt_phase_reconciliation_cohort_empty",
    "mqtt_phase_reconciliation_sqlite_unavailable",
    "mqtt_postcommit_fault_target_mismatch",
    "mqtt_precommit_hold_target_mismatch",
    "mqtt_precommit_outbox_pending_not_preserved",
    "mqtt_precommit_publish_puback_order_unverified",
    "mqtt_precommit_application_ack_before_commit",
    "mqtt_precommit_valid_ack_before_commit",
    "mqtt_precommit_sqlite_ack_before_commit",
    "mqtt_precommit_database_recorded_before_release",
    "mqtt_precommit_receipt_recorded_before_release",
    "mqtt_protocol_probe_reconciliation_failed",
    "mqtt_puback_precedes_database_commit_not_proven",
    "mqtt_report_exceeds_size_limit",
    "mqtt_report_secret_scan_failed",
    "mqtt_runner_ack_key_invalid",
    "mqtt_runner_broker_data_outside_runner_temp",
    "mqtt_runner_configuration_missing",
    "mqtt_runner_container_name_invalid",
    "mqtt_runner_fault_directory_outside_runner_temp",
    "mqtt_runner_fault_injection_gate_missing",
    "mqtt_runner_gateway_identity_mismatch",
    "mqtt_runner_port_invalid",
    "mqtt_runner_requires_runner_local_broker",
    "mqtt_runner_tls_ca_missing_or_outside_runner_temp",
    "mqtt_remote_latency_boundary_ack_invalid",
    "mqtt_remote_latency_boundary_action_invalid",
    "mqtt_remote_latency_boundary_reused",
    "mqtt_remote_latency_boundary_timeout",
    "mqtt_remote_latency_clock_comparability_failed",
    "mqtt_remote_latency_control_dir_invalid",
    "mqtt_remote_latency_control_files_preexist",
    "mqtt_remote_latency_database_clock_sample_invalid",
    "mqtt_remote_latency_profile_invalid",
    "mqtt_remote_latency_requires_disposable_postgres",
    "mqtt_same_sqlite_restart_evidence_mismatch",
    "mqtt_source_manifest_empty",
    "mqtt_valid_ack_database_commit_order_unverified",
    "mqtt_workload_duration_outside_fixed_bounds",
    "postgres_runtime_session_peak_unverified_or_over_budget",
    "source_manifest_duplicate_or_invalid",
    "source_manifest_evidence_incomplete",
})
PHASE252_MQTT_CLEANUP_FAILURE_CODES = frozenset({
    "disposable_cleanup_profile_invalid",
    "disposable_cleanup_database_invalid",
    "disposable_cleanup_database_scope_invalid",
    "disposable_cleanup_fixture_invalid",
    "disposable_cleanup_runtime_role_invalid",
    "disposable_cleanup_fixture_identity_invalid",
    "disposable_cleanup_machine_scope_invalid",
    "disposable_cleanup_recent_heartbeat",
    "disposable_cleanup_message_id_invalid",
    "disposable_cleanup_health_id_invalid",
    "disposable_cleanup_verification_failed",
} | {f"disposable_cleanup_failed_{name}" for name in (
    "AssertionError", "ConnectionError", "DatabaseError", "DBAPIError", "IntegrityError",
    "InterfaceError", "InvalidRequestError", "OperationalError", "ProgrammingError",
    "PendingRollbackError", "RuntimeError", "SQLAlchemyError", "StatementError",
    "TimeoutError", "OSError", "ValueError")})
PHASE252_MQTT_FAILURE_STAGES = frozenset({
    "runner_initialization", "runner_imports", "runner_cleanup",
    "environment_validation", "opcua_simulator_startup", "api_startup",
    "mqtt_gateway_startup", "initial_source_read", "initial_application_ack",
    "initial_queue_drain", "initial_delivery_readiness", "historical_seed", "precommit_probe",
    "precommit_ack_release", "lost_ack_retry", "steady_workload_window",
    "historical_backlog_drain", "mqtt_comparison_window", "broker_interruption",
    "broker_restart_recovery", "gateway_shutdown", "security_probes",
    "http_control_workload", "final_evidence_collection",
})
PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES = frozenset({
    "runner_initialization", "runner_imports", "runner_cleanup",
    "environment_validation", "opcua_simulator_startup", "api_startup", "mqtt_gateway_startup",
})
PHASE252_MQTT_INTERNAL_MODULE_NAMES = frozenset({
    "gateway", "gateway.core", "mqtt_protocol", "mqtt_runtime",
    "simulator", "simulator.server", "backend", "backend.app",
    "backend.app.models", "backend.app.database", "backend.scripts",
    "backend.scripts.cloud_ci_roles", "backend.scripts.disposable_pg_preflight",
    "backend.scripts.local_pg_test_security", "phase231_mac_benchmark",
    "phase231_benchmark_runner", "phase231_cleanup_preflight",
    "api_fixture_lifecycle", "cloud_cleanup_preflight",
})
PHASE252_MQTT_API_STARTUP_CATEGORIES = frozenset({
    "disposable_profile_invalid", "connection_budget_invalid",
    "disposable_database_runtime_scope_invalid", "disposable_database_preflight_failed",
    "connection_budget_exceeded", "budget_report_write_failed",
})
PHASE252_MQTT_API_STARTUP_STAGES = frozenset({
    "configuration", "connection_budget_preflight", "postgresql_connection",
})


def _sanitize_mqtt_metric(value):
    if not isinstance(value, dict):
        return None
    clean = {"count": value.get("count") if type(value.get("count")) is int and value["count"] >= 0 else None}
    for key in ("p50", "p95", "max"):
        number = _safe_number(value.get(key))
        clean[key] = number if number is not None and number >= 0 else None
    return clean


PHASE252_MQTT_QUEUE_DIAGNOSTIC_COUNT_KEYS = (
    *PHASE252_MQTT_QUEUE_KEYS, "eligible_pending", "eligible_live", "eligible_history",
    "lease_owned", "active_leases", "expired_leases", "source_read_count", "application_ack_count",
    "live_source_count", "live_application_ack_count", "live_publish_attempt_count",
    "live_broker_puback_count", "live_inflight_count")
PHASE252_MQTT_SAFE_RETRY_CATEGORIES = {
    "application_ack_timeout", "connectionerror", "connectionreseterror", "mqttpublishfailure",
    "mqttrecoveryfailure", "operationalerror", "oserror", "sqliteerror", "timeout",
    "timeouterror", "other",
} | {f"mqtt_publish_{symbol.lower()}" for symbol in (
    "ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST", "CONN_REFUSED", "ERRNO", "INVAL",
    "KEEPALIVE", "NOMEM", "NOT_FOUND", "NOT_SUPPORTED", "NO_CONN", "PAYLOAD_SIZE",
    "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN")}


def _mqtt_nonnegative_int(value, maximum=1_000_000_000):
    return value if type(value) is int and 0 <= value <= maximum else None


def _mqtt_nonnegative_number(value):
    number = _safe_number(value)
    return number if number is not None and number >= 0 else None


def _sanitize_mqtt_queue_diagnostic(value):
    if not isinstance(value, dict):
        return None
    result = {key: _mqtt_nonnegative_int(value.get(key))
        for key in PHASE252_MQTT_QUEUE_DIAGNOSTIC_COUNT_KEYS}
    result["oldest_pending_age_seconds"] = _mqtt_nonnegative_number(
        value.get("oldest_pending_age_seconds"))
    result["oldest_live_pending_age_seconds"] = _mqtt_nonnegative_number(
        value.get("oldest_live_pending_age_seconds"))
    for key in ("retry_categories", "blocked_categories"):
        categories = value.get(key)
        result[key] = ({name: _mqtt_nonnegative_int(count)
            for name, count in list(categories.items())[:16]
            if isinstance(name, str) and name in PHASE252_MQTT_SAFE_RETRY_CATEGORIES
                and _mqtt_nonnegative_int(count) is not None}
            if isinstance(categories, dict) else None)
    return result


def _sanitize_mqtt_transport_diagnostic(value):
    if not isinstance(value, dict):
        return None
    counters = ("published", "broker_puback", "application_ack", "application_ack_duplicate",
        "application_ack_timeout", "application_ack_callback_received",
        "application_ack_callback_valid", "application_ack_callback_unmatched",
        "application_ack_callback_batch_mismatch", "application_ack_callback_invalid",
        "application_ack_callback_late", "application_ack_callback_duplicate", "publish_error",
        "inflight_max_observed", "send_calls", "busy_skips", "disconnected_skips",
        "empty_claims", "claimed_batches", "claimed_messages", "active_messages",
        "max_inflight_configured", "ack_subscription_error")
    result = {key: _mqtt_nonnegative_int(value.get(key)) for key in counters}
    subscribe_rc = value.get("ack_subscription_request_rc")
    result["ack_subscription_request_rc"] = (subscribe_rc
        if type(subscribe_rc) is int and -255 <= subscribe_rc <= 255 else None)
    result.update({key: value.get(key) if isinstance(value.get(key), bool) else None
        for key in ("transport_ready", "network_loop_alive", "send_lock_busy",
                    "ack_subscription_ready")})
    reason_codes = value.get("ack_subscription_reason_codes")
    result["ack_subscription_reason_codes"] = ([code for code in reason_codes[:8]
        if type(code) is int and 0 <= code <= 255] if isinstance(reason_codes, list) else [])
    for key in ("transport_latency_ms", "application_ack_latency_ms"):
        summary = value.get(key) if isinstance(value.get(key), dict) else {}
        result[key] = {"count": _mqtt_nonnegative_int(summary.get("count")),
            **{field: _mqtt_nonnegative_number(summary.get(field)) for field in ("p50", "p95", "max")}}
    return result


def _sanitize_mqtt_sender_progress(value):
    if not isinstance(value, dict):
        return None
    result = {"metric_sample_count": _mqtt_nonnegative_int(value.get("metric_sample_count")),
        "healthy": value.get("healthy") if isinstance(value.get("healthy"), bool) else None,
        "network_loop_alive": value.get("network_loop_alive")
            if isinstance(value.get("network_loop_alive"), bool) else None,
        "transport_ready": value.get("transport_ready")
            if isinstance(value.get("transport_ready"), bool) else None,
        "sender_task_alive": value.get("sender_task_alive")
            if isinstance(value.get("sender_task_alive"), bool) else None,
        "sampled_unix_seconds": _mqtt_nonnegative_number(value.get("sampled_unix_seconds")),
        "sample_age_seconds": _mqtt_nonnegative_number(value.get("sample_age_seconds")),
        "in_send_call": value.get("in_send_call") if isinstance(value.get("in_send_call"), bool) else None,
        "send_calls": _mqtt_nonnegative_int(value.get("send_calls")),
        "loop_iterations": _mqtt_nonnegative_int(value.get("loop_iterations")),
        "zero_ack_returns": _mqtt_nonnegative_int(value.get("zero_ack_returns")),
        "acknowledged_messages": _mqtt_nonnegative_int(value.get("acknowledged_messages")),
        "successful_send_calls": _mqtt_nonnegative_int(value.get("successful_send_calls")),
        "last_ack_count": _mqtt_nonnegative_int(value.get("last_ack_count")),
        "consecutive_recoverable_failures": _mqtt_nonnegative_int(value.get("consecutive_recoverable_failures")),
        "seconds_since_last_success": _mqtt_nonnegative_number(value.get("seconds_since_last_success")),
        "last_send_duration_ms": _mqtt_nonnegative_number(value.get("last_send_duration_ms")),
        "last_exception_class": value.get("last_exception_class")
            if isinstance(value.get("last_exception_class"), str)
                and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", value["last_exception_class"]) else None,
        "mqtt_transport_metrics": _sanitize_mqtt_transport_diagnostic(value.get("mqtt_transport_metrics"))}
    return result


def _sanitize_mqtt_paho_summary(value):
    if not isinstance(value, dict):
        return None
    safe_paho_symbols = {"ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST", "CONN_REFUSED",
        "ERRNO", "INVAL", "KEEPALIVE", "NOMEM", "NOT_FOUND", "NOT_SUPPORTED",
        "NO_CONN", "PAYLOAD_SIZE", "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN"}
    codes = value.get("paho_return_codes")
    exceptions = value.get("exception_classes")
    return {"failure_event_count": _mqtt_nonnegative_int(value.get("failure_event_count")),
        "recoverable_event_count": _mqtt_nonnegative_int(value.get("recoverable_event_count")),
        "paho_return_codes": [{"code": item.get("code"), "symbol": item.get("symbol"),
            "count": item.get("count")} for item in (codes[:32] if isinstance(codes, list) else [])
            if isinstance(item, dict) and type(item.get("code")) is int and 0 <= item["code"] <= 255
                and _mqtt_nonnegative_int(item.get("count")) is not None
                and (item.get("symbol") is None or isinstance(item.get("symbol"), str)
                    and item["symbol"] in safe_paho_symbols)],
        "exception_classes": [item for item in (exceptions[:32] if isinstance(exceptions, list) else [])
            if isinstance(item, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", item)]}


def _sanitize_mqtt_consumer_diagnostic(value):
    if not isinstance(value, dict):
        return None
    metrics = value.get("metrics") if isinstance(value.get("metrics"), dict) else {}
    metric_keys = ("received", "accepted", "duplicates", "rejected", "queue_full",
        "ack_published", "ack_publish_error", "connect_rejected", "subscribe_rejected",
        "worker_count", "worker_active", "worker_batches_started", "worker_batches_completed",
        "persist_batch_count", "persist_message_count", "persist_failure_count")
    activity = value.get("worker_activity") if isinstance(value.get("worker_activity"), dict) else {}
    activity_result = {key: _mqtt_nonnegative_int(activity.get(key))
        for key in ("batches_started", "batches_completed", "active_workers")}
    for key in ("seconds_since_last_batch_started", "seconds_since_last_batch_completed"):
        activity_result[key] = _mqtt_nonnegative_number(activity.get(key))
    timing = value.get("persistence_timing")
    timing_result = {}
    if isinstance(timing, dict):
        for metric_name in ("batch_wall_ms", "db_transaction_ms", "transaction_execution_ms",
                            "commit_ms", "pool_acquisition_ms", "advisory_lock_wait_ms",
                            "snapshot_lock_wait_ms"):
            item = timing.get(metric_name) if isinstance(timing.get(metric_name), dict) else {}
            timing_result[metric_name] = {"count": _mqtt_nonnegative_int(item.get("count")),
                **{key: _mqtt_nonnegative_number(item.get(key)) for key in ("total", "p50", "p95", "max")}}
    return {"sampled_unix_seconds": _mqtt_nonnegative_number(value.get("sampled_unix_seconds")),
        "sample_age_seconds": _mqtt_nonnegative_number(value.get("sample_age_seconds")),
        "sample_count": _mqtt_nonnegative_int(value.get("sample_count")),
        "enabled": value.get("enabled") if isinstance(value.get("enabled"), bool) else None,
        "connected": value.get("connected") if isinstance(value.get("connected"), bool) else None,
        "network_loop_alive": value.get("network_loop_alive")
            if isinstance(value.get("network_loop_alive"), bool) else None,
        "queue_size": _mqtt_nonnegative_int(value.get("queue_size")),
        "unfinished_tasks": _mqtt_nonnegative_int(value.get("unfinished_tasks")),
        "worker_count": _mqtt_nonnegative_int(value.get("worker_count")),
        "workers_alive": _mqtt_nonnegative_int(value.get("workers_alive")),
        "metrics": {key: _mqtt_nonnegative_int(metrics.get(key)) for key in metric_keys},
        "worker_activity": activity_result,
        "active_workers": _mqtt_nonnegative_int(value.get("active_workers")),
        "persistence_timing": timing_result if timing_result else None,
        "persistence_timing_window_batches": _mqtt_nonnegative_int(
            value.get("persistence_timing_window_batches"))}


def _sanitize_mqtt_sender_lifecycle(value):
    if not isinstance(value, dict):
        return None
    result = {"healthy": value.get("healthy") if isinstance(value.get("healthy"), bool) else None}
    for key in ("successful_send_calls", "last_ack_count", "consecutive_recoverable_failures"):
        result[key] = _mqtt_nonnegative_int(value.get(key))
    result["seconds_since_last_success"] = _mqtt_nonnegative_number(
        value.get("seconds_since_last_success"))
    for key in ("last_exception_class", "fatal_exception_class"):
        candidate = value.get(key)
        result[key] = candidate if isinstance(candidate, str) and re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]{0,63}", candidate) else None
    return result


def _sanitize_mqtt_shutdown_sender(value):
    if not isinstance(value, dict):
        return None
    fatal_class = value.get("mqtt_sender_fatal_exception_class")
    return {"mqtt_transport_metrics": _sanitize_mqtt_transport_diagnostic(
                value.get("mqtt_transport_metrics")),
        "mqtt_sender_lifecycle": _sanitize_mqtt_sender_lifecycle(
            value.get("mqtt_sender_lifecycle")),
        "mqtt_sender_healthy": value.get("mqtt_sender_healthy")
            if isinstance(value.get("mqtt_sender_healthy"), bool) else None,
        "mqtt_sender_fatal_exception_class": fatal_class if isinstance(fatal_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", fatal_class) else None}


def _sanitize_mqtt_initial_drain_delay_probe(value):
    if not isinstance(value, dict):
        return None
    return {
        "enabled": value.get("enabled") if isinstance(value.get("enabled"), bool) else None,
        "requested_delay_ms": _mqtt_nonnegative_int(value.get("requested_delay_ms")),
        "requested_delay_count": _mqtt_nonnegative_int(value.get("requested_delay_count")),
        "entered_count": _mqtt_nonnegative_int(value.get("entered_count")),
        "applied_count": _mqtt_nonnegative_int(value.get("applied_count")),
        "total_observed_delay_ms": _mqtt_nonnegative_number(value.get("total_observed_delay_ms")),
        "fault_entered": value.get("fault_entered") if isinstance(value.get("fault_entered"), bool) else None,
        "fault_applied": value.get("fault_applied") if isinstance(value.get("fault_applied"), bool) else None,
        "fingerprint_match": value.get("fingerprint_match")
            if isinstance(value.get("fingerprint_match"), bool) else None,
        "fault_delay_matches": value.get("fault_delay_matches")
            if isinstance(value.get("fault_delay_matches"), bool) else None,
        "observed_delay_ms": _mqtt_nonnegative_number(value.get("observed_delay_ms")),
        "passed": value.get("passed") if isinstance(value.get("passed"), bool) else None,
        "sample_count_during_delay": _mqtt_nonnegative_int(value.get("sample_count_during_delay")),
        "queue_peak_pending_during_delay": _mqtt_nonnegative_int(
            value.get("queue_peak_pending_during_delay")),
        "oldest_pending_age_peak_seconds_during_delay": _mqtt_nonnegative_number(
            value.get("oldest_pending_age_peak_seconds_during_delay")),
        "active_worker_sample_count": _mqtt_nonnegative_int(value.get("active_worker_sample_count")),
        "source_generation_rate_per_second": _mqtt_nonnegative_number(
            value.get("source_generation_rate_per_second")),
        "application_ack_rate_per_second": _mqtt_nonnegative_number(
            value.get("application_ack_rate_per_second")),
        "application_ack_delta": _mqtt_nonnegative_int(value.get("application_ack_delta")),
    }


def _sanitize_mqtt_drain_evidence(value):
    if not isinstance(value, dict):
        return None
    classification = value.get("classification")
    classification = classification if isinstance(classification, dict) else {}
    allowed_classes = {"queue_drained", "sender_no_progress", "application_ack_delay_or_loss",
        "growing_backlog", "bounded_live_traffic", "insufficient_evidence"}
    samples = value.get("samples")
    safe_samples = []
    for item in samples[:48] if isinstance(samples, list) else []:
        if not isinstance(item, dict):
            continue
        stage = item.get("sample_stage")
        consumer = item.get("consumer")
        if isinstance(consumer, dict):
            consumer = _sanitize_mqtt_consumer_diagnostic({
                "sample_age_seconds": consumer.get("sample_age_seconds"),
                "queue_size": consumer.get("queue_size"),
                "unfinished_tasks": consumer.get("unfinished_tasks"),
                "worker_count": consumer.get("worker_count"),
                "workers_alive": consumer.get("workers_alive"),
                "enabled": consumer.get("enabled"), "connected": consumer.get("connected"),
                "network_loop_alive": consumer.get("network_loop_alive"),
                "metrics": {key: consumer.get(key) for key in (
                    "worker_active", "worker_batches_started", "worker_batches_completed",
                    "persist_batch_count", "persist_message_count", "persist_failure_count",
                    "received", "accepted", "ack_published", "queue_full")},
                "worker_activity": {key: consumer.get(key) for key in (
                    "active_workers", "batches_started", "batches_completed",
                    "seconds_since_last_batch_started", "seconds_since_last_batch_completed")},
                "sample_count": consumer.get("sample_count"),
                "persistence_timing": consumer.get("persistence_timing"),
                "persistence_timing_window_batches": consumer.get("persistence_timing_window_batches"),
            })
        safe_samples.append({
            "sample_stage": stage if isinstance(stage, str)
                and stage in {"drain_start", "periodic", "timeout", "drain_complete"} else None,
            "elapsed_seconds": _mqtt_nonnegative_number(item.get("elapsed_seconds")),
            "sampled_unix_seconds": _mqtt_nonnegative_number(item.get("sampled_unix_seconds")),
            "observation_duration_ms": _mqtt_nonnegative_number(item.get("observation_duration_ms")),
            "queue": _sanitize_mqtt_queue_diagnostic(item.get("queue")),
            "sender": _sanitize_mqtt_sender_progress(item.get("sender")),
            "consumer": consumer,
            "source_rate_per_second": _mqtt_nonnegative_number(item.get("source_rate_per_second")),
            "application_ack_rate_per_second": _mqtt_nonnegative_number(
                item.get("application_ack_rate_per_second")),
        })
    error_class = value.get("diagnostic_collection_error_class")
    return {"drain_timeout_seconds": _mqtt_nonnegative_number(value.get("drain_timeout_seconds")),
        "sampling_interval_seconds": _mqtt_nonnegative_number(value.get("sampling_interval_seconds")),
        "initial_source_count": _mqtt_nonnegative_int(value.get("initial_source_count")),
        "initial_application_ack_count": _mqtt_nonnegative_int(value.get("initial_application_ack_count")),
        "drained": value.get("drained") if isinstance(value.get("drained"), bool) else None,
        "timed_out": value.get("timed_out") if isinstance(value.get("timed_out"), bool) else None,
        "waited_seconds": _mqtt_nonnegative_number(value.get("waited_seconds")),
        "sample_count": _mqtt_nonnegative_int(value.get("sample_count")),
        "queue_samples_unavailable": _mqtt_nonnegative_int(value.get("queue_samples_unavailable")),
        "queue_at_drain_start": _sanitize_mqtt_queue_diagnostic(value.get("queue_at_drain_start")),
        "queue_at_timeout": _sanitize_mqtt_queue_diagnostic(value.get("queue_at_timeout")),
        "samples": safe_samples,
        "classification": {"classification": classification.get("classification")
                if isinstance(classification.get("classification"), str)
                    and classification["classification"] in allowed_classes else "insufficient_evidence",
            "observed_classifications": [item for item in classification.get("observed_classifications", [])[:5]
                if isinstance(item, str) and item in allowed_classes]
                if isinstance(classification.get("observed_classifications"), list) else [],
            **{key: _mqtt_nonnegative_int(classification.get(key)) for key in (
                "pending_delta", "peak_pending", "small_queue_limit", "growing_backlog_windows",
                "published_delta", "broker_puback_delta", "application_ack_delta")},
            "sender_healthy": classification.get("sender_healthy")
                if isinstance(classification.get("sender_healthy"), bool) else None,
            "source_rate_per_second": _mqtt_nonnegative_number(classification.get("source_rate_per_second")),
            "application_ack_rate_per_second": _mqtt_nonnegative_number(
                classification.get("application_ack_rate_per_second"))},
        "delay_probe": _sanitize_mqtt_initial_drain_delay_probe(value.get("delay_probe")),
        "paho_failure_summary": _sanitize_mqtt_paho_summary(value.get("paho_failure_summary")),
        "failure_time_sender_progress": _sanitize_mqtt_sender_progress(
            value.get("failure_time_sender_progress")),
        "failure_time_consumer_state": _sanitize_mqtt_consumer_diagnostic(
            value.get("failure_time_consumer_state")),
        "failure_time_paho_summary": _sanitize_mqtt_paho_summary(value.get("failure_time_paho_summary")),
        "failure_time_retry_categories": _sanitize_mqtt_queue_diagnostic({
            "retry_categories": value.get("failure_time_retry_categories")}).get("retry_categories")
                if isinstance(value.get("failure_time_retry_categories"), dict) else None,
        "source_rate_per_second": _mqtt_nonnegative_number(value.get("source_rate_per_second")),
        "application_ack_rate_per_second": _mqtt_nonnegative_number(
            value.get("application_ack_rate_per_second")),
        "diagnostic_collection_complete": value.get("diagnostic_collection_complete")
            if isinstance(value.get("diagnostic_collection_complete"), bool) else None,
        "diagnostic_collection_error_class": error_class if isinstance(error_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", error_class) else None}



def _sanitize_mqtt_ack_stage_trace(value):
    """Strictly sanitize hashed synthetic-message evidence across the real MQTT ACK path."""
    if not isinstance(value, dict):
        return None
    gateway_events_allowed = {
        "mqtt_ack_slot_registered", "mqtt_publish_started", "mqtt_publish_called",
        "mqtt_publish_returned", "mqtt_publish_exception", "mqtt_broker_puback",
        "mqtt_application_ack_wait_started", "mqtt_application_ack_received",
        "mqtt_application_ack_timeout", "mqtt_database_commit_confirmed",
        "sqlite_ack_commit_started", "sqlite_ack_commit_complete", "valid_ack_received",
        "acknowledged", "duplicate_ack", "retry",
    }
    consumer_events_allowed = {
        "consumer_database_commit_returned", "consumer_duplicate_confirmed",
        "consumer_ack_publish_called", "consumer_ack_publish_returned",
        "consumer_ack_publish_exception",
    }
    context_keys = {
        "paho_publish_return_code", "paho_publish_duration_ms",
        "application_ack_validation_ms", "application_ack_condition_notify_ms",
        "application_ack_commit_delay_ms", "sqlite_ack_transaction_ms", "sqlite_lock_wait_ms",
        "application_ack_wait_ms", "retry_attempt_count", "retry_delay_ms", "lease_released",
        "ack_validation_ok", "ack_correlation_ok", "publish_exception_class",
    }
    def safe_context(value):
        if not isinstance(value, dict):
            return {}
        result = {}
        for key, item in value.items():
            if key not in context_keys:
                continue
            if key in {"ack_validation_ok", "ack_correlation_ok", "lease_released"}:
                if isinstance(item, bool):
                    result[key] = item
            elif key == "publish_exception_class":
                if isinstance(item, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", item):
                    result[key] = item
            elif key == "paho_publish_return_code":
                if type(item) is int and -255 <= item <= 255:
                    result[key] = item
            elif key == "retry_attempt_count":
                result[key] = _mqtt_nonnegative_int(item)
            else:
                result[key] = _mqtt_nonnegative_number(item)
        return {key: item for key, item in result.items() if item is not None}

    records = []
    raw_records = value.get("records")
    for item in raw_records[:256] if isinstance(raw_records, list) else []:
        if not isinstance(item, dict):
            continue
        fingerprint = item.get("message_id_sha256")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            continue
        record = {"message_id_sha256": fingerprint, "gateway_events": [], "consumer_events": []}
        for side, allowlist, max_events, time_key in (
                ("gateway_events", gateway_events_allowed, 32, "recorded_at_unix_seconds"),
                ("consumer_events", consumer_events_allowed, 12, "sampled_unix_seconds")):
            raw_events = item.get(side)
            for event in raw_events[:max_events] if isinstance(raw_events, list) else []:
                if not isinstance(event, dict) or event.get("event") not in allowlist:
                    continue
                monotonic_ns = event.get("monotonic_ns")
                safe = {"event": event["event"],
                    "monotonic_ns": (monotonic_ns if type(monotonic_ns) is int
                        and 0 <= monotonic_ns <= 9_223_372_036_854_775_807 else None),
                    time_key: _mqtt_nonnegative_number(event.get(time_key))}
                duration = _mqtt_nonnegative_number(event.get("duration_ms"))
                if duration is not None and duration < 3_600_000:
                    safe["duration_ms"] = duration
                context = safe_context(event.get("context"))
                if context and side == "gateway_events":
                    safe["context"] = context
                return_code = event.get("paho_return_code")
                if side == "consumer_events" and type(return_code) is int and -255 <= return_code <= 255:
                    safe["paho_return_code"] = return_code
                exception_class = event.get("exception_class")
                if side == "consumer_events" and isinstance(exception_class, str) \
                        and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class):
                    safe["exception_class"] = exception_class
                record[side].append(safe)
        records.append(record)
    return {
        "available": value.get("available") if isinstance(value.get("available"), bool) else None,
        "enabled": value.get("enabled") if isinstance(value.get("enabled"), bool) else None,
        "capture_source": "Gateway SQLite audit plus protected API-process MQTT ingestion health",
        "consumer_publish_semantics": "Paho publish() return code only; not broker PUBACK or Gateway validation",
        "captured_unix_seconds": _mqtt_nonnegative_number(value.get("captured_unix_seconds")),
        "message_limit_per_source": min(128,
            _mqtt_nonnegative_int(value.get("message_limit_per_source"), 128) or 0),
        "record_limit": min(256, _mqtt_nonnegative_int(value.get("record_limit"), 256) or 0),
        "gateway_trace_message_count": _mqtt_nonnegative_int(value.get("gateway_trace_message_count"), 128),
        "consumer_trace_message_count": _mqtt_nonnegative_int(value.get("consumer_trace_message_count"), 128),
        "matched_consumer_gateway_message_count": _mqtt_nonnegative_int(
            value.get("matched_consumer_gateway_message_count"), 256),
        "records": records,
    }


def _sanitize_mqtt_initial_delivery_readiness(value):
    """Strict allowlist for the non-empty, bounded initial-live-delivery gate."""
    if not isinstance(value, dict):
        return None
    allowed_classes = {
        "bounded_live_progress", "diagnostics_unavailable_or_stale", "sender_stalled",
        "application_ack_stalled", "live_backlog_out_of_bounds",
        "queue_has_failed_or_deferred_records", "insufficient_evidence",
    }
    allowed_reasons = {
        "initial_witnesses_unverified", "readiness_samples_missing",
        "readiness_sampling_gap_or_timing_invalid", "sqlite_live_flow_counters_not_monotonic",
        "consumer_progress_counters_not_monotonic",
        "queue_has_failed_or_deferred_records", "live_queue_depth_exceeds_derived_bound",
        "oldest_live_pending_exceeds_age_bound", "gateway_sender_unhealthy_or_stale",
        "sender_diagnostics_missing_or_stale", "consumer_diagnostic_missing_stale_or_unhealthy",
        "consumer_reported_delivery_failure", "queue_diagnostics_missing",
        "consumer_diagnostics_missing_or_stale", "successive_progress_windows_unavailable",
        "source_progress_stalled", "source_cadence_below_minimum",
        "sender_publish_progress_stalled", "broker_puback_progress_stalled",
        "application_ack_progress_stalled", "consumer_progress_stalled",
        "progress_window_incomplete", "successive_application_ack_progress_not_proven",
        "sqlite_live_flow_balance_unverified", "growing_live_backlog_exceeds_batch_boundary",
        "readiness_diagnostics_collection_failed",
    }
    bounds_raw = value.get("bounds") if isinstance(value.get("bounds"), dict) else {}
    bounds_ints = (
        "source_messages_per_poll_batch", "poll_batches_in_ack_timeout_plus_boundary",
        "ack_timeout_plus_boundary_source_bound", "gateway_max_inflight", "gateway_max_queued",
        "gateway_outstanding_capacity", "consumer_queue_capacity", "consumer_workers",
        "consumer_batch_size", "consumer_processing_capacity", "capacity_bound",
        "max_live_pending", "boundary_batch_allowance",
        "minimum_poll_batches_per_progress_window", "minimum_source_messages_per_progress_window",
        "required_successive_progress_windows",
    )
    bounds_numbers = (
        "source_poll_interval_seconds", "nominal_source_rate_per_second",
        "application_ack_timeout_seconds", "max_oldest_live_pending_age_seconds",
        "minimum_source_rate_per_progress_window", "progress_window_seconds",
        "readiness_sample_interval_seconds",
        "gateway_metrics_interval_seconds", "gateway_metric_stale_after_seconds",
        "consumer_health_interval_seconds", "consumer_metric_stale_after_seconds",
    )
    bounds = {key: _mqtt_nonnegative_int(bounds_raw.get(key)) for key in bounds_ints}
    bounds.update({key: _mqtt_nonnegative_number(bounds_raw.get(key)) for key in bounds_numbers})

    samples_raw = value.get("samples")
    samples = []
    for item in samples_raw[:48] if isinstance(samples_raw, list) else []:
        if not isinstance(item, dict):
            continue
        stage = item.get("sample_stage")
        samples.append({
            "sample_stage": stage if isinstance(stage, str)
                and stage in {"readiness_sample", "readiness_complete", "timeout"} else None,
            "elapsed_seconds": _mqtt_nonnegative_number(item.get("elapsed_seconds")),
            "sampled_unix_seconds": _mqtt_nonnegative_number(item.get("sampled_unix_seconds")),
            "sample_completed_unix_seconds": _mqtt_nonnegative_number(
                item.get("sample_completed_unix_seconds")),
            "queue_sampled_unix_seconds": _mqtt_nonnegative_number(
                item.get("queue_sampled_unix_seconds")),
            "sender_sampled_unix_seconds": _mqtt_nonnegative_number(
                item.get("sender_sampled_unix_seconds")),
            "observation_duration_ms": _mqtt_nonnegative_number(item.get("observation_duration_ms")),
            "gateway_process_alive": item.get("gateway_process_alive")
                if isinstance(item.get("gateway_process_alive"), bool) else None,
            "queue": _sanitize_mqtt_queue_diagnostic(item.get("queue")),
            "sender": _sanitize_mqtt_sender_progress(item.get("sender")),
            "consumer": _sanitize_mqtt_consumer_diagnostic(item.get("consumer")),
        })

    progress_raw = value.get("progress_windows")
    progress_windows = []
    progress_counts = (
        "source_delta", "minimum_source_delta", "application_ack_delta",
        "publish_attempt_delta", "broker_puback_delta", "consumer_received_delta",
        "consumer_accepted_delta", "consumer_ack_published_delta",
        "consumer_batches_completed_delta",
    )
    for item in progress_raw[:8] if isinstance(progress_raw, list) else []:
        if not isinstance(item, dict):
            continue
        raw_backlog = item.get("live_backlog_delta")
        progress_windows.append({
            "start_elapsed_seconds": _mqtt_nonnegative_number(item.get("start_elapsed_seconds")),
            "end_elapsed_seconds": _mqtt_nonnegative_number(item.get("end_elapsed_seconds")),
            **{key: _mqtt_nonnegative_int(item.get(key)) for key in progress_counts},
            "live_backlog_delta": raw_backlog if type(raw_backlog) is int
                and -1_000_000_000 <= raw_backlog <= 1_000_000_000 else None,
            "progress": item.get("progress") if isinstance(item.get("progress"), bool) else None,
        })

    classification = value.get("classification")
    error_class = value.get("diagnostic_collection_error_class")
    signed_backlog = value.get("net_backlog_growth")
    return {
        "readiness_passed": value.get("readiness_passed")
            if isinstance(value.get("readiness_passed"), bool) else None,
        "timed_out": value.get("timed_out") if isinstance(value.get("timed_out"), bool) else None,
        "classification": classification if isinstance(classification, str)
            and classification in allowed_classes else "insufficient_evidence",
        "reason_codes": [item for item in value.get("reason_codes", [])[:32]
            if isinstance(item, str) and item in allowed_reasons]
            if isinstance(value.get("reason_codes"), list) else [],
        "initial_witnesses_verified": value.get("initial_witnesses_verified")
            if isinstance(value.get("initial_witnesses_verified"), bool) else None,
        "timeout_seconds": _mqtt_nonnegative_number(value.get("timeout_seconds")),
        "waited_seconds": _mqtt_nonnegative_number(value.get("waited_seconds")),
        "sampling_interval_seconds": _mqtt_nonnegative_number(value.get("sampling_interval_seconds")),
        "initial_source_count": _mqtt_nonnegative_int(value.get("initial_source_count")),
        "initial_application_ack_count": _mqtt_nonnegative_int(value.get("initial_application_ack_count")),
        "sample_count": _mqtt_nonnegative_int(value.get("sample_count")),
        "queue_samples_unavailable": _mqtt_nonnegative_int(value.get("queue_samples_unavailable")),
        "progress_window_count": _mqtt_nonnegative_int(value.get("progress_window_count")),
        "successive_progress_windows_required": _mqtt_nonnegative_int(
            value.get("successive_progress_windows_required")),
        "progress_windows": progress_windows,
        "source_delta": _mqtt_nonnegative_int(value.get("source_delta")),
        "application_ack_delta": _mqtt_nonnegative_int(value.get("application_ack_delta")),
        "net_backlog_growth": signed_backlog if type(signed_backlog) is int
            and -1_000_000_000 <= signed_backlog <= 1_000_000_000 else None,
        "source_rate_per_second": _mqtt_nonnegative_number(value.get("source_rate_per_second")),
        "application_ack_rate_per_second": _mqtt_nonnegative_number(
            value.get("application_ack_rate_per_second")),
        "initial_live_inflight": _mqtt_nonnegative_int(value.get("initial_live_inflight")),
        "final_live_inflight": _mqtt_nonnegative_int(value.get("final_live_inflight")),
        "peak_pending": _mqtt_nonnegative_int(value.get("peak_pending")),
        "peak_live_pending": _mqtt_nonnegative_int(value.get("peak_live_pending")),
        "max_live_pending_bound": _mqtt_nonnegative_int(value.get("max_live_pending_bound")),
        "peak_oldest_live_pending_age_seconds": _mqtt_nonnegative_number(
            value.get("peak_oldest_live_pending_age_seconds")),
        "max_oldest_live_pending_age_seconds": _mqtt_nonnegative_number(
            value.get("max_oldest_live_pending_age_seconds")),
        "bounds": bounds,
        "diagnostic_collection_complete": value.get("diagnostic_collection_complete")
            if isinstance(value.get("diagnostic_collection_complete"), bool) else None,
        "sender_observation_count": _mqtt_nonnegative_int(value.get("sender_observation_count")),
        "gateway_process_alive_sample_count": _mqtt_nonnegative_int(
            value.get("gateway_process_alive_sample_count")),
        "sender_healthy_sample_count": _mqtt_nonnegative_int(value.get("sender_healthy_sample_count")),
        "consumer_healthy_sample_count": _mqtt_nonnegative_int(value.get("consumer_healthy_sample_count")),
        "queue_at_start": _sanitize_mqtt_queue_diagnostic(value.get("queue_at_start")),
        "queue_at_readiness": _sanitize_mqtt_queue_diagnostic(value.get("queue_at_readiness")),
        "samples": samples,
        "failure_time_queue_measurements": _sanitize_mqtt_queue_diagnostic(
            value.get("failure_time_queue_measurements")),
        "failure_time_sender_progress": _sanitize_mqtt_sender_progress(
            value.get("failure_time_sender_progress")),
        "failure_time_consumer_state": _sanitize_mqtt_consumer_diagnostic(
            value.get("failure_time_consumer_state")),
        "synthetic_ack_stage_trace": _sanitize_mqtt_ack_stage_trace(
            value.get("synthetic_ack_stage_trace")),
        "failure_time_paho_summary": _sanitize_mqtt_paho_summary(
            value.get("failure_time_paho_summary")),
        "paho_failure_summary": _sanitize_mqtt_paho_summary(value.get("paho_failure_summary")),
        "failure_time_retry_categories": _sanitize_mqtt_queue_diagnostic({
            "retry_categories": value.get("failure_time_retry_categories")}).get("retry_categories")
            if isinstance(value.get("failure_time_retry_categories"), dict) else None,
        "diagnostic_collection_error_class": error_class if isinstance(error_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", error_class) else None,
        "delay_probe": _sanitize_mqtt_initial_drain_delay_probe(value.get("delay_probe")),
    }



def _sanitize_mqtt_remote_latency_readiness_recovery(value):
    """Count-only summary of the bounded no-latency readiness recovery capture."""
    if not isinstance(value, dict):
        return None
    result = value.get("result") if isinstance(value.get("result"), dict) else {}
    classification = result.get("classification")
    allowed_classes = {
        "bounded_live_progress", "diagnostics_unavailable_or_stale", "sender_stalled",
        "application_ack_stalled", "live_backlog_out_of_bounds",
        "queue_has_failed_or_deferred_records", "insufficient_evidence",
    }
    return {
        "attempted": value.get("attempted") if isinstance(value.get("attempted"), bool) else None,
        "wait_succeeded": value.get("wait_succeeded")
            if isinstance(value.get("wait_succeeded"), bool) else None,
        "wait_seconds": _mqtt_nonnegative_number(value.get("wait_seconds")),
        "capture_passed": result.get("readiness_passed")
            if isinstance(result.get("readiness_passed"), bool) else None,
        "capture_timed_out": result.get("timed_out")
            if isinstance(result.get("timed_out"), bool) else None,
        "capture_classification": classification if classification in allowed_classes
            else "insufficient_evidence" if result else None,
        "capture_waited_seconds": _mqtt_nonnegative_number(result.get("waited_seconds")),
        "capture_sample_count": _mqtt_nonnegative_int(result.get("sample_count")),
        "capture_peak_oldest_live_pending_age_seconds": _mqtt_nonnegative_number(
            result.get("peak_oldest_live_pending_age_seconds")),
    }


def _mqtt_safe_utc_timestamp(value):
    if not isinstance(value, str) or len(value) > 40:
        return None
    return value if re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:\+00:00|Z)", value) else None


def _mqtt_signed_timing_ms(value):
    number = _safe_number(value)
    return round(float(number), 3) if number is not None and abs(number) <= 1_000_000_000 else None


def _mqtt_signed_timing_seconds(value):
    number = _safe_number(value)
    return round(float(number), 3) if number is not None and abs(number) <= 315_360_000 else None


def _sanitize_mqtt_evidence_query_timing(value):
    if not isinstance(value, dict):
        return None
    raw_requests = value.get("requests")
    requests = []
    if isinstance(raw_requests, list):
        for item in raw_requests[-256:]:
            if not isinstance(item, dict):
                continue
            db = item.get("database_query_ms")
            db = db if isinstance(db, dict) else {}
            requests.append({
                "attempt_index": _mqtt_nonnegative_int(item.get("attempt_index"), maximum=1000),
                "request_index": _mqtt_nonnegative_int(item.get("request_index"), maximum=10000),
                "message_count": _mqtt_nonnegative_int(item.get("message_count"), maximum=1000),
                "started_at_utc": _mqtt_safe_utc_timestamp(item.get("started_at_utc")),
                "finished_at_utc": _mqtt_safe_utc_timestamp(item.get("finished_at_utc")),
                "start_offset_ms": _mqtt_nonnegative_number(item.get("start_offset_ms")),
                "end_offset_ms": _mqtt_nonnegative_number(item.get("end_offset_ms")),
                "http_elapsed_ms": _mqtt_nonnegative_number(item.get("http_elapsed_ms")),
                "database_query_ms": {key: _mqtt_nonnegative_number(db.get(key))
                    for key in ("telemetry", "receipts", "total")},
            })
    database = value.get("database_query_ms")
    database = database if isinstance(database, dict) else {}
    return {
        "batch_size": _mqtt_nonnegative_int(value.get("batch_size"), maximum=1000),
        "attempt_count": _mqtt_nonnegative_int(value.get("attempt_count"), maximum=1000),
        "request_count": _mqtt_nonnegative_int(value.get("request_count"), maximum=10000),
        "request_rows_truncated": value.get("request_rows_truncated")
            if isinstance(value.get("request_rows_truncated"), bool) else None,
        "request_total_ms": _mqtt_nonnegative_number(value.get("request_total_ms")),
        "database_query_ms": {key: _mqtt_nonnegative_number(database.get(key))
            for key in ("telemetry", "receipts", "total")},
        "requests": requests,
    }


def _sanitize_mqtt_cohort_timing(value):
    if not isinstance(value, dict):
        return None
    return {
        "reconciliation_started_at_utc": _mqtt_safe_utc_timestamp(
            value.get("reconciliation_started_at_utc")),
        "reconciliation_finished_at_utc": _mqtt_safe_utc_timestamp(
            value.get("reconciliation_finished_at_utc")),
        "reconciliation_finished_offset_ms": _mqtt_nonnegative_number(
            value.get("reconciliation_finished_offset_ms")),
        "reconciliation_elapsed_ms": _mqtt_nonnegative_number(value.get("reconciliation_elapsed_ms")),
        "application_ack_ids_observed_at_utc": _mqtt_safe_utc_timestamp(
            value.get("application_ack_ids_observed_at_utc")),
        "application_ack_ids_observed_offset_ms": _mqtt_nonnegative_number(
            value.get("application_ack_ids_observed_offset_ms")),
        "last_application_ack_event_at_utc": _mqtt_safe_utc_timestamp(
            value.get("last_application_ack_event_at_utc")),
        "last_application_ack_event_offset_ms": _mqtt_signed_timing_ms(
            value.get("last_application_ack_event_offset_ms")),
        "durable_ack_commit_event_count": _mqtt_nonnegative_int(
            value.get("durable_ack_commit_event_count"), maximum=1000000),
        "last_durable_ack_commit_at_utc": _mqtt_safe_utc_timestamp(
            value.get("last_durable_ack_commit_at_utc")),
        "last_durable_ack_commit_offset_ms": _mqtt_signed_timing_ms(
            value.get("last_durable_ack_commit_offset_ms")),
        "all_durable_ack_commit_events_observed_at_utc": _mqtt_safe_utc_timestamp(
            value.get("all_durable_ack_commit_events_observed_at_utc")),
        "all_durable_ack_commit_events_observed_offset_ms": _mqtt_nonnegative_number(
            value.get("all_durable_ack_commit_events_observed_offset_ms")),
        "evidence_queries": _sanitize_mqtt_evidence_query_timing(value.get("evidence_queries")),
    }


def _sanitize_mqtt_history_seed_timing(value):
    if not isinstance(value, dict):
        return None
    timestamp_keys = (
        "record_creation_started_at_utc", "record_creation_finished_at_utc",
        "sqlite_enqueue_started_at_utc", "sqlite_enqueue_finished_at_utc",
        "reconciliation_wait_started_at_utc", "last_durable_ack_commit_at_utc",
        "application_ack_ids_observed_at_utc", "independent_reconciliation_finished_at_utc",
    )
    duration_keys = (
        "record_creation_elapsed_seconds", "sqlite_enqueue_elapsed_seconds",
        "reconciliation_wait_started_after_record_creation_start_seconds",
        "reconciliation_wait_started_after_record_creation_finish_seconds",
        "reconciliation_wait_started_after_sqlite_enqueue_start_seconds",
        "reconciliation_wait_started_after_sqlite_enqueue_finish_seconds",
    )
    signed_duration_keys = (
        "last_durable_ack_commit_after_record_creation_start_seconds",
        "last_durable_ack_commit_after_record_creation_finish_seconds",
        "last_durable_ack_commit_after_sqlite_enqueue_start_seconds",
        "last_durable_ack_commit_after_sqlite_enqueue_finish_seconds",
    )
    return {
        **{key: _mqtt_safe_utc_timestamp(value.get(key)) for key in timestamp_keys},
        **{key: _mqtt_nonnegative_number(value.get(key)) for key in duration_keys},
        **{key: _mqtt_signed_timing_seconds(value.get(key)) for key in signed_duration_keys},
        "record_count": _mqtt_nonnegative_int(value.get("record_count"), maximum=100000),
    }


def _sanitize_mqtt_phase_cohort_reconciliation(value):
    """Allowlist count-only cohort evidence; never export message IDs."""
    phases = ("historical_backlog", "mqtt_comparison", "broker_recovery", "http_comparison")
    count_keys = (
        "cohort_count", "generated_count", "source_read_count", "attempted_count",
        "gateway_application_ack_count", "gateway_acknowledged_count",
        "persisted_telemetry_count", "receipt_count", "duplicate_telemetry_rows",
        "duplicate_receipt_rows", "cohort_pending_count", "cohort_error_count",
        "queue_pending_count",
    )
    result = {}
    for phase in phases:
        item = value.get(phase) if isinstance(value, dict) else None
        if not isinstance(item, dict):
            result[phase] = None
            continue
        fingerprint = item.get("cohort_id_set_sha256")
        result[phase] = {
            "cohort_id_set_sha256": fingerprint if isinstance(fingerprint, str)
                and re.fullmatch(r"[0-9a-f]{64}", fingerprint) else None,
            **{key: _mqtt_nonnegative_int(item.get(key)) for key in count_keys},
            "require_source_read": item.get("require_source_read")
                if isinstance(item.get("require_source_read"), bool) else None,
            "elapsed_seconds": _mqtt_nonnegative_number(item.get("elapsed_seconds")),
            "deadline_seconds": _mqtt_nonnegative_number(item.get("deadline_seconds")),
            "passed": item.get("passed") if isinstance(item.get("passed"), bool) else None,
            "timing": _sanitize_mqtt_cohort_timing(item.get("timing")),
        }
    return result

def _sanitize_mqtt_startup_diagnostic(startup, *, include_preflight_codes=False):
    if not isinstance(startup, dict):
        return None
    category, stage = startup.get("category"), startup.get("stage")
    exception_class = startup.get("exception_class")
    line_count = startup.get("line_count")
    frames = startup.get("traceback_frames")
    safe_frames = [{"function": frame.get("function"), "line": frame.get("line")}
        for frame in (frames[:8] if isinstance(frames, list) else [])
        if isinstance(frame, dict)
        and isinstance(frame.get("function"), str)
        and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", frame["function"])
        and type(frame.get("line")) is int and 0 <= frame["line"] <= 100000]
    return {
        "category": category if include_preflight_codes and isinstance(category, str)
            and category in PHASE252_MQTT_API_STARTUP_CATEGORIES else None,
        "stage": stage if include_preflight_codes and isinstance(stage, str)
            and stage in PHASE252_MQTT_API_STARTUP_STAGES else None,
        "exception_class": exception_class if isinstance(exception_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class) else None,
        "traceback_seen": startup.get("traceback_seen")
            if isinstance(startup.get("traceback_seen"), bool) else None,
        "error_line_seen": startup.get("error_line_seen")
            if isinstance(startup.get("error_line_seen"), bool) else None,
        "line_count": line_count if type(line_count) is int and 0 <= line_count <= 100000 else None,
        "traceback_frames": safe_frames,
    }


def _sanitize_mqtt_runner_startup_diagnostic(startup):
    if not isinstance(startup, dict):
        return None
    stage = startup.get("stage")
    exception_class = startup.get("exception_class")
    missing_module = startup.get("missing_internal_module")
    function = startup.get("source_function")
    source_line = startup.get("source_line")
    tested_commit = startup.get("tested_commit")
    github_run_id = startup.get("github_run_id")
    attempt = startup.get("github_run_attempt")
    return {
        "stage": stage if isinstance(stage, str)
            and stage in PHASE252_MQTT_STARTUP_DIAGNOSTIC_STAGES else None,
        "exception_class": exception_class if isinstance(exception_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", exception_class) else None,
        "missing_internal_module": missing_module if isinstance(missing_module, str)
            and missing_module in PHASE252_MQTT_INTERNAL_MODULE_NAMES else None,
        "source_function": function if isinstance(function, str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", function) else None,
        "source_line": source_line if type(source_line) is int and 0 <= source_line <= 100000 else None,
        "workload_started": startup.get("workload_started")
            if isinstance(startup.get("workload_started"), bool) else None,
        "cleanup_attempted": startup.get("cleanup_attempted")
            if isinstance(startup.get("cleanup_attempted"), bool) else None,
        "cleanup_succeeded": startup.get("cleanup_succeeded")
            if isinstance(startup.get("cleanup_succeeded"), bool) else None,
        "tested_commit": tested_commit if isinstance(tested_commit, str)
            and re.fullmatch(r"[0-9a-f]{40}", tested_commit) else None,
        "github_run_id": github_run_id if isinstance(github_run_id, str)
            and re.fullmatch(r"[0-9]{1,20}", github_run_id) else None,
        "github_run_attempt": attempt if type(attempt) is int and 1 <= attempt <= 100 else None,
    }


def _sanitize_mqtt_precommit_probe_diagnostic(value):
    """Allowlist count-only evidence for the held telemetry PUBACK polling gate."""
    if not isinstance(value, dict):
        return None
    status = value.get("status")
    return {
        "status": status if isinstance(status, str)
            and status in {"passed", "timeout", "interrupted", "unavailable", "invalid"} else None,
        "evidence_available": value.get("evidence_available")
            if isinstance(value.get("evidence_available"), bool) else None,
        "order_verified": value.get("order_verified")
            if isinstance(value.get("order_verified"), bool) else None,
        "outbox_pending": value.get("outbox_pending")
            if isinstance(value.get("outbox_pending"), bool) else None,
        "waited_seconds": _mqtt_nonnegative_number(value.get("waited_seconds")),
        "sample_count": _mqtt_nonnegative_int(value.get("sample_count"), maximum=10000),
        **{key: _mqtt_nonnegative_int(value.get(key), maximum=1000000) for key in (
            "publish_started_count", "broker_puback_count", "application_ack_event_count",
            "valid_ack_event_count", "sqlite_ack_commit_event_count")},
    }


def sanitize_gateway_mqtt(raw, requested=False):
    """Strict field allowlist for Phase 2.5.2 MQTT reports from isolated or protected runs."""
    if not isinstance(raw, dict):
        return {"status": "report missing" if requested else "not selected",
                "profile_selected": bool(requested), "passed": False if requested else None,
                "failure_category": "report_missing" if requested else None,
                "failed_conditions": ["mqtt_report_missing"] if requested else [],
                "phase_cohort_reconciliation": {key: None for key in (
                    "historical_backlog", "mqtt_comparison", "broker_recovery", "http_comparison")},
                "cleanup_attempted": None, "cleanup_succeeded": None}
    clean = {"profile_selected": bool(requested)}
    for key in ("schema_version", "independent_source_count", "durable_enqueue_count", "attempted_count",
                "application_ack_count", "telemetry_count", "receipt_count", "sampled_source_count",
                "seeded_historical_count", "historical_seed_count", "machine_count",
                "configured_sample_interval_seconds", "steady_workload_duration_seconds",
                "live_source_ids_during_history", "historical_acks_during_live_window", "broker_outage_seconds",
                "missing_ids", "unknown_ids", "unexpected_ids", "unexpected_receipt_ids",
                "duplicate_telemetry_rows", "duplicate_receipt_rows", "unresolved_ids",
                "unexplained_sqlstate_error_count", "duration_seconds", "historical_ack_throughput_per_second",
                "backlog_recovery_seconds", "retries", "attempt_events", "transport_error_count",
                "rejected_message_count", "sqlite_bytes", "sqlite_wal_bytes"):
        value = raw.get(key)
        if type(value) is int and value >= 0:
            clean[key] = value
        elif (key in {"steady_workload_duration_seconds", "broker_outage_seconds", "duration_seconds",
                      "historical_ack_throughput_per_second", "backlog_recovery_seconds"}
              and _safe_number(value) is not None and _safe_number(value) >= 0):
            clean[key] = _safe_number(value)
        else:
            clean[key] = None
    for key in ("test", "profile", "status", "failure_category", "tested_commit", "run_id",
                "github_run_id", "github_run_attempt", "sqlite_integrity", "real_supabase_validation_status"):
        value = raw.get(key)
        if key == "test":
            clean[key] = "phase252_gateway_mqtt"
        elif key == "profile":
            clean[key] = value if value == "phase252_gateway_mqtt" else "other"
        elif key == "status":
            clean[key] = value if value in {"passed", "failed", "blocked", "running"} else "other"
        elif key == "failure_category":
            clean[key] = value if isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_:-]{1,100}", value) else None
        elif key == "tested_commit":
            clean[key] = value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value) else None
        elif key == "run_id":
            clean[key] = value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{12,32}", value) else None
        elif key == "github_run_id":
            clean[key] = value if isinstance(value, str) and re.fullmatch(r"[0-9]{1,20}", value) else None
        elif key == "github_run_attempt":
            try:
                attempt = int(value)
            except (TypeError, ValueError):
                attempt = 0
            clean[key] = attempt if 1 <= attempt <= 100 else None
        elif key == "sqlite_integrity":
            clean[key] = value if value in {"ok", "failed"} else None
        elif key == "real_supabase_validation_status":
            clean[key] = value if value in {"unverified_pending_owner_run", "owner_run_passed_reviewed"} else "unverified_pending_owner_run"
    for key in ("passed", "workload_started", "historical_manifest_unique", "sampled_and_historical_disjoint",
                "outage_sampling_continued", "broker_restart_reconnected", "sender_operational_after_recoverable_failure",
                "broker_session_loss_recovered", "same_file_gateway_restart_recovered",
                "puback_without_commit_kept_sqlite_pending", "commit_without_application_ack_kept_sqlite_pending",
                "same_id_retry_after_withheld_ack", "delete_only_after_valid_application_ack",
                "duplicate_delivery_idempotent", "out_of_order_kept_latest_snapshot",
                "tenant_isolation_proven", "unauthorized_publication_rejected", "forged_ack_rejected",
                "retained_message_rejected", "invalid_credentials_rejected", "untrusted_tls_rejected",
                "payload_identity_mismatch_rejected", "security_acl_passed", "retained_ack_publish_denied",
                "sender_lifecycle_healthy", "snapshots_match_latest_source",
                "graceful_shutdown", "scoped_cleanup_succeeded", "secret_free"):
        clean[key] = raw.get(key) if isinstance(raw.get(key), bool) else None
    for key in ("cleanup_attempted", "cleanup_succeeded"):
        clean[key] = raw.get(key) if isinstance(raw.get(key), bool) else None
    failures = raw.get("failed_conditions")
    clean["failed_conditions"] = [item if isinstance(item, str) and re.fullmatch(r"[a-zA-Z0-9_:-]{1,100}", item)
                                   else "other" for item in failures[:60]] if isinstance(failures, list) else []
    queue = raw.get("final_queue_measurements")
    clean["final_queue_measurements"] = {key: (queue.get(key) if type(queue.get(key)) is int and queue[key] >= 0 else None)
        for key in PHASE252_MQTT_QUEUE_KEYS} if isinstance(queue, dict) else {key: None for key in PHASE252_MQTT_QUEUE_KEYS}
    witness = raw.get("initial_witness_evidence")
    witness = witness if isinstance(witness, dict) else {}
    witness_fingerprint = witness.get("witness_id_set_sha256")
    clean["initial_witness_evidence"] = {
        **{key: _mqtt_nonnegative_int(witness.get(key)) for key in (
            "witness_count", "gateway_application_ack_count", "sqlite_acknowledged_count",
            "persisted_telemetry_count", "persisted_receipt_count", "outbound_pending_count",
            "duplicate_telemetry_rows", "duplicate_receipt_rows")},
        **{key: witness.get(key) if isinstance(witness.get(key), bool) else None for key in (
            "all_gateway_application_acked", "all_sqlite_acknowledged", "all_persisted",
            "all_receipts_present")},
        "witness_id_set_sha256": witness_fingerprint if isinstance(witness_fingerprint, str)
            and re.fullmatch(r"[0-9a-f]{64}", witness_fingerprint) else None,
    }
    clean["initial_queue_drain_evidence"] = _sanitize_mqtt_drain_evidence(
        raw.get("initial_queue_drain_evidence"))
    clean["initial_delivery_readiness"] = _sanitize_mqtt_initial_delivery_readiness(
        raw.get("initial_delivery_readiness"))
    clean["remote_latency_readiness_recovery"] = _sanitize_mqtt_remote_latency_readiness_recovery(
        raw.get("remote_latency_readiness_recovery"))
    clean["history_seed_timing"] = _sanitize_mqtt_history_seed_timing(
        raw.get("history_seed_timing"))
    clean["phase_cohort_reconciliation"] = _sanitize_mqtt_phase_cohort_reconciliation(
        raw.get("phase_cohort_reconciliation"))
    clean["failure_time_queue_measurements"] = _sanitize_mqtt_queue_diagnostic(
        raw.get("failure_time_queue_measurements"))
    clean["failure_time_sender_health"] = _sanitize_mqtt_sender_progress(
        raw.get("failure_time_sender_health"))
    clean["failure_time_consumer_state"] = _sanitize_mqtt_consumer_diagnostic(
        raw.get("failure_time_consumer_state"))
    clean["failure_time_paho_summary"] = _sanitize_mqtt_paho_summary(
        raw.get("failure_time_paho_summary"))
    retry_categories = raw.get("failure_time_retry_categories")
    clean["failure_time_retry_categories"] = ({key: _mqtt_nonnegative_int(value)
        for key, value in list(retry_categories.items())[:16]
        if isinstance(key, str) and key in PHASE252_MQTT_SAFE_RETRY_CATEGORIES
            and _mqtt_nonnegative_int(value) is not None}
        if isinstance(retry_categories, dict) else None)
    clean["queue_after_source_stop"] = _sanitize_mqtt_queue_diagnostic(
        raw.get("queue_after_source_stop"))
    clean["queue_after_drain"] = _sanitize_mqtt_queue_diagnostic(raw.get("queue_after_drain"))
    clean["queue_after_graceful_shutdown"] = _sanitize_mqtt_queue_diagnostic(
        raw.get("queue_after_graceful_shutdown"))
    clean["sender_after_source_stop"] = _sanitize_mqtt_shutdown_sender(
        raw.get("sender_after_source_stop"))
    clean["sender_after_graceful_shutdown"] = _sanitize_mqtt_shutdown_sender(
        raw.get("sender_after_graceful_shutdown"))
    progress = raw.get("gateway_shutdown_progress")
    progress = progress if isinstance(progress, dict) else {}
    shutdown_reason = progress.get("shutdown_reason")
    safe_shutdown_reasons = {"normal_exit", "mqtt_sender_fatal", "signal_sigint", "signal_sigterm"}
    clean["gateway_shutdown_progress"] = {
        "shutdown_reason": shutdown_reason if isinstance(shutdown_reason, str)
            and (shutdown_reason in safe_shutdown_reasons or re.fullmatch(r"signal_[a-z]{2,16}", shutdown_reason)) else None,
        "queue_after_source_stop": _sanitize_mqtt_queue_diagnostic(progress.get("queue_after_source_stop")),
        "queue_after_drain": _sanitize_mqtt_queue_diagnostic(progress.get("queue_after_drain")),
        "sender_after_source_stop": _sanitize_mqtt_shutdown_sender(progress.get("sender_after_source_stop")),
        "mqtt_transport_metrics": _sanitize_mqtt_transport_diagnostic(progress.get("mqtt_transport_metrics")),
        "mqtt_sender_lifecycle": _sanitize_mqtt_sender_lifecycle(progress.get("mqtt_sender_lifecycle")),
        "mqtt_sender_healthy": progress.get("mqtt_sender_healthy")
            if isinstance(progress.get("mqtt_sender_healthy"), bool) else None,
        "drain_timed_out": progress.get("drain_timed_out")
            if isinstance(progress.get("drain_timed_out"), bool) else None,
    }
    checks = raw.get("id_set_reconciliation")
    allowed_checks = ("source_equals_durable_enqueue", "durable_enqueue_equals_attempted",
        "attempted_equals_application_ack", "application_ack_equals_persisted_telemetry",
        "persisted_telemetry_equals_receipts", "no_missing_ids", "no_unexpected_ids",
        "no_unexpected_receipt_ids", "no_duplicate_telemetry_ids", "no_duplicate_receipt_ids",
        "no_unresolved_ids")
    clean["id_set_reconciliation"] = {key: checks.get(key) if isinstance(checks, dict) and isinstance(checks.get(key), bool) else None
        for key in allowed_checks}
    fingerprints = raw.get("id_set_fingerprints")
    clean["id_set_fingerprints"] = {key: value for key, value in (fingerprints.items() if isinstance(fingerprints, dict) else [])
        if key in {"source", "durable_enqueue", "attempted", "application_ack", "telemetry", "receipts"}
        and isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)}
    scenarios = raw.get("scenario_results")
    clean["scenario_results"] = {}
    for key in PHASE252_MQTT_SCENARIOS:
        item = scenarios.get(key) if isinstance(scenarios, dict) else None
        clean["scenario_results"][key] = {"status": item.get("status") if isinstance(item, dict)
            and item.get("status") in {"passed", "failed", "blocked", "running"} else "missing",
            "duration_seconds": _safe_number(item.get("duration_seconds")) if isinstance(item, dict) else None}
    clean["measurements"] = {key: _sanitize_mqtt_metric((raw.get("measurements") or {}).get(key))
        for key in PHASE252_MQTT_MEASUREMENTS}
    populations = raw.get("latency_populations_ms")
    clean["latency_populations_ms"] = {key: _sanitize_mqtt_metric(populations.get(key) if isinstance(populations, dict) else None)
        for key in ("backlog_free_source_to_application_ack_ms", "recovery_period_new_source_to_application_ack_ms",
                    "offline_origin_recovery_to_application_ack_ms")}
    comparison = raw.get("equivalent_steady_state_comparison")
    if isinstance(comparison, dict):
        workload = comparison.get("equivalent_workload")
        clean["equivalent_steady_state_comparison"] = {
            "performed": comparison.get("performed") is True,
            "comparable_conditions_verified": comparison.get("comparable_conditions_verified") is True,
            "winner_claimed": comparison.get("winner_claimed") is True,
            "equivalent_workload": {key: workload.get(key) is True for key in (
                "same_opcua_simulator", "same_machine_set", "same_poll_interval",
                "same_api_postgresql_pool", "same_gateway_build_and_sqlite_audit", "same_steady_window_duration")}
                if isinstance(workload, dict) else {},
            "mqtt": {key: (_sanitize_mqtt_metric(value) if key in {"source_to_application_ack_ms", "cpu_percent", "rss_bytes"}
                else value if type(value) is int and value >= 0 else None)
                for key, value in (comparison.get("mqtt") or {}).items()
                if key in {"source_to_application_ack_ms", "cpu_percent", "rss_bytes",
                    "publish_message_count", "source_message_count"}},
            "http": {key: (_sanitize_mqtt_metric(value) if key in {"source_to_http_ack_ms", "cpu_percent", "rss_bytes"}
                else value if type(value) is int and value >= 0 else None)
                for key, value in (comparison.get("http") or {}).items()
                if key in {"source_to_http_ack_ms", "cpu_percent", "rss_bytes",
                    "http_request_count", "source_message_count"}},
        }
    else:
        clean["equivalent_steady_state_comparison"] = None
    pool = raw.get("connection_budget")
    pool_keys = ("role_limit", "api_pool_size", "max_overflow", "reserved_connections",
        "planned_total_with_reserve", "peak_runtime_sessions", "runtime_session_sample_count",
        "runtime_session_monitor_error_count", "peak_checked_out_connections",
        "api_process_count", "gateway_direct_database_clients")
    clean["connection_budget"] = ({key: pool.get(key) if type(pool.get(key)) is int and pool[key] >= 0 else None
        for key in pool_keys} if isinstance(pool, dict) else None)
    if isinstance(clean["connection_budget"], dict):
        clean["connection_budget"]["shared_api_mqtt_engine"] = pool.get("shared_api_mqtt_engine") is True
    clean["runtime_connection_ownership"] = _sanitize_numeric_tree(raw.get("runtime_connection_ownership"))
    sqlstates = raw.get("database_sqlstate_summary")
    safe_categories = {"connection_failure", "pool_timeout", "database_authentication_failure",
        "database_operational_error", "unexpected_application_error", "postgres_connection_limit",
        "deadlock", "serialization_failure", "lock_timeout", "integrity_violation", "statement_timeout"}
    clean["database_sqlstate_summary"] = {
        "failure_event_count": sqlstates.get("failure_event_count")
            if isinstance(sqlstates, dict) and type(sqlstates.get("failure_event_count")) is int
            and sqlstates["failure_event_count"] >= 0 else None,
        "sqlstate_counts": {key: value for key, value in
            (sqlstates.get("sqlstate_counts", {}).items() if isinstance(sqlstates, dict)
                and isinstance(sqlstates.get("sqlstate_counts"), dict) else [])
            if isinstance(key, str) and re.fullmatch(r"[0-9A-Z]{5}", key)
                and type(value) is int and value >= 0},
        "error_category_counts": {key: value for key, value in
            (sqlstates.get("error_category_counts", {}).items() if isinstance(sqlstates, dict)
                and isinstance(sqlstates.get("error_category_counts"), dict) else [])
            if key in safe_categories and type(value) is int and value >= 0},
    }
    sender = raw.get("sender_health_evidence")
    sender = sender if isinstance(sender, dict) else {}
    clean["sender_health_evidence"] = {
        "metric_sample_count": sender.get("metric_sample_count")
            if type(sender.get("metric_sample_count")) is int and sender["metric_sample_count"] >= 0 else None,
        "healthy": sender.get("healthy") if isinstance(sender.get("healthy"), bool) else None,
        "send_calls": sender.get("send_calls") if type(sender.get("send_calls")) is int and sender["send_calls"] >= 0 else None,
        "successful_send_calls": sender.get("successful_send_calls")
            if type(sender.get("successful_send_calls")) is int and sender["successful_send_calls"] >= 0 else None,
        "application_ack_progress": sender.get("application_ack_progress")
            if type(sender.get("application_ack_progress")) is int
                and 0 <= sender["application_ack_progress"] <= 1_000_000_000 else None,
        "acknowledged_messages": sender.get("acknowledged_messages")
            if type(sender.get("acknowledged_messages")) is int and sender["acknowledged_messages"] >= 0 else None,
        "network_loop_alive": sender.get("network_loop_alive") if isinstance(sender.get("network_loop_alive"), bool) else None,
        "sender_task_alive": sender.get("sender_task_alive") if isinstance(sender.get("sender_task_alive"), bool) else None,
        "last_exception_class": sender.get("last_exception_class")
            if isinstance(sender.get("last_exception_class"), str)
                and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", sender["last_exception_class"]) else None,
    }
    paho = raw.get("paho_failure_summary")
    paho = paho if isinstance(paho, dict) else {}
    code_rows = paho.get("paho_return_codes")
    exception_rows = paho.get("exception_classes")
    safe_paho_symbols = {"ACL_DENIED", "AGAIN", "AUTH", "CONN_LOST", "CONN_REFUSED",
        "ERRNO", "INVAL", "KEEPALIVE", "NOMEM", "NOT_FOUND", "NOT_SUPPORTED",
        "NO_CONN", "PAYLOAD_SIZE", "PROTOCOL", "QUEUE_SIZE", "SUCCESS", "TLS", "UNKNOWN"}
    clean["paho_failure_summary"] = {
        "failure_event_count": paho.get("failure_event_count")
            if type(paho.get("failure_event_count")) is int and paho["failure_event_count"] >= 0 else None,
        "recoverable_event_count": paho.get("recoverable_event_count")
            if type(paho.get("recoverable_event_count")) is int and paho["recoverable_event_count"] >= 0 else None,
        "paho_return_codes": [{"code": item.get("code"),
            "symbol": item.get("symbol"), "count": item.get("count")}
            for item in (code_rows[:32] if isinstance(code_rows, list) else [])
            if isinstance(item, dict) and type(item.get("code")) is int and 0 <= item["code"] <= 255
                and type(item.get("count")) is int and item["count"] >= 0
                and (item.get("symbol") is None or isinstance(item.get("symbol"), str)
                    and item["symbol"] in safe_paho_symbols)],
        "exception_classes": [item for item in (exception_rows[:32] if isinstance(exception_rows, list) else [])
            if isinstance(item, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", item)],
    }
    clean["transport_errors"] = _sanitize_numeric_tree(raw.get("transport_errors"))
    clean["resource_measurements"] = _sanitize_numeric_tree(raw.get("resource_measurements"))
    clean["broker_recovery"] = _sanitize_numeric_tree(raw.get("broker_recovery"))
    clean["protocol_probe_reconciliation"] = _sanitize_numeric_tree(raw.get("protocol_probe_reconciliation"))
    forged_probe = raw.get("forged_ack_probe_diagnostic")
    forged_probe = forged_probe if isinstance(forged_probe, dict) else {}
    forged_status = forged_probe.get("status")
    forged_reason = forged_probe.get("failure_reason")
    forged_exception = forged_probe.get("publisher_exception_class")
    clean["forged_ack_probe_diagnostic"] = {
        "status": forged_status if isinstance(forged_status, str)
            and forged_status in {"passed", "failed", "timeout", "invalid"} else None,
        "broker_puback_observed": (forged_probe.get("broker_puback_observed")
            if isinstance(forged_probe.get("broker_puback_observed"), bool) else None),
        "failure_reason": forged_reason if isinstance(forged_reason, str) and forged_reason in {
            "publisher_returned_false", "publisher_exception"} else None,
        "publisher_exception_class": (forged_exception if isinstance(forged_exception, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", forged_exception) else None),
        "waited_seconds": _mqtt_nonnegative_number(forged_probe.get("waited_seconds")),
    } if isinstance(raw.get("forged_ack_probe_diagnostic"), dict) else None
    clean["precommit_probe_diagnostic"] = _sanitize_mqtt_precommit_probe_diagnostic(
        raw.get("precommit_probe_diagnostic"))
    failure_code = raw.get("failure_code")
    clean["failure_code"] = (failure_code if isinstance(failure_code, str)
        and failure_code in PHASE252_MQTT_FAILURE_CODES else None)
    failure_stage = raw.get("failure_stage")
    clean["failure_stage"] = (failure_stage if isinstance(failure_stage, str)
        and failure_stage in PHASE252_MQTT_FAILURE_STAGES else None)
    clean["startup_diagnostic"] = _sanitize_mqtt_runner_startup_diagnostic(
        raw.get("startup_diagnostic"))
    clean["api_process_alive_at_failure"] = (
        raw.get("api_process_alive_at_failure")
        if isinstance(raw.get("api_process_alive_at_failure"), bool) else None)
    clean["gateway_process_present_at_failure"] = (
        raw.get("gateway_process_present_at_failure")
        if isinstance(raw.get("gateway_process_present_at_failure"), bool) else None)
    clean["gateway_process_alive_at_failure"] = (
        raw.get("gateway_process_alive_at_failure")
        if isinstance(raw.get("gateway_process_alive_at_failure"), bool) else None)
    process_returncode = raw.get("api_process_returncode_at_failure")
    clean["api_process_returncode_at_failure"] = (
        process_returncode if type(process_returncode) is int and -255 <= process_returncode <= 255 else None)
    clean["api_startup_diagnostic"] = _sanitize_mqtt_startup_diagnostic(
        raw.get("api_startup_diagnostic"), include_preflight_codes=True)
    clean["gateway_startup_diagnostic"] = _sanitize_mqtt_startup_diagnostic(
        raw.get("gateway_startup_diagnostic"))
    clean["gateway_failure_diagnostic"] = _sanitize_mqtt_startup_diagnostic(
        raw.get("gateway_failure_diagnostic"))
    clean["gateway_process_returncode_at_failure"] = (
        raw.get("gateway_process_returncode_at_failure")
        if type(raw.get("gateway_process_returncode_at_failure")) is int
        and -255 <= raw["gateway_process_returncode_at_failure"] <= 255 else None)
    steady = raw.get("steady_window_diagnostic")
    steady = steady if isinstance(steady, dict) else {}
    clean["steady_window_diagnostic"] = {
        "manifest_read_succeeded": steady.get("manifest_read_succeeded")
            if isinstance(steady.get("manifest_read_succeeded"), bool) else None,
        **{key: steady.get(key) if type(steady.get(key)) is int and 0 <= steady[key] <= 1000000 else None
            for key in ("manifest_row_count", "timestamped_source_read_count",
                        "source_reads_since_history_enqueue", "source_reads_during_steady_window")},
        "latest_source_read_age_seconds": (
            _safe_number(steady.get("latest_source_read_age_seconds"))
            if _safe_number(steady.get("latest_source_read_age_seconds")) is not None
            and _safe_number(steady.get("latest_source_read_age_seconds")) >= 0 else None),
    }
    cleanup_category = raw.get("cleanup_failure_category")
    safe_cleanup_classes = {
        "AssertionError", "ConnectionError", "IntegrityError", "InterfaceError",
        "OperationalError", "ProgrammingError", "RuntimeError", "TimeoutError",
        "OSError", "ValueError"}
    clean["cleanup_failure_category"] = (cleanup_category
        if isinstance(cleanup_category, str) and cleanup_category in safe_cleanup_classes else None)
    cleanup_stage = raw.get("cleanup_failure_stage")
    clean["cleanup_failure_stage"] = (cleanup_stage if isinstance(cleanup_stage, str) and cleanup_stage in {
        "record_history_ids", "read_mqtt_manifest", "record_mqtt_ids", "read_http_manifest",
        "record_http_ids", "record_probe_ids", "database_cleanup", "dispose_cleanup_engine"} else None)
    cleanup_code = raw.get("cleanup_failure_code")
    cleanup_suffix_code = bool(isinstance(cleanup_code, str) and re.fullmatch(
        r"disposable_cleanup_(?:failed|health_snapshot_failed)_[A-Za-z][A-Za-z0-9_]{0,63}", cleanup_code))
    clean["cleanup_failure_code"] = (cleanup_code if isinstance(cleanup_code, str)
        and (cleanup_code in PHASE252_MQTT_CLEANUP_FAILURE_CODES or cleanup_suffix_code) else None)
    shutdown = raw.get("shutdown_components")
    shutdown = shutdown if isinstance(shutdown, dict) else {}

    def sanitize_stop_result(value):
        if not isinstance(value, dict):
            return None
        code = value.get("exit_code")
        return {
            "exit_code": code if type(code) is int and -255 <= code <= 255 else None,
            "graceful": value.get("graceful") if isinstance(value.get("graceful"), bool) else None,
            "timed_out": value.get("timed_out") if isinstance(value.get("timed_out"), bool) else None,
        }

    clean["shutdown_components"] = {
        "mqtt_gateways": [sanitize_stop_result(value) for value in
            (shutdown.get("mqtt_gateways")[:4]
                if isinstance(shutdown.get("mqtt_gateways"), list) else [])
            if isinstance(value, dict)],
        "http_gateway": sanitize_stop_result(shutdown.get("http_gateway")),
        "api_exit_code": (shutdown.get("api_exit_code")
            if type(shutdown.get("api_exit_code")) is int
            and -255 <= shutdown["api_exit_code"] <= 255 else None),
        "api_lifespan_shutdown_complete": (shutdown.get("api_lifespan_shutdown_complete")
            if isinstance(shutdown.get("api_lifespan_shutdown_complete"), bool) else None),
        "api_graceful": (shutdown.get("api_graceful")
            if isinstance(shutdown.get("api_graceful"), bool) else None),
        "simulator_stopped": (shutdown.get("simulator_stopped")
            if isinstance(shutdown.get("simulator_stopped"), bool) else None),
    }
    readiness = raw.get("api_readiness")
    readiness = readiness if isinstance(readiness, dict) else {}
    status_keys = ("health_http_status", "mqtt_health_http_status")
    bool_keys = ("mqtt_enabled", "mqtt_connected", "network_loop_alive",
        "shared_api_mqtt_engine", "runtime_sessions_available")
    count_keys = ("worker_count", "workers_alive", "runtime_role_session_count")
    clean["api_readiness"] = {
        **{key: readiness.get(key) if type(readiness.get(key)) is int
            and 100 <= readiness[key] <= 599 else None for key in status_keys},
        **{key: readiness.get(key) if isinstance(readiness.get(key), bool) else None
            for key in bool_keys},
        **{key: readiness.get(key) if type(readiness.get(key)) is int
            and 0 <= readiness[key] <= 100000 else None for key in count_keys},
        "connect_reason_code": readiness.get("connect_reason_code")
            if type(readiness.get("connect_reason_code")) is int
            and 0 <= readiness["connect_reason_code"] <= 255 else None,
        "subscribe_reason_codes": [code for code in
            (readiness.get("subscribe_reason_codes")[:8]
                if isinstance(readiness.get("subscribe_reason_codes"), list) else [])
            if type(code) is int and 0 <= code <= 255],
        "last_exception_class": readiness.get("last_exception_class")
            if isinstance(readiness.get("last_exception_class"), str)
            and readiness.get("last_exception_class") in {
                "ConnectError", "ConnectTimeout", "PoolTimeout", "ReadTimeout", "RemoteProtocolError",
                "RuntimeError", "TimeoutError", "ValueError", "other"} else None,
    }
    return clean


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--benchmark")
    parser.add_argument("--auth")
    parser.add_argument("--browser")
    parser.add_argument("--opcua-e2e")
    parser.add_argument("--opcua-e2e-requested", action="store_true")
    parser.add_argument("--gateway-backlog")
    parser.add_argument("--gateway-backlog-requested", action="store_true")
    parser.add_argument("--gateway-offline-recovery")
    parser.add_argument("--gateway-offline-recovery-requested", action="store_true")
    parser.add_argument("--gateway-soak")
    parser.add_argument("--gateway-soak-requested", action="store_true")
    parser.add_argument("--gateway-mqtt")
    parser.add_argument("--gateway-mqtt-requested", action="store_true")
    parser.add_argument("--benchmark-requested", action="store_true")
    parser.add_argument("--burst-diagnostic-requested", action="store_true")
    parser.add_argument("--auth-requested", action="store_true")
    parser.add_argument("--browser-requested", action="store_true")
    parser.add_argument("--workflow-status", required=True, choices=("success", "failure", "blocked", "cancelled"))
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--started-at-file")
    parser.add_argument("--preflight-passed-file")
    parser.add_argument("--api-diagnostics", help="Bounded JSONL from the API process; only allowlisted values enter reports")
    parser.add_argument("--connection-budget", help="Read-only numeric runtime-role budget report from cloud preflight")
    args = parser.parse_args()
    if args.burst_diagnostic_requested and (args.benchmark_requested or args.opcua_e2e_requested):
        parser.error("The burst-only diagnostic cannot share a run with full benchmark or OPC UA fixture writes.")
    benchmark, auth, browser, opcua_e2e, gateway_backlog, gateway_offline_recovery, gateway_soak, gateway_mqtt = (load(args.benchmark), load(args.auth),
        load(args.browser), load(args.opcua_e2e), load(args.gateway_backlog), load(args.gateway_offline_recovery), load(args.gateway_soak), load(args.gateway_mqtt))
    sanitized_benchmark = sanitize_benchmark(benchmark)
    api_database_diagnostics = sanitize_api_database_diagnostics(args.api_diagnostics)
    connection_budget = sanitize_connection_budget(args.connection_budget)
    sanitized_auth = {key: auth[key] for key in AUTH_KEYS if auth and key in auth}
    sanitized_browser = {key: browser[key] for key in BROWSER_KEYS if browser and key in browser}
    sanitized_e2e = {key: opcua_e2e[key] for key in E2E_KEYS if opcua_e2e and key in E2E_KEYS and key in opcua_e2e}
    sanitized_gateway_backlog = sanitize_gateway_backlog(gateway_backlog)
    sanitized_gateway_offline_recovery = sanitize_gateway_offline_recovery(
        gateway_offline_recovery, requested=args.gateway_offline_recovery_requested)
    sanitized_gateway_soak = sanitize_gateway_soak(gateway_soak,
        requested=args.gateway_soak_requested)
    sanitized_gateway_mqtt = sanitize_gateway_mqtt(gateway_mqtt,
        requested=args.gateway_mqtt_requested)
    if opcua_e2e is not None:
        sanitized_e2e["shutdown_stages"] = sanitize_shutdown_stages(opcua_e2e.get("shutdown_stages"))
        failure_stage = opcua_e2e.get("shutdown_failure_stage")
        sanitized_e2e["shutdown_failure_stage"] = failure_stage if failure_stage in SHUTDOWN_STAGE_KEYS else None
    benchmark_report = sanitized_benchmark
    diagnostic_tested = benchmark is not None and benchmark.get("diagnostic_only") is True
    run_tested = benchmark is not None and not diagnostic_tested
    auth_tested = auth is not None
    browser_tested = browser is not None
    e2e_tested = opcua_e2e is not None
    gateway_backlog_tested = bool(gateway_backlog) and gateway_backlog.get("status") not in {"report missing", "not selected"}
    gateway_offline_recovery_tested = gateway_offline_recovery is not None
    recovery_reconciliation = sanitized_gateway_offline_recovery.get("durable_reconciliation") or {}
    gateway_soak_tested = gateway_soak is not None
    gateway_mqtt_tested = gateway_mqtt is not None
    preflight_passed = bool(args.preflight_passed_file and Path(args.preflight_passed_file).is_file())
    try:
        gateway_mqtt_validator_failures = (evaluate_mqtt_acceptance(gateway_mqtt)
            if gateway_mqtt_tested else [])
    except Exception:
        # The report writer is an independent acceptance boundary; malformed evidence fails closed.
        gateway_mqtt_validator_failures = ["independent_validator_error"]
    # Technical acceptance is evaluated during the protected run. Human review
    # occurs afterwards and must not be synthesized by the report generator.
    gateway_mqtt_acceptance_passed = (gateway_mqtt_tested and preflight_passed
        and not gateway_mqtt_validator_failures
        and sanitized_gateway_mqtt.get("profile") == "phase252_gateway_mqtt"
        and sanitized_gateway_mqtt.get("workload_started") is True
        and sanitized_gateway_mqtt.get("status") == "passed"
        and gateway_mqtt.get("passed") is True and gateway_mqtt.get("cleanup_succeeded") is True
        and gateway_mqtt.get("secret_free") is True and gateway_mqtt.get("sqlite_integrity") == "ok"
        and all(sanitized_gateway_mqtt.get("final_queue_measurements", {}).get(key) == 0
                for key in PHASE252_MQTT_QUEUE_KEYS)
        and all(sanitized_gateway_mqtt.get("scenario_results", {}).get(key, {}).get("status") == "passed"
                for key in PHASE252_MQTT_SCENARIOS))
    mqtt_duration_object = ({"duration_seconds": sanitized_gateway_mqtt.get("duration_seconds")}
        if gateway_mqtt_tested and sanitized_gateway_mqtt.get("duration_seconds") is not None else None)
    soak_counts = ("source_read_ids_count", "independent_manifest_ids_count", "durably_queued_ids_count",
        "attempted_ids_count",
        "acknowledged_ids_count", "sqlite_deleted_ids_count", "persisted_telemetry_ids_count",
        "persisted_receipt_ids_count")
    soak_generated = sanitized_gateway_soak.get("generated_ids_count")
    soak_interruptions = sanitized_gateway_soak.get("interruptions", [])
    soak_recoveries = sanitized_gateway_soak.get("recovery_proofs", [])
    soak_resources = _dict_or_empty(sanitized_gateway_soak.get("resource_report"))
    soak_resource_validation = _dict_or_empty(sanitized_gateway_soak.get("resource_measurement_validation"))
    soak_resource_performance = _dict_or_empty(soak_resource_validation.get("performance_criteria"))
    soak_resource_queue = _dict_or_empty(soak_resources.get("queue"))
    soak_resource_queue_availability = _dict_or_empty(soak_resource_queue.get("availability"))
    soak_sampling = _dict_or_empty(sanitized_gateway_soak.get("sampling_metrics"))
    soak_sampling_intervals = _dict_or_empty(soak_sampling.get("interval_seconds"))
    soak_sampling_delays = _dict_or_empty(soak_sampling.get("delay_ms"))
    soak_latency = _dict_or_empty(sanitized_gateway_soak.get("live_latency_populations_ms"))
    soak_healthy_latency = _dict_or_empty(soak_latency.get("healthy_source_read_to_ack"))
    soak_fault_latency = _dict_or_empty(soak_latency.get("interruption_origin_source_read_to_ack"))
    soak_queue_reconciliation = _dict_or_empty(sanitized_gateway_soak.get("queue_id_reconciliation"))
    soak_retry_populations = _dict_or_empty(sanitized_gateway_soak.get("retry_populations"))
    soak_retry_request_populations = _dict_or_empty(soak_retry_populations.get("request_count_by_population"))
    soak_proxy = _dict_or_empty(sanitized_gateway_soak.get("proxy"))
    soak_settlement = _dict_or_empty(sanitized_gateway_soak.get("settlement"))
    soak_shutdown = _dict_or_empty(sanitized_gateway_soak.get("gateway_shutdown"))
    soak_http_metrics = _dict_or_empty(sanitized_gateway_soak.get("http_metrics"))
    soak_http_latency = _dict_or_empty(soak_http_metrics.get("response_latency_ms"))
    soak_timing = _dict_or_empty(sanitized_gateway_soak.get("gateway_timing_aggregates"))
    soak_final_queue = _dict_or_empty(sanitized_gateway_soak.get("final_queue"))
    soak_acceptance_passed = (gateway_soak_tested
        and sanitized_gateway_soak.get("status") == "passed"
        and sanitized_gateway_soak.get("passed") is True
        and sanitized_gateway_soak.get("failure_category") is None
        and sanitized_gateway_soak.get("profile") == "long"
        and sanitized_gateway_soak.get("workload_started") is True
        and (_safe_number(sanitized_gateway_soak.get("generation_measured_seconds")) or 0) >= 3528
        and sanitized_gateway_soak.get("cleanup_attempted") is True
        and sanitized_gateway_soak.get("cleanup_succeeded") is True
        and not sanitized_gateway_soak.get("failed_conditions")
        and isinstance(soak_generated, int) and not isinstance(soak_generated, bool) and soak_generated > 0
        and all(sanitized_gateway_soak.get(key) == soak_generated for key in soak_counts)
        and all(sanitized_gateway_soak.get(key) == 0 for key in (
            "missing_ids_count", "unknown_ids_count", "duplicate_rows", "missing_receipt_ids_count",
            "unknown_receipt_ids_count", "missing_attempted_ids_count", "unknown_attempted_ids_count",
            "missing_acknowledged_ids_count", "unknown_acknowledged_ids_count", "unresolved_queue_ids_count",
            "source_read_manifest_mismatch_count"))
        and all(soak_queue_reconciliation.get(key) is True for key in (
            "generated_equals_source", "independent_manifest_matches_source", "attempted_equals_acknowledged",
            "acked_equals_persisted", "telemetry_equals_receipts"))
        and soak_settlement.get("settled") is True
        and sanitized_gateway_soak.get("snapshot_ordering_verified") is True
        and sanitized_gateway_soak.get("sqlite_integrity") == "ok"
        and sanitized_gateway_soak.get("sqlite_bytes") is not None
        and sanitized_gateway_soak.get("sqlite_wal_bytes") is not None
        and all(_safe_number(soak_final_queue.get(key)) == 0
                for key in ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed"))
        and sanitized_gateway_soak.get("source_reads_continue_during_fault") is True
        and soak_shutdown.get("graceful") is True
        and sanitized_gateway_soak.get("gateway_process_terminated_by_harness") is False
        and len(soak_interruptions) == 3 and len(soak_recoveries) == 3
        and all(item.get("requested_duration_seconds") == target
                and (_safe_number(item.get("blocked_requests")) or 0) > 0
                and (_safe_number(item.get("blocked_batches")) or 0) > 0
                and (_safe_number(item.get("blocked_messages")) or 0) > 0
                and (_safe_number(item.get("measured_duration_seconds")) or 0) >= target
                and _safe_number(item.get("queue_depth_at_start")) is not None
                and _safe_number(item.get("queue_depth_before_recovery")) is not None
                and _safe_number(item.get("queue_growth_during_fault")) is not None
                and (_safe_number(item.get("blocked_http_requests_per_second")) or 0) > 0
                and (_safe_number(item.get("blocked_batch_requests_per_second")) or 0) > 0
                and _safe_number(item.get("blocked_heartbeat_requests_per_second")) is not None
                for item, target in zip(soak_interruptions, (30, 120, 300)))
        and all(item.get("recovery_observed") is True
                and (_safe_number(item.get("healthy_window_observed_seconds")) or 0) >= 30
                for item in soak_recoveries)
        and sanitized_gateway_soak.get("resource_report_available") is True
        and soak_resource_validation.get("available") is True
        and _dict_or_empty(soak_resource_performance.get("post_drain_growth_zero")).get("passed") is True
        and _dict_or_empty(soak_resources.get("gateway")).get("availability") is True
        and _dict_or_empty(soak_resources.get("api")).get("availability") is True
        and all(soak_resource_queue_availability.get(key) is True
                for key in ("backlog_growth_during_generation", "drain_growth_after_generation_end", "post_drain_growth"))
        and all(_safe_number(soak_resource_queue.get(key)) is not None
                for key in ("backlog_growth_during_generation", "drain_growth_after_generation_end"))
        and _safe_number(soak_resource_queue.get("post_drain_growth")) == 0
        and soak_sampling.get("available") is True and soak_sampling.get("machine_count") == 3
        and _safe_number(soak_sampling.get("clock_anomaly_count")) == 0
        and _safe_number(soak_sampling_intervals.get("p95")) is not None
        and _safe_number(soak_sampling_delays.get("p95")) is not None
        and _positive_int(soak_http_latency.get("count"))
        and _safe_number(soak_timing.get("clock_or_stamp_anomaly_count")) == 0
        and soak_latency.get("populations_are_disjoint") is True
        and _positive_int(soak_healthy_latency.get("count"))
        and _positive_int(soak_fault_latency.get("count"))
        and all(_nonnegative_int(soak_retry_populations.get(key)) for key in (
            "retry_message_attempt_events", "unique_messages_retried", "attempted_message_ids",
            "http_batch_request_count", "healthy_forwarded_batch_count",
            "http_request_count_including_heartbeat", "heartbeat_request_count",
            "fault_http_response_count", "fault_batch_attempt_count", "fault_heartbeat_request_count",
            "fault_other_request_count", "fault_message_attempt_count"))
        and _nonnegative_int(soak_retry_request_populations.get("batch"))
        and _nonnegative_int(soak_retry_request_populations.get("heartbeat"))
        and _safe_number(soak_proxy.get("upstream_transport_error_count")) == 0
        and _safe_number(soak_proxy.get("upstream_http_error_count")) == 0)
    recovery_acceptance_passed = (gateway_offline_recovery_tested
        and sanitized_gateway_offline_recovery.get("status") == "passed"
        and sanitized_gateway_offline_recovery.get("passed") is True
        and sanitized_gateway_offline_recovery.get("workload_started") is True
        and sanitized_gateway_offline_recovery.get("workload_duration_seconds") is not None
        and sanitized_gateway_offline_recovery.get("cleanup_attempted") is True
        and sanitized_gateway_offline_recovery.get("cleanup_succeeded") is True
        and sanitized_gateway_offline_recovery.get("queue_empty") is True
        and recovery_reconciliation.get("matched") is True
        and all(sanitized_gateway_offline_recovery[key].get("status") == "passed"
                for key in RECOVERY_SCENARIOS))
    budget_blocked = (connection_budget.get("available") is True
        and connection_budget.get("within_role_limit") is False and benchmark is None
        and (args.burst_diagnostic_requested or args.benchmark_requested or args.opcua_e2e_requested))
    blocked_before_workload = {
        "status": "blocked_before_workload" if budget_blocked else "report_missing",
        "block_reason": "connection_budget_exceeded" if budget_blocked else None,
        "workload_started": False if budget_blocked else None,
        "selected_test_duration_seconds": 0 if budget_blocked else None,
        "generated_ids_count": None, "attempted_ids_count": None,
        "acknowledged_ids_count": None, "persisted_telemetry_ids_count": None,
        "persisted_receipt_ids_count": None, "confirmed_missing_ids_count": None,
        "unknown_unverified_ids_count": None, "lost_unaccounted_message_count": None,
        "http_errors": None, "retry": None, "cleanup_succeeded": None,
    }
    selected_checks_passed = args.workflow_status == "success" and (not args.benchmark_requested or
        (run_tested and benchmark_acceptance_passed(benchmark))) and (
        not args.burst_diagnostic_requested or (diagnostic_tested and burst_diagnostic_passed(benchmark))) and (
        not args.auth_requested or (auth_tested and auth.get("passed") is True)) and (
        not args.browser_requested or (browser_tested and browser.get("passed") is True)) and (
        not args.opcua_e2e_requested or (e2e_tested and opcua_e2e.get("e2e_passed", opcua_e2e.get("passed")) is True
            and opcua_e2e.get("message_id_integrity") is True and opcua_e2e.get("cleanup_succeeded") is True)) and (
        not args.gateway_backlog_requested or (gateway_backlog_tested and gateway_backlog.get("passed") is True)) and (
        not args.gateway_offline_recovery_requested or recovery_acceptance_passed) and (
        not args.gateway_soak_requested or soak_acceptance_passed) and (
        not args.gateway_mqtt_requested or gateway_mqtt_acceptance_passed)
    generated = (int(benchmark_report.get("total_generated_including_burst") or 0) if run_tested else
                 (int(sanitized_benchmark.get("total_generated_including_burst") or 0) if diagnostic_tested else
                  (int(opcua_e2e.get("total_generated_messages", 0)) if e2e_tested else
                   (int(sanitized_gateway_soak.get("generated_ids_count", 0)) if args.gateway_soak_requested else None))))
    recorded = (int(benchmark_report.get("inserted") or 0) if run_tested else
                (int(sanitized_benchmark.get("persisted_telemetry_ids_count") or 0) if diagnostic_tested else
                 (int(opcua_e2e.get("unique_telemetry_ids", 0)) if e2e_tested else
                  (int(sanitized_gateway_soak.get("persisted_telemetry_ids_count", 0)) if args.gateway_soak_requested else None))))
    failed_tests = []
    if args.workflow_status != "success" and not preflight_passed:
        failed_tests.append("workflow_or_preflight")
    if budget_blocked:
        failed_tests.append("connection_budget_exceeded_blocked_before_workload")
    if args.benchmark_requested and not run_tested and not budget_blocked: failed_tests.append("benchmark_report_missing")
    if args.burst_diagnostic_requested and not diagnostic_tested and not budget_blocked: failed_tests.append("burst_diagnostic_report_missing")
    if diagnostic_tested and not burst_diagnostic_passed(benchmark): failed_tests.append("burst_diagnostic_profile_incomplete")
    if args.auth_requested and not auth_tested: failed_tests.append("auth_report_missing")
    if args.browser_requested and not browser_tested: failed_tests.append("browser_report_missing")
    if args.opcua_e2e_requested and not e2e_tested: failed_tests.append("opcua_gateway_e2e_report_missing")
    if args.gateway_backlog_requested and not gateway_backlog_tested:
        failed_tests.append("gateway_backlog_report_missing")
    if gateway_backlog_tested and gateway_backlog.get("passed") is not True:
        failed_tests.append("gateway_backlog_e2e")
    if args.gateway_offline_recovery_requested and not gateway_offline_recovery_tested:
        failed_tests.append("gateway_offline_recovery_report_missing")
    if args.gateway_offline_recovery_requested and gateway_offline_recovery_tested and not recovery_acceptance_passed:
        failed_tests.append("gateway_offline_recovery")
    if args.gateway_soak_requested and not gateway_soak_tested:
        failed_tests.append("gateway_soak_report_missing")
    if args.gateway_soak_requested and gateway_soak_tested and not soak_acceptance_passed:
        failed_tests.append("gateway_soak_acceptance")
    if args.gateway_mqtt_requested and not gateway_mqtt_tested:
        failed_tests.append("gateway_mqtt_report_missing")
    if args.gateway_mqtt_requested and gateway_mqtt_tested and not gateway_mqtt_acceptance_passed:
        failed_tests.append("gateway_mqtt_acceptance")
    if e2e_tested and not (opcua_e2e.get("e2e_passed", opcua_e2e.get("passed"))
                           and opcua_e2e.get("message_id_integrity")):
        failed_tests.append("opcua_gateway_e2e")
        for condition in opcua_e2e.get("failed_conditions", []):
            if isinstance(condition, str) and condition.replace("_", "").isalnum():
                failed_tests.append(f"opcua_e2e:{condition[:80]}")
    if e2e_tested and opcua_e2e.get("cleanup_succeeded") is not True:
        failed_tests.append("opcua_scoped_cleanup")
    if run_tested and not (benchmark.get("message_id_integrity") and benchmark.get("cleanup_succeeded")):
        failed_tests.append("message_integrity_or_cleanup")
    if run_tested and (benchmark.get("database_reconciliation_available") is not True
        or benchmark.get("unknown_unverified_ids_count", 1) != 0
        or benchmark.get("unsent_ids_count", 1) != 0
        or benchmark.get("confirmed_missing_ids_count", 1) != 0):
        failed_tests.append("benchmark_id_reconciliation_incomplete")
    if run_tested and (benchmark.get("http_errors") or benchmark.get("unresolved_http_errors")
                       or benchmark.get("rejected")):
        failed_tests.append("telemetry_http_ingestion")
    if args.benchmark_requested and run_tested and not benchmark_acceptance_passed(benchmark):
        failed_tests.append("benchmark_acceptance_target")
    if auth_tested and not auth.get("passed"): failed_tests.append("auth_tenant_isolation")
    if browser_tested and not browser.get("passed"): failed_tests.append("playwright_browser_smoke")
    recovery_duration_object = ({"duration_seconds": sanitized_gateway_offline_recovery.get("workload_duration_seconds")}
        if gateway_offline_recovery_tested and sanitized_gateway_offline_recovery.get("workload_duration_seconds") is not None else None)
    soak_duration_object = ({"duration_seconds": sanitized_gateway_soak.get("generation_measured_seconds")}
        if gateway_soak_tested and sanitized_gateway_soak.get("generation_measured_seconds") is not None else None)
    durations = [float(item.get("duration_seconds", 0)) for item in
        (benchmark_report if run_tested else sanitized_benchmark if diagnostic_tested else None,
         auth, browser, opcua_e2e, gateway_backlog if gateway_backlog_tested else None,
         recovery_duration_object, soak_duration_object, mqtt_duration_object) if isinstance(item, dict)]
    ack = benchmark_report.get("api_ack_ms", {}) if run_tested else {}
    e2e_ack = sanitized_e2e if e2e_tested else {}
    workflow_elapsed = None
    if args.started_at_file and Path(args.started_at_file).is_file():
        try: workflow_elapsed = max(0, round(time.time() - float(Path(args.started_at_file).read_text().strip()), 3))
        except Exception: workflow_elapsed = None
    diagnostic_data = sanitized_benchmark if diagnostic_tested else {}
    diagnostic_burst = diagnostic_data.get("burst", {}) if isinstance(diagnostic_data.get("burst"), dict) else {}
    diagnostic_db = diagnostic_burst.get("database_metrics", {}) if isinstance(diagnostic_burst.get("database_metrics"), dict) else {}
    summary_metrics = {
        "http_burst_diagnostic_only": diagnostic_data.get("diagnostic_only") if diagnostic_tested else None,
        "http_burst_diagnostic_passed": burst_diagnostic_passed(benchmark) if diagnostic_tested else None,
        "http_burst_generated_count": diagnostic_data.get("generated_ids_count") if diagnostic_tested else None,
        "http_burst_attempted_count": diagnostic_data.get("attempted_ids_count") if diagnostic_tested else None,
        "http_burst_acknowledged_count": diagnostic_data.get("acknowledged_ids_count") if diagnostic_tested else None,
        "http_burst_persisted_telemetry_count": diagnostic_data.get("persisted_telemetry_ids_count") if diagnostic_tested else None,
        "http_burst_persisted_receipt_count": diagnostic_data.get("persisted_receipt_ids_count") if diagnostic_tested else None,
        "http_burst_http_errors": diagnostic_data.get("http_status_error_attempts") if diagnostic_tested else None,
        "http_burst_failure_categories": diagnostic_data.get("failure_categories") if diagnostic_tested else None,
        "http_burst_transport_errors": diagnostic_data.get("transport_error_categories") if diagnostic_tested else None,
        "http_burst_server_failures": diagnostic_data.get("server_failure_diagnostics") if diagnostic_tested else None,
        "http_burst_retry_count": diagnostic_data.get("retry") if diagnostic_tested else None,
        "http_burst_auth_sql_p95": diagnostic_db.get("authentication_sql_statements", {}).get("p95") if diagnostic_tested else None,
        "http_burst_ingestion_sql_p95": diagnostic_db.get("ingestion_sql_statements", {}).get("p95") if diagnostic_tested else None,
        "http_burst_pool_acquisition_ms_p95": diagnostic_db.get("database_pool_acquisition_ms", {}).get("p95") if diagnostic_tested else None,
        "http_burst_transaction_ms_p95": diagnostic_db.get("transaction_execution_ms", {}).get("p95") if diagnostic_tested else None,
        "http_burst_commit_ms_p95": diagnostic_db.get("commit_ms", {}).get("p95") if diagnostic_tested else None,
        "http_burst_advisory_lock_ms_p95": diagnostic_db.get("advisory_lock_wait_ms", {}).get("p95") if diagnostic_tested else None,
        "http_burst_ack_ms": diagnostic_data.get("burst_api_ack_ms") if diagnostic_tested else None,
        "http_burst_throughput_messages_per_second": diagnostic_data.get("capacity_burst_messages_per_second") if diagnostic_tested else None,
        "http_burst_database_reconciliation_available": diagnostic_data.get("database_reconciliation_available") if diagnostic_tested else None,
        "http_burst_server_settled": diagnostic_data.get("server_transactions_settled") if diagnostic_tested else None,
        "http_burst_cleanup_succeeded": diagnostic_data.get("cleanup_succeeded") if diagnostic_tested else None,
        "workflow_test_duration_seconds": workflow_elapsed,
        "selected_test_duration_seconds": (round(sum(durations), 3) if durations else
            (None if args.gateway_offline_recovery_requested else 0)),
        "gateway_offline_recovery_selected": args.gateway_offline_recovery_requested,
        "gateway_offline_recovery_status": sanitized_gateway_offline_recovery.get("status"),
        "gateway_offline_recovery_workload_duration_seconds": sanitized_gateway_offline_recovery.get("workload_duration_seconds"),
        "gateway_offline_recovery_failure_category": sanitized_gateway_offline_recovery.get("failure_category"),
        "gateway_offline_recovery_upstream_local_regression_result": sanitized_gateway_offline_recovery.get("upstream_local_regression_result"),
        "gateway_offline_recovery_cloud_workload_started": sanitized_gateway_offline_recovery.get("cloud_workload_started"),
        "gateway_offline_recovery_scenario_status": {key: sanitized_gateway_offline_recovery[key]["status"]
            for key in RECOVERY_SCENARIOS},
        "gateway_offline_recovery_durable_reconciliation": sanitized_gateway_offline_recovery.get("durable_reconciliation"),
        "gateway_offline_recovery_cleanup_succeeded": sanitized_gateway_offline_recovery.get("cleanup_succeeded"),
        "gateway_soak_selected": args.gateway_soak_requested,
        "gateway_soak_status": sanitized_gateway_soak.get("status"),
        "gateway_soak_profile": sanitized_gateway_soak.get("profile"),
        "gateway_mqtt_selected": args.gateway_mqtt_requested,
        "gateway_mqtt_status": sanitized_gateway_mqtt.get("status"),
        "gateway_mqtt_profile": sanitized_gateway_mqtt.get("profile"),
        "gateway_mqtt_duration_seconds": sanitized_gateway_mqtt.get("duration_seconds"),
        "gateway_mqtt_passed": gateway_mqtt_acceptance_passed,
        "gateway_mqtt_technical_acceptance_passed": gateway_mqtt_acceptance_passed,
        "gateway_mqtt_independent_validator_failures": gateway_mqtt_validator_failures,
        "gateway_mqtt_owner_review_recorded": (gateway_mqtt_acceptance_passed
            and sanitized_gateway_mqtt.get("real_supabase_validation_status") == "owner_run_passed_reviewed"),
        "gateway_mqtt_scenarios": sanitized_gateway_mqtt.get("scenario_results"),
        "gateway_mqtt_id_set_reconciliation": sanitized_gateway_mqtt.get("id_set_reconciliation"),
        "gateway_mqtt_final_queue": sanitized_gateway_mqtt.get("final_queue_measurements"),
        "gateway_mqtt_real_supabase_validation_status": sanitized_gateway_mqtt.get("real_supabase_validation_status"),
        "gateway_soak_generation_seconds": sanitized_gateway_soak.get("generation_measured_seconds"),
        "gateway_soak_fault_count": len(sanitized_gateway_soak.get("interruptions", [])),
        "gateway_soak_cleanup_succeeded": sanitized_gateway_soak.get("cleanup_succeeded"),
        "gateway_soak_resource_report": sanitized_gateway_soak.get("resource_report"),
        "gateway_soak_resource_measurement_validation": sanitized_gateway_soak.get("resource_measurement_validation"),
        "gateway_soak_final_queue": sanitized_gateway_soak.get("final_queue"),
        "gateway_soak_retry_populations": sanitized_gateway_soak.get("retry_populations"),
        "gateway_soak_latency_populations": sanitized_gateway_soak.get("live_latency_populations_ms"),
        "gateway_soak_sampling_interval_p95_seconds": sanitized_gateway_soak.get("sampling_metrics", {}).get("interval_seconds", {}).get("p95"),
        "gateway_soak_sampling_delay_p95_ms": sanitized_gateway_soak.get("sampling_metrics", {}).get("delay_ms", {}).get("p95"),
        "gateway_soak_sqlite_deleted_ids_count": sanitized_gateway_soak.get("sqlite_deleted_ids_count"),
        "gateway_soak_durably_queued_ids_count": sanitized_gateway_soak.get("durably_queued_ids_count"),
        "gateway_soak_unexpected_transport_errors": sanitized_gateway_soak.get("proxy", {}).get("upstream_transport_error_count"),
        "gateway_soak_unexpected_upstream_http_errors": sanitized_gateway_soak.get("proxy", {}).get("upstream_http_error_count"),
        "gateway_backlog_test_duration_seconds": gateway_backlog.get("duration_seconds") if gateway_backlog_tested else None,
        "gateway_backlog_historical_acknowledged": gateway_backlog.get("historical_acknowledged") if gateway_backlog_tested else None,
        "gateway_backlog_live_acknowledged": gateway_backlog.get("live_acknowledged") if gateway_backlog_tested else None,
        "gateway_backlog_independent_live_manifest_count": gateway_backlog.get("independent_live_manifest_count") if gateway_backlog_tested else None,
        "gateway_backlog_historical_drain_seconds": gateway_backlog.get("historical_backlog_drain_seconds") if gateway_backlog_tested else None,
        "gateway_backlog_live_source_to_ack_p95_ms": gateway_backlog.get("live_source_to_ack_p95_ms") if gateway_backlog_tested else None,
        "gateway_backlog_demoted_count": gateway_backlog.get("demoted_message_count") if gateway_backlog_tested else None,
        "gateway_backlog_live_delivery_delays": gateway_backlog.get("live_delivery_delays") if gateway_backlog_tested else None,
        "gateway_backlog_source_sampling_gaps": gateway_backlog.get("source_sampling_gap_count") if gateway_backlog_tested else None,
        "gateway_backlog_ack_delivery_gaps": gateway_backlog.get("ack_delivery_gap_count") if gateway_backlog_tested else None,
        "gateway_backlog_db_arrival_gaps": gateway_backlog.get("db_arrival_gap_count") if gateway_backlog_tested else None,
        "gateway_backlog_latest_snapshot_age_ms": gateway_backlog.get("latest_snapshot_age_ms") if gateway_backlog_tested else None,
        "gateway_backlog_real_supabase_execution": gateway_backlog.get("real_supabase_execution") if gateway_backlog_tested else None,
        "gateway_backlog_supavisor_behavior_verified": gateway_backlog.get("supavisor_behavior_verified") if gateway_backlog_tested else None,
        "generated_message_count": generated,
        "recorded_message_count": recorded,
        "unique_receipt_count": e2e_ack.get("unique_receipt_ids") if e2e_tested else None,
        "acknowledged_message_count": e2e_ack.get("acknowledged_messages") if e2e_tested else None,
        "pending_message_count": e2e_ack.get("pending_messages") if e2e_tested else None,
        "in_flight_message_count": e2e_ack.get("in_flight_messages") if e2e_tested else None,
        "in_flight_at_shutdown_count": e2e_ack.get("in_flight_messages_at_shutdown") if e2e_tested else None,
        "gateway_exit_code": e2e_ack.get("gateway_exit_code") if e2e_tested else None,
        "shutdown_reason": e2e_ack.get("shutdown_reason") if e2e_tested else None,
        "shutdown_duration_seconds": e2e_ack.get("shutdown_duration_seconds") if e2e_tested else None,
        "queue_drain_duration_seconds": e2e_ack.get("queue_drain_duration_seconds") if e2e_tested else None,
        "shutdown_parent_budget_seconds": e2e_ack.get("shutdown_parent_budget_seconds") if e2e_tested else None,
        "shutdown_stages": e2e_ack.get("shutdown_stages") if e2e_tested else None,
        "shutdown_failure_stage": e2e_ack.get("shutdown_failure_stage") if e2e_tested else None,
        "opcua_disconnect_fallback": e2e_ack.get("opcua_disconnect_fallback") if e2e_tested else None,
        "starting_queue_count": e2e_ack.get("gateway_sqlite_queue_start") if e2e_tested else None,
        "ending_queue_count": e2e_ack.get("gateway_sqlite_queue_end") if e2e_tested else None,
        "throughput_messages_per_second": benchmark_report.get("normal_message_rate") if run_tested else None,
        "burst_acknowledged_messages_per_second": benchmark_report.get("capacity_burst_messages_per_second") if run_tested else None,
        "normal_api_ack_latency_ms_p50": ack.get("p50") if run_tested else None,
        "normal_api_ack_latency_ms_p95": ack.get("p95") if run_tested else None,
        "normal_api_ack_latency_ms_p99": ack.get("p99") if run_tested else None,
        "api_ack_latency_ms_p50": ack.get("p50") if run_tested else None,
        "api_ack_latency_ms_p95": ack.get("p95") if run_tested else None,
        "burst_api_ack_latency_ms_p50": benchmark_report.get("burst_api_ack_ms", {}).get("p50") if run_tested else None,
        "burst_api_ack_latency_ms_p95": benchmark_report.get("burst_api_ack_ms", {}).get("p95") if run_tested else None,
        "burst_api_ack_latency_ms_p99": benchmark_report.get("burst_api_ack_ms", {}).get("p99") if run_tested else None,
        "database_pool_acquisition_ms_p95": benchmark_report.get("database_pool_acquisition_ms", {}).get("p95") if run_tested else None,
        "burst_database_pool_acquisition_ms_p95": benchmark_report.get("burst_database_pool_acquisition_ms", {}).get("p95") if run_tested else None,
        "authentication_ms_p95": benchmark_report.get("authentication_ms", {}).get("p95") if run_tested else None,
        "burst_authentication_ms_p95": benchmark_report.get("burst_authentication_ms", {}).get("p95") if run_tested else None,
        "commit_ms_p95": benchmark_report.get("commit_ms", {}).get("p95") if run_tested else None,
        "burst_commit_ms_p95": benchmark_report.get("burst_commit_ms", {}).get("p95") if run_tested else None,
        "normal_sampling_delay_ms_p95": benchmark_report.get("normal_sample_delay_ms", {}).get("p95") if run_tested else None,
        "normal_delayed_sample_count": benchmark_report.get("missed_or_delayed_sample_count") if run_tested else None,
        "normal_generation_window_seconds": benchmark_report.get("normal_window_duration_seconds") if run_tested else None,
        "normal_delivery_window_seconds": benchmark_report.get("normal_delivery_window_seconds") if run_tested else None,
        "normal_queue_peak_batches": benchmark_report.get("normal_queue_peak_batches") if run_tested else None,
        "normal_queue_depth_at_window_end": benchmark_report.get("normal_queue_depth_at_window_end") if run_tested else None,
        "normal_ending_queue_batches": benchmark_report.get("normal_ending_queue_batches") if run_tested else None,
        "normal_backpressure_ticks": benchmark_report.get("normal_producer_backpressure_ticks") if run_tested else None,
        "normal_unattempted_batch_count": benchmark_report.get("normal_unattempted_batch_count") if run_tested else None,
        "normal_final_drain_seconds": benchmark_report.get("normal_final_drain_seconds") if run_tested else None,
        "normal_source_to_ack_ms_p95": benchmark_report.get("source_to_api_ack_ms", {}).get("p95") if run_tested else None,
        "burst_source_to_ack_ms_p95": benchmark_report.get("burst_source_to_api_ack_ms", {}).get("p95") if run_tested else None,
        "server_transactions_settled": benchmark_report.get("server_transactions_settled") if run_tested else None,
        "server_settlement_wait_ms": benchmark_report.get("server_settlement_wait_ms") if run_tested else None,
        "server_failure_categories": benchmark_report.get("server_failure_categories") if run_tested else None,
        "opcua_to_db_persist_latency_ms_p50": e2e_ack.get("opcua_to_db_persist_ms_p50") if e2e_tested else None,
        "opcua_to_db_persist_latency_ms_p95": e2e_ack.get("opcua_to_db_persist_ms_p95") if e2e_tested else None,
        "estimated_lost_message_count": (
            benchmark_report.get("confirmed_missing_ids_count")
            if run_tested and benchmark_report.get("database_reconciliation_available") is True
            and benchmark_report.get("unknown_unverified_ids_count") == 0
            and benchmark_report.get("unsent_ids_count") == 0
            and benchmark_report.get("server_transactions_settled") is True
            else (None if run_tested else (e2e_ack.get("lost_unaccounted_messages") if e2e_tested else None))),
        "overall_loss_count": (
            benchmark_report.get("confirmed_missing_ids_count")
            if run_tested and benchmark_report.get("database_reconciliation_available") is True
            and benchmark_report.get("unknown_unverified_ids_count") == 0
            and benchmark_report.get("unsent_ids_count") == 0
            and benchmark_report.get("server_transactions_settled") is True else None),
        "confirmed_missing_id_count": benchmark_report.get("confirmed_missing_ids_count") if run_tested else None,
        "unsent_id_count": benchmark_report.get("unsent_ids_count") if run_tested else None,
        "unknown_unverified_id_count": benchmark_report.get("unknown_unverified_ids_count") if run_tested else None,
        "database_reconciliation_available": benchmark_report.get("database_reconciliation_available") if run_tested else None,
        "attempted_message_count": benchmark_report.get("attempted_ids_count") if run_tested else None,
        "persisted_telemetry_count": benchmark_report.get("persisted_telemetry_ids_count") if run_tested else None,
        "persisted_receipt_count": benchmark_report.get("persisted_receipt_ids_count") if run_tested else None,
        "persisted_but_ack_missing_count": benchmark_report.get("persisted_but_ack_missing_ids_count") if run_tested else None,
        "duplicate_db_record_count": benchmark_report.get("duplicate_db_records") if run_tested else None,
        "idempotent_duplicate_ack_count": benchmark_report.get("idempotent_duplicate_acks") if run_tested else None,
        "lost_unaccounted_message_count": e2e_ack.get("lost_unaccounted_messages") if e2e_tested else None,
        "duplicate_count": benchmark_report.get("duplicates") if run_tested else (e2e_ack.get("duplicate_count") if e2e_tested else None),
        "retry_count": benchmark_report.get("retry") if run_tested else (e2e_ack.get("retry_count") if e2e_tested else None),
        "error_queue_count": e2e_ack.get("gateway_sqlite_error_queue_end") if e2e_tested else None,
        "blocked_queue_count": e2e_ack.get("gateway_sqlite_blocked_end") if e2e_tested else None,
        "error_count": ((int(benchmark_report.get("http_errors", 0)) + int(benchmark_report.get("rejected", 0))) if run_tested
            else (e2e_ack.get("gateway_sqlite_error_queue_end") if e2e_tested else None)),
        "failed_tests": failed_tests,
        "cleanup_result": (benchmark_report.get("cleanup_succeeded") if run_tested else
            (e2e_ack.get("cleanup_succeeded") if e2e_tested else
             (sanitized_gateway_offline_recovery.get("cleanup_succeeded") if args.gateway_offline_recovery_requested else
              ("not completed; no benchmark report" if args.benchmark_requested or args.opcua_e2e_requested
               else "not applicable / benchmark not selected")))),
    }
    not_measured = [
        "OPC UA simulator to Gateway to Supabase full path (unless optional E2E selected)",
        "3,500-history cloud backlog while live continues (CI PostgreSQL profile is isolated, not Supabase)",
        "Gateway SQLite queue restart/recovery and connection-interruption backlog drain",
        "MQTT broker QoS/application ACK path",
        "Browser-rendered ERP p50/p95 latency",
        "10-minute load unless explicitly selected and a benchmark report exists",
    ]
    if e2e_tested:
        not_measured[0] = "Production PLC-to-Gateway behavior; E2E uses only the synthetic OPC UA simulator"
    if gateway_backlog_tested:
        not_measured[1] = ("Real Gateway backlog workload ran; this does not prove Supavisor routing/behavior unless independently verified"
                            if sanitized_gateway_backlog.get("real_supabase_execution") else
                            "Real Supabase Gateway backlog workload not run; only local/disposable PostgreSQL evidence exists")
    if args.gateway_offline_recovery_requested or args.gateway_soak_requested:
        not_measured = [item for item in not_measured
            if item != "Gateway SQLite queue restart/recovery and connection-interruption backlog drain"]
    summary = {
        "report_version": 1,
        "workflow_status": args.workflow_status,
        "selected_checks_passed": selected_checks_passed,
        "read_only_preflight_passed": preflight_passed,
        "benchmark": sanitized_benchmark if run_tested else
            (blocked_before_workload if budget_blocked and args.benchmark_requested else
             {"status": "report missing" if args.benchmark_requested else "not selected"}),
        "http_burst_diagnostic": sanitized_benchmark if diagnostic_tested else
            (blocked_before_workload if budget_blocked and args.burst_diagnostic_requested else
             {"status": "report missing" if args.burst_diagnostic_requested else "not selected"}),
        "api_database_diagnostics": api_database_diagnostics,
        "runtime_connection_budget": connection_budget,
        "auth_tenant_smoke": sanitized_auth if auth_tested else {"status": "report missing" if args.auth_requested else "not selected"},
        "playwright_browser_smoke": sanitized_browser if browser_tested else {"status": "report missing" if args.browser_requested else "not selected"},
        "opcua_gateway_supabase_e2e": sanitized_e2e if e2e_tested else {"status": "report missing" if args.opcua_e2e_requested else "not selected"},
        "gateway_backlog_e2e": sanitized_gateway_backlog if gateway_backlog_tested else
            {"status": "report missing" if args.gateway_backlog_requested else "not selected"},
        "gateway_offline_recovery": sanitized_gateway_offline_recovery,
        "gateway_long_running_soak": sanitized_gateway_soak,
        "gateway_mqtt_phase252": sanitized_gateway_mqtt,
        "metrics": summary_metrics,
        "queue_counts": {"starting": e2e_ack.get("gateway_sqlite_queue_start") if e2e_tested else None,
                         "ending": e2e_ack.get("gateway_sqlite_queue_end") if e2e_tested else None,
                         "note": "Only the optional E2E uses a fresh runner-temp Gateway SQLite file; HTTP benchmark bypasses it."},
        "not_measured_in_this_cloud_workflow": not_measured,
        "secrets_written": False,
    }
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "cloud-integration-report.json").write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
    b = sanitized_benchmark
    rows = [
        "# ERP-SON Supabase integration run",
        "",
        f"- Workflow result: **{args.workflow_status}**",
        f"- Selected checks passed: **{selected_checks_passed}**",
        f"- Workflow test duration: **{workflow_elapsed if workflow_elapsed is not None else 'n/a'} s**",
        f"- Direct HTTP benchmark: **{'reported' if run_tested else 'not run / no report'}**",
    ]
    if gateway_backlog_tested:
        g = sanitized_gateway_backlog
        rows += ["", "## Gateway historical backlog and live telemetry",
            f"- Workload status / duration / Supabase execution / Supavisor verified: {g.get('status')} / {g.get('duration_seconds')} s / {g.get('real_supabase_execution')} / {g.get('supavisor_behavior_verified')}",
            f"- Historical / live IDs sourced and ACKed: {g.get('historical_source_count')} / {g.get('historical_acknowledged')} ; {g.get('live_source_count')} / {g.get('live_acknowledged')}; independent live source-read manifest: {g.get('independent_live_manifest_count')} (witness mismatch {g.get('source_manifest_witness_mismatch_count')})",
            f"- History drain seconds / live source-to-ACK P95 ms / delayed live ACKs over 10 s: {g.get('historical_backlog_drain_seconds')} / {g.get('live_source_to_ack_p95_ms')} / {g.get('live_ack_over_10s_count')}",
            f"- Lane demotions / peak live-origin pending / oldest such queue age seconds: {g.get('demoted_message_count')} / {g.get('live_origin_peak_pending_count')} / {g.get('live_origin_oldest_pending_age_seconds_max')}",
            f"- Source-sampling / ACK-delivery / DB-arrival gaps: {g.get('source_sampling_gap_count')} / {g.get('ack_delivery_gap_count')} / {g.get('db_arrival_gap_count')}",
            f"- Latest snapshot age ms / cross-system clock uncertainty ms: {g.get('latest_snapshot_age_ms')} / {g.get('clock_uncertainty_ms')}",
            f"- Coverage: {g.get('timing_coverage_notes')}"]
    elif args.gateway_backlog_requested:
        rows += ["", "## Gateway historical backlog and live telemetry",
                 "- Selected Gateway backlog workload report missing."]
    if args.gateway_offline_recovery_requested:
        r = sanitized_gateway_offline_recovery
        reconciliation = r.get("durable_reconciliation") or {}
        rows += ["", "## Phase 2.4.1 Gateway offline recovery",
            f"- Selected: {r.get('profile_selected')}; status: **{r.get('status')}**; workload started: {r.get('workload_started')}; actual workload duration: {r.get('workload_duration_seconds')} s",
            f"- Upstream local regression / cloud workload started: {r.get('upstream_local_regression_result')} / {r.get('cloud_workload_started')}",
            f"- Sanitized failure category / fixed reasons: {r.get('failure_category')} / {', '.join(r.get('failed_conditions') or []) or 'none'}",
            f"- Scenario A/B/C: {r['scenario_a'].get('status')} / {r['scenario_b'].get('status')} / {r['scenario_c'].get('status')}",
            f"- Source / durable generated / acknowledged / telemetry / receipts: {reconciliation.get('independent_source_read_count')} / {reconciliation.get('durable_generated_count')} / {reconciliation.get('acknowledged_count')} / {reconciliation.get('persisted_telemetry_count')} / {reconciliation.get('persisted_receipt_count')}; reconciliation matched: {reconciliation.get('matched')}",
            f"- Missing telemetry/receipt / unknown persisted / duplicate telemetry: {reconciliation.get('missing_telemetry_ids')} / {reconciliation.get('missing_receipt_ids')} / {reconciliation.get('unknown_persisted_ids')} / {reconciliation.get('duplicate_telemetry_rows')}",
            f"- Final queues empty / SQLite integrity: {r.get('queue_empty')} / {r.get('sqlite_integrity')}",
            f"- Scoped cleanup attempted / succeeded: {r.get('cleanup_attempted')} / {r.get('cleanup_succeeded')}"]
    if args.gateway_mqtt_requested:
        r = sanitized_gateway_mqtt
        queue = r.get("final_queue_measurements") or {}
        scenarios = r.get("scenario_results") or {}
        readiness = r.get("initial_delivery_readiness") or {}
        readiness_bounds = readiness.get("bounds") or {}
        failure_queue = r.get("failure_time_queue_measurements") or {}
        failure_sender = r.get("failure_time_sender_health") or {}
        failure_sender_metrics = failure_sender.get("mqtt_transport_metrics") or {}
        failure_consumer = r.get("failure_time_consumer_state") or {}
        failure_consumer_metrics = failure_consumer.get("metrics") or {}
        witness = r.get("initial_witness_evidence") or {}
        forged_probe = r.get("forged_ack_probe_diagnostic") or {}
        delay_probe = readiness.get("delay_probe") or {}
        readiness_samples = readiness.get("samples") or []
        readiness_queues = [item.get("queue") for item in readiness_samples
            if isinstance(item, dict) and isinstance(item.get("queue"), dict)]
        live_oldest_pending_ages = [item.get("oldest_live_pending_age_seconds") for item in readiness_queues
            if isinstance(item.get("oldest_live_pending_age_seconds"), (int, float))
            and not isinstance(item.get("oldest_live_pending_age_seconds"), bool)]
        readiness_oldest_age_peak = max(live_oldest_pending_ages) if live_oldest_pending_ages else None
        readiness_peak_pending = max((item.get("pending") for item in readiness_queues
            if type(item.get("pending")) is int), default=None)
        readiness_senders = [item.get("sender") for item in readiness_samples
            if isinstance(item, dict) and isinstance(item.get("sender"), dict)]
        readiness_sender = readiness_senders[-1] if readiness_senders else {}
        readiness_sender_metrics = readiness_sender.get("mqtt_transport_metrics") or {}
        readiness_consumers = [item.get("consumer") for item in readiness_samples
            if isinstance(item, dict) and isinstance(item.get("consumer"), dict)]
        readiness_last_sample = readiness_samples[-1] if readiness_samples else {}
        readiness_last_consumer = (readiness_last_sample.get("consumer")
            if isinstance(readiness_last_sample.get("consumer"), dict) else {})
        readiness_last_consumer_metrics = readiness_last_consumer.get("metrics") or {}
        readiness_last_queue = (readiness_last_sample.get("queue")
            if isinstance(readiness_last_sample.get("queue"), dict) else {})
        ack_stage_trace = readiness.get("synthetic_ack_stage_trace") or {}
        active_worker_peak = max((item.get("metrics", {}).get("worker_active")
            for item in readiness_consumers if isinstance(item.get("metrics"), dict)
            and type(item["metrics"].get("worker_active")) is int), default=None)
        transaction_maxes = [((item.get("persistence_timing") or {}).get("db_transaction_ms") or {}).get("max")
            for item in readiness_consumers if isinstance(item.get("persistence_timing"), dict)
            and isinstance((item.get("persistence_timing", {}).get("db_transaction_ms")), dict)]
        transaction_maxes = [value for value in transaction_maxes
            if isinstance(value, (int, float)) and not isinstance(value, bool)]
        database_transaction_max = max(transaction_maxes) if transaction_maxes else None
        last_readiness_queue = readiness_queues[-1] if readiness_queues else {}
        readiness_retry_categories = (readiness.get("failure_time_retry_categories")
            or last_readiness_queue.get("retry_categories"))
        queue_after_source_stop = r.get("queue_after_source_stop") or {}
        queue_after_drain = r.get("queue_after_drain") or {}
        history_seed_timing = r.get("history_seed_timing") or {}
        historical_cohort = (r.get("phase_cohort_reconciliation") or {}).get("historical_backlog") or {}
        historical_timing = historical_cohort.get("timing") or {}
        historical_evidence_queries = historical_timing.get("evidence_queries") or {}
        rows += ["", "## Phase 2.5.2 protected Gateway MQTT transport",
            f"- Selected / status / passed / duration: {r.get('profile_selected')} / **{r.get('status')}** / {r.get('passed')} / {r.get('duration_seconds')} s",
            f"- Tested commit / report secret-free / final SQLite integrity: {r.get('tested_commit')} / {r.get('secret_free')} / {r.get('sqlite_integrity')}",
            f"- Independent source / durable enqueue / publish attempted / application ACK / telemetry / receipts: {r.get('independent_source_count')} / {r.get('durable_enqueue_count')} / {r.get('attempted_count')} / {r.get('application_ack_count')} / {r.get('telemetry_count')} / {r.get('receipt_count')}",
            f"- Sampled live / seeded historical / interval / three-machine workload seconds: {r.get('sampled_source_count')} / {r.get('seeded_historical_count')} / {r.get('configured_sample_interval_seconds')} / {r.get('steady_workload_duration_seconds')}",
            f"- Missing / unknown / unexpected receipt / duplicate telemetry / duplicate receipt / unresolved IDs: {r.get('missing_ids')} / {r.get('unknown_ids')} / {r.get('unexpected_receipt_ids')} / {r.get('duplicate_telemetry_rows')} / {r.get('duplicate_receipt_rows')} / {r.get('unresolved_ids')}",
            f"- ID-set reconciliation and SHA-256 set fingerprints: {json.dumps(r.get('id_set_reconciliation'), sort_keys=True)} / {json.dumps(r.get('id_set_fingerprints'), sort_keys=True)}",
            f"- Final strict queue categories: {json.dumps(queue, sort_keys=True)}; SQLite integrity: {r.get('sqlite_integrity')}",
            f"- Initial witness count / Gateway application ACK / persisted telemetry / receipts / pending / ID-set SHA-256: {witness.get('witness_count')} / {witness.get('gateway_application_ack_count')} / {witness.get('persisted_telemetry_count')} / {witness.get('persisted_receipt_count')} / {witness.get('outbound_pending_count')} / {witness.get('witness_id_set_sha256')}",
            f"- Initial readiness / classification / waited / timeout / samples: {readiness.get('readiness_passed')} / {readiness.get('classification')} / {readiness.get('waited_seconds')} / {readiness.get('timeout_seconds')} s / {readiness.get('sample_count')}",
            f"- Pre-commit forged-ACK probe status / broker PUBACK / failure reason / publisher exception / wait: {forged_probe.get('status')} / {forged_probe.get('broker_puback_observed')} / {forged_probe.get('failure_reason')} / {forged_probe.get('publisher_exception_class')} / {forged_probe.get('waited_seconds')} s",
            f"- Held telemetry PUBACK evidence status / order verified / publish-start count / broker-PUBACK count / samples / wait: {(r.get('precommit_probe_diagnostic') or {}).get('status')} / {(r.get('precommit_probe_diagnostic') or {}).get('order_verified')} / {(r.get('precommit_probe_diagnostic') or {}).get('publish_started_count')} / {(r.get('precommit_probe_diagnostic') or {}).get('broker_puback_count')} / {(r.get('precommit_probe_diagnostic') or {}).get('sample_count')} / {(r.get('precommit_probe_diagnostic') or {}).get('waited_seconds')} s",
            f"- Progress windows / required / source delta / application-ACK delta / net live backlog growth: {readiness.get('progress_window_count')} / {readiness.get('successive_progress_windows_required')} / {readiness.get('source_delta')} / {readiness.get('application_ack_delta')} / {readiness.get('net_backlog_growth')}",
            f"- Readiness sampling / source batch / source poll interval / nominal rate: {readiness.get('sampling_interval_seconds')} s / {readiness_bounds.get('source_messages_per_poll_batch')} / {readiness_bounds.get('source_poll_interval_seconds')} s / {readiness_bounds.get('nominal_source_rate_per_second')} messages/s",
            f"- Minimum source messages per progress window / Gateway outstanding / consumer capacity / ACK-timeout-plus-boundary source bound: {readiness_bounds.get('minimum_source_messages_per_progress_window')} / {readiness_bounds.get('gateway_outstanding_capacity')} / {readiness_bounds.get('consumer_processing_capacity')} / {readiness_bounds.get('ack_timeout_plus_boundary_source_bound')}",
            f"- Oldest-live-age acceptance guard: {readiness_bounds.get('max_oldest_live_pending_age_seconds')} s; independent of the ACK timeout and not inferred from latency percentiles or a global delivery guarantee",
            f"- Gateway / consumer diagnostic stale limits: {readiness_bounds.get('gateway_metric_stale_after_seconds')} / {readiness_bounds.get('consumer_metric_stale_after_seconds')} s; observed freshness was checked per sample",
            f"- Source / application-ACK rates per second: {readiness.get('source_rate_per_second')} / {readiness.get('application_ack_rate_per_second')}; derived pending bound / observed peak / oldest-age guard / peak age: {readiness.get('max_live_pending_bound')} / {readiness_peak_pending} / {readiness_bounds.get('max_oldest_live_pending_age_seconds')} / {readiness_oldest_age_peak} s",
            f"- Sender observations / Gateway-process-alive samples / process-verified healthy sender samples: {readiness.get('sender_observation_count')} / {readiness.get('gateway_process_alive_sample_count')} / {readiness.get('sender_healthy_sample_count')}",
            f"- Fresh sender healthy / network loop / task / published / broker PUBACK: {readiness_sender.get('healthy')} / {readiness_sender.get('network_loop_alive')} / {readiness_sender.get('sender_task_alive')} / {readiness_sender_metrics.get('published')} / {readiness_sender_metrics.get('broker_puback')}",
            f"- Last readiness ACK counters (observation Unix seconds: SQLite / Gateway sender / API consumer): durable SQLite application ACKs {readiness_last_queue.get('live_application_ack_count')} @ {readiness_last_sample.get('queue_sampled_unix_seconds')} / verified Gateway ACK callbacks {readiness_sender_metrics.get('application_ack_callback_valid')} @ {readiness_sender.get('sampled_unix_seconds')} / consumer ack_published {readiness_last_consumer_metrics.get('ack_published')} @ {readiness_last_consumer.get('sampled_unix_seconds')}",
            f"- Consumer ack_published is Paho publish() rc=0 only (not broker PUBACK or Gateway validation); Gateway callback-valid counts signed/correlated ACKs, while SQLite counts durable ACK decisions.",
            f"- Synthetic per-message ACK trace (captured Unix seconds / Gateway records / consumer records / matched / per-source cap): {ack_stage_trace.get('captured_unix_seconds')} / {ack_stage_trace.get('gateway_trace_message_count')} / {ack_stage_trace.get('consumer_trace_message_count')} / {ack_stage_trace.get('matched_consumer_gateway_message_count')} / {ack_stage_trace.get('message_limit_per_source')}; IDs are SHA-256 only.",
            f"- Consumer peak active workers / maximum observed DB transaction duration: {active_worker_peak} / {database_transaction_max} ms",
            f"- Controlled persistence-delay probe enabled / passed / applied vs requested events / single-delay max / total / samples / active-worker samples: {delay_probe.get('enabled')} / {delay_probe.get('passed')} / {delay_probe.get('applied_count')} / {delay_probe.get('requested_delay_count')} / {delay_probe.get('observed_delay_ms')} ms / {delay_probe.get('total_observed_delay_ms')} ms / {delay_probe.get('sample_count_during_delay')} / {delay_probe.get('active_worker_sample_count')}",
            f"- Delay-window peak queue / oldest age / source rate / application-ACK rate: {delay_probe.get('queue_peak_pending_during_delay')} / {delay_probe.get('oldest_pending_age_peak_seconds_during_delay')} s / {delay_probe.get('source_generation_rate_per_second')} / {delay_probe.get('application_ack_rate_per_second')} per second",
            f"- Readiness Paho errors / retry categories / reason codes: {json.dumps(readiness.get('paho_failure_summary'), sort_keys=True)} / {json.dumps(readiness_retry_categories, sort_keys=True)} / {json.dumps(readiness.get('reason_codes'), sort_keys=True)}",
            f"- Failure-time pending / in-flight / application-ACK progress / active consumer workers: {failure_queue.get('pending')} / {failure_queue.get('in_flight')} / {failure_sender_metrics.get('application_ack')} / {failure_consumer_metrics.get('worker_active')}",
            f"- Closed-cohort phase reconciliation (SHA-256/counts only): {json.dumps(r.get('phase_cohort_reconciliation'), sort_keys=True)}",
            f"- Tarihsel kohort zaman çizgisi (3500 kayıt): oluşturma başlangıç/bitiş/süre {history_seed_timing.get('record_creation_started_at_utc')} / {history_seed_timing.get('record_creation_finished_at_utc')} / {history_seed_timing.get('record_creation_elapsed_seconds')} s; SQLite enqueue başlangıç/bitiş/süre {history_seed_timing.get('sqlite_enqueue_started_at_utc')} / {history_seed_timing.get('sqlite_enqueue_finished_at_utc')} / {history_seed_timing.get('sqlite_enqueue_elapsed_seconds')} s; uzlaştırma beklemesi başlangıç {history_seed_timing.get('reconciliation_wait_started_at_utc')} (oluşturma başlangıcı/bitişinden {history_seed_timing.get('reconciliation_wait_started_after_record_creation_start_seconds')} / {history_seed_timing.get('reconciliation_wait_started_after_record_creation_finish_seconds')} s; enqueue başlangıcı/bitişinden {history_seed_timing.get('reconciliation_wait_started_after_sqlite_enqueue_start_seconds')} / {history_seed_timing.get('reconciliation_wait_started_after_sqlite_enqueue_finish_seconds')} s sonra)",
            f"- ACK ve uzlaştırma sınırları: son durable SQLite ACK commit {historical_timing.get('last_durable_ack_commit_at_utc')} (bekleme başlangıcına göre {historical_timing.get('last_durable_ack_commit_offset_ms')} ms; oluşturma başlangıcı/bitişi sonrasına göre {history_seed_timing.get('last_durable_ack_commit_after_record_creation_start_seconds')} / {history_seed_timing.get('last_durable_ack_commit_after_record_creation_finish_seconds')} s; enqueue başlangıcı/bitişi sonrasına göre {history_seed_timing.get('last_durable_ack_commit_after_sqlite_enqueue_start_seconds')} / {history_seed_timing.get('last_durable_ack_commit_after_sqlite_enqueue_finish_seconds')} s); testin tüm application-ACK ID’lerini gözlemesi {historical_timing.get('application_ack_ids_observed_at_utc')} ({historical_timing.get('application_ack_ids_observed_offset_ms')} ms); bağımsız ID uzlaştırmasının bitişi {historical_timing.get('reconciliation_finished_at_utc')} ({historical_timing.get('reconciliation_elapsed_ms')} ms, 180 s sınırı değişmeden)",
            f"- Kanıt sorguları (teslimat ölçümünden ayrı raporlanan maliyet; deadline içinden çıkarılmaz): {historical_evidence_queries.get('request_count')} HTTP isteği / batch {historical_evidence_queries.get('batch_size')} / toplam HTTP {historical_evidence_queries.get('request_total_ms')} ms / DB telemetry {((historical_evidence_queries.get('database_query_ms') or {}).get('telemetry'))} ms / DB receipt {((historical_evidence_queries.get('database_query_ms') or {}).get('receipts'))} ms; istek başlangıç/bitiş kayıtları: {json.dumps(historical_evidence_queries.get('requests'), sort_keys=True)}",
            f"- Strict final queue pending after source stop / after drain / after graceful shutdown: {queue_after_source_stop.get('pending')} / {queue_after_drain.get('pending')} / {(r.get('queue_after_graceful_shutdown') or {}).get('pending')}",
            f"- Required scenario states: {json.dumps({key: value.get('status') for key, value in scenarios.items()}, sort_keys=True)}",
            f"- Security: tenant isolation {r.get('tenant_isolation_proven')}; unauthorized publish {r.get('unauthorized_publication_rejected')}; forged ACK {r.get('forged_ack_rejected')}; retained {r.get('retained_message_rejected')}; bad credentials {r.get('invalid_credentials_rejected')}; untrusted TLS {r.get('untrusted_tls_rejected')}",
            f"- Connection budget: {json.dumps(r.get('connection_budget'), sort_keys=True)}; runtime ownership: {json.dumps(r.get('runtime_connection_ownership'), sort_keys=True)}",
            f"- Technical MQTT acceptance: {gateway_mqtt_acceptance_passed}; independent validator failures: {len(gateway_mqtt_validator_failures)}",
            f"- Real Supabase review status: {r.get('real_supabase_validation_status')} (external protected dispatch is owner-controlled; technical acceptance does not assert human review)",
            f"- Failure category / safe failed conditions: {r.get('failure_category')} / {', '.join(r.get('failed_conditions') or []) or 'none'}"]
    if args.gateway_soak_requested:
        r = sanitized_gateway_soak
        faults = r.get("interruptions", [])
        fault_rates = [f"#{i+1}: total {item.get('blocked_http_requests_per_second')} / batch {item.get('blocked_batch_requests_per_second')} / heartbeat {item.get('blocked_heartbeat_requests_per_second')} req/s"
            for i, item in enumerate(faults)]
        fault_cpu = [f"#{i+1}: Gateway p95 {(item.get('gateway_cpu_percent_during_fault') or {}).get('p95')}% / API p95 {(item.get('api_cpu_percent_during_fault') or {}).get('p95')}%"
            for i, item in enumerate(faults)]
        latency = r.get("live_latency_populations_ms") or {}
        healthy_latency = latency.get("healthy_source_read_to_ack") or {}
        sampling = r.get("sampling_metrics") or {}
        sampling_interval = sampling.get("interval_seconds") or {}
        sampling_delay = sampling.get("delay_ms") or {}
        rows += ["", "## Phase 2.4.2 Gateway one-hour soak",
            f"- Status / profile / measured generation: **{r.get('status')}** / {r.get('profile')} / {r.get('generation_measured_seconds')} s",
            f"- Fault windows / measured healthy recoveries: {len(faults)} / {sum(x.get('recovery_observed') is True for x in r.get('recovery_proofs', []))}",
            f"- Generated / durably queued / source manifest / attempted / ACKed / telemetry / receipts: {r.get('generated_ids_count')} / {r.get('durably_queued_ids_count')} / {r.get('independent_manifest_ids_count')} / {r.get('attempted_ids_count')} / {r.get('acknowledged_ids_count')} / {r.get('persisted_telemetry_ids_count')} / {r.get('persisted_receipt_ids_count')}",
            f"- Healthy live source-to-ACK p50/p95/max ms: {healthy_latency.get('p50')} / {healthy_latency.get('p95')} / {healthy_latency.get('max')}",
            f"- Fault-window actual HTTP request rates: {'; '.join(fault_rates) or 'not measured'}",
            f"- Fault-window Gateway/API CPU utilization p95: {'; '.join(fault_cpu) or 'not measured'}",
            f"- Per-fault first fresh live ACK / offline-origin completion seconds: {[(x.get('recovery_latency_seconds'), f.get('offline_origin_backlog_completion_seconds')) for f, x in zip(faults, r.get('recovery_proofs', []))]}",
            f"- Retry populations: {r.get('retry_populations')}; unexpected upstream transport/HTTP errors: {r.get('proxy', {}).get('upstream_transport_error_count')} / {r.get('proxy', {}).get('upstream_http_error_count')}",
            f"- Sampling interval/delay p95; nominal expected vs observed reads per machine: {sampling_interval.get('p95')} s / {sampling_delay.get('p95')} ms; {sampling.get('nominal_expected_source_reads_per_machine')} / {sampling.get('source_read_count_by_machine')}",
            f"- Latency groups (ms): steady healthy {latency.get('steady_healthy_source_read_to_ack')}; recovery {latency.get('recovery_period_source_read_to_ack')}; unclassified {latency.get('unclassified_healthy_source_read_to_ack')}; legacy non-fault healthy {healthy_latency}; offline-origin {latency.get('interruption_origin_source_read_to_ack')}",
            f"- Resource measurement available / invalid fields / zero-growth criterion: {r.get('resource_measurement_validation', {}).get('available')} / {r.get('resource_measurement_validation', {}).get('failed_measurements')} / {r.get('resource_measurement_validation', {}).get('performance_criteria', {}).get('post_drain_growth_zero')}",
            f"- Gateway/API CPU/RSS/thread/FD summaries: {json.dumps({name: {metric: (r.get('resource_report') or {}).get(name, {}).get(metric, {}).get('full_run') for metric in ('cpu_percent', 'rss_bytes', 'thread_count', 'fd_count')} for name in ('gateway', 'api')}, sort_keys=True)}",
            f"- Post-drain process sample while Gateway remained alive: {json.dumps((r.get('resource_report') or {}).get('post_drain_process_observation'), sort_keys=True)}",
            f"- Queue growth generation/drain/post-drain: {json.dumps({key: (r.get('resource_report') or {}).get('queue', {}).get(key) for key in ('backlog_growth_during_generation', 'drain_growth_after_generation_end', 'post_drain_growth')}, sort_keys=True)}",
            f"- Strict final numeric queue / SQLite integrity / DB+WAL bytes: {r.get('final_queue')} / {r.get('sqlite_integrity')} / {r.get('sqlite_bytes')} + {r.get('sqlite_wal_bytes')}",
            f"- Drain seconds / scoped cleanup attempted / succeeded: {r.get('drain_measured_seconds')} / {r.get('cleanup_attempted')} / {r.get('cleanup_succeeded')}",
            f"- Connection budget: {r.get('runtime_connection_budget')}",
            "- Measurement availability, measurement validity, stability observations, proposed owner-review targets, and formal zero post-drain queue growth are reported separately. RSS movement alone is not called a leak."]
    if run_tested:
        rows += [
            f"- Duration: {b.get('duration_seconds', 'n/a')} s",
            "- Acceptance gates (unchanged): normal 600 s at 2 s intervals across 3 machines = 900 IDs; separate burst 600 IDs = 12 × 50 with 6 workers; all 1,500 ACKed and reconciled in telemetry + receipts; zero unsent, unresolved, confirmed-missing, unknown, retry, rejection, HTTP error, or duplicate DB rows; settled server work, completed drain, valid IDs, scoped cleanup.",
            f"- Generated: {b.get('total_generated_including_burst', 'n/a')} (normal window {b.get('normal_generated', 'n/a')})",
            f"- Accepted / inserted: {b.get('accepted', 'n/a')} / {b.get('inserted', 'n/a')}",
            f"- Burst profile: {b.get('burst_batches_submitted', 'n/a')} batches × {b.get('burst_batch_size', 'n/a')} messages, {b.get('burst_workers', 'n/a')} workers",
            f"- Start/end Gateway queue: **not measured** (direct HTTP bypass)",
            f"- Normal generated / acknowledged rate and acknowledged burst rate: {b.get('normal_message_rate', 'n/a')} / {b.get('normal_acknowledged_rate', 'n/a')} / {b.get('capacity_burst_messages_per_second', 'n/a')} msg/s",
            f"- Normal sample start delay p95 / delayed samples: {b.get('normal_sample_delay_ms', {}).get('p95', 'n/a')} ms / {b.get('missed_or_delayed_sample_count', 'n/a')}",
            f"- Normal generation / delivery window seconds: {b.get('normal_window_duration_seconds', 'n/a')} / {b.get('normal_delivery_window_seconds', 'n/a')}",
            f"- Normal queue peak/capacity / queue depth at window end / final queue / in-flight at end: {b.get('normal_queue_peak_batches', 'n/a')} / {b.get('normal_queue_capacity_batches', 'n/a')} / {b.get('normal_queue_depth_at_window_end', 'n/a')} / {b.get('normal_ending_queue_batches', 'n/a')} / {b.get('normal_in_flight_at_window_end', 'n/a')}",
            f"- Normal backpressure ticks / queue-full events / unsent batches / final drain seconds / drain deadline exceeded: {b.get('normal_producer_backpressure_ticks', 'n/a')} / {b.get('normal_queue_full_events', 'n/a')} / {b.get('normal_unattempted_batch_count', 'n/a')} / {b.get('normal_final_drain_seconds', 'n/a')} / {b.get('normal_drain_deadline_exceeded', 'n/a')}",
            f"- Server requests started / completed / active / settled: {b.get('server_requests_started', 'n/a')} / {b.get('server_requests_completed', 'n/a')} / {b.get('server_requests_active', 'n/a')} / {b.get('server_transactions_settled', 'n/a')}",
            f"- Overall loss conclusion: {summary_metrics.get('overall_loss_count') if summary_metrics.get('overall_loss_count') is not None else 'unknown (reconciliation incomplete or IDs unresolved)'}",
            f"- Normal API ACK p50/p95/p99/max: {b.get('api_ack_ms', {}).get('p50', 'n/a')} / {b.get('api_ack_ms', {}).get('p95', 'n/a')} / {b.get('api_ack_ms', {}).get('p99', 'n/a')} / {b.get('api_ack_ms', {}).get('max', 'n/a')} ms",
            f"- Burst API ACK p50/p95/p99/max: {b.get('burst_api_ack_ms', {}).get('p50', 'n/a')} / {b.get('burst_api_ack_ms', {}).get('p95', 'n/a')} / {b.get('burst_api_ack_ms', {}).get('p99', 'n/a')} / {b.get('burst_api_ack_ms', {}).get('max', 'n/a')} ms",
            f"- Source-to-API ACK p50/p95/p99/max: {b.get('source_to_api_ack_ms', {}).get('p50', 'n/a')} / {b.get('source_to_api_ack_ms', {}).get('p95', 'n/a')} / {b.get('source_to_api_ack_ms', {}).get('p99', 'n/a')} / {b.get('source_to_api_ack_ms', {}).get('max', 'n/a')} ms",
            f"- Auth / ingestion SQL round-trips per batch p50/p95, normal: {b.get('normal', {}).get('database_metrics', {}).get('authentication_sql_statements', {}).get('p50', 'n/a')} / {b.get('normal', {}).get('database_metrics', {}).get('authentication_sql_statements', {}).get('p95', 'n/a')} ; {b.get('normal', {}).get('database_metrics', {}).get('ingestion_sql_statements', {}).get('p50', 'n/a')} / {b.get('normal', {}).get('database_metrics', {}).get('ingestion_sql_statements', {}).get('p95', 'n/a')}",
            f"- Auth / ingestion SQL round-trips per batch p50/p95, burst: {b.get('burst', {}).get('database_metrics', {}).get('authentication_sql_statements', {}).get('p50', 'n/a')} / {b.get('burst', {}).get('database_metrics', {}).get('authentication_sql_statements', {}).get('p95', 'n/a')} ; {b.get('burst', {}).get('database_metrics', {}).get('ingestion_sql_statements', {}).get('p50', 'n/a')} / {b.get('burst', {}).get('database_metrics', {}).get('ingestion_sql_statements', {}).get('p95', 'n/a')}",
            f"- Burst SQL statements per batch p50/p95/p99/max: {b.get('burst_sql_statement_calls_per_batch', {}).get('p50', 'n/a')} / {b.get('burst_sql_statement_calls_per_batch', {}).get('p95', 'n/a')} / {b.get('burst_sql_statement_calls_per_batch', {}).get('p99', 'n/a')} / {b.get('burst_sql_statement_calls_per_batch', {}).get('max', 'n/a')}",
            f"- Normal / burst HTTP response p95 ms: {b.get('batch_response_ms', {}).get('p95', 'n/a')} / {b.get('burst_batch_response_ms', {}).get('p95', 'n/a')}",
            f"- Normal DB pool / auth / transaction / commit p95 ms: {b.get('database_pool_acquisition_ms', {}).get('p95', 'n/a')} / {b.get('authentication_ms', {}).get('p95', 'n/a')} / {b.get('transaction_execution_ms', {}).get('p95', 'n/a')} / {b.get('commit_ms', {}).get('p95', 'n/a')}",
            f"- Burst DB pool / auth / transaction / commit p95 ms: {b.get('burst_database_pool_acquisition_ms', {}).get('p95', 'n/a')} / {b.get('burst_authentication_ms', {}).get('p95', 'n/a')} / {b.get('burst_transaction_execution_ms', {}).get('p95', 'n/a')} / {b.get('burst_commit_ms', {}).get('p95', 'n/a')}",
            f"- DB advisory-lock elapsed p95 ms (server-side, excludes network): {b.get('normal', {}).get('database_metrics', {}).get('advisory_lock_wait_ms', {}).get('p95', 'n/a')} / {b.get('burst', {}).get('database_metrics', {}).get('advisory_lock_wait_ms', {}).get('p95', 'n/a')}",
            f"- Advisory-lock client query / estimated network+driver overhead p95 ms, normal / burst: {b.get('normal', {}).get('database_metrics', {}).get('advisory_lock_query_ms', {}).get('p95', 'n/a')} / {b.get('normal', {}).get('database_metrics', {}).get('advisory_lock_round_trip_ms', {}).get('p95', 'n/a')} ; {b.get('burst', {}).get('database_metrics', {}).get('advisory_lock_query_ms', {}).get('p95', 'n/a')} / {b.get('burst', {}).get('database_metrics', {}).get('advisory_lock_round_trip_ms', {}).get('p95', 'n/a')}",
            f"- Snapshot lock p95 ms normal / burst: {b.get('normal', {}).get('database_metrics', {}).get('snapshot_lock_wait_ms', {}).get('p95', 'n/a')} / {b.get('burst', {}).get('database_metrics', {}).get('snapshot_lock_wait_ms', {}).get('p95', 'n/a')}",
            f"- Retries / failed attempts / total retry scheduling delay / per-batch delay p95: {b.get('retry', 'n/a')} / {b.get('failed_attempt_count', 'n/a')} / {b.get('retry_scheduling_delay_ms', {}).get('total', 'n/a')} / {b.get('retry_scheduling_delay_ms', {}).get('per_batch', {}).get('p95', 'n/a')} ms",
            f"- Attempted / acknowledged / persisted telemetry / persisted receipts: {b.get('attempted_ids_count', 'n/a')} / {b.get('acknowledged_ids_count', 'n/a')} / {b.get('persisted_telemetry_ids_count', 'n/a')} / {b.get('persisted_receipt_ids_count', 'n/a')}",
            f"- Persisted but ACK missing / unsent / confirmed missing / unknown: {b.get('persisted_but_ack_missing_ids_count', 'n/a')} / {b.get('unsent_ids_count', 'n/a')} / {b.get('confirmed_missing_ids_count', 'n/a')} / {b.get('unknown_unverified_ids_count', 'n/a')}",
            f"- Transport exceptions / unresolved HTTP errors / retries / rejects / duplicate DB records / duplicate ACKs: {b.get('transport_exception_attempts', 'n/a')} / {b.get('http_errors', 'n/a')} / {b.get('retry', 'n/a')} / {b.get('rejected', 'n/a')} / {b.get('duplicate_db_records', 'n/a')} / {b.get('idempotent_duplicate_acks', 'n/a')}",
            f"- Database reconciliation / message-ID integrity / scoped cleanup: {b.get('database_reconciliation_available', 'n/a')} / {b.get('message_id_integrity', 'n/a')} / {b.get('cleanup_succeeded', 'n/a')}",
        ]
    if api_database_diagnostics.get("available"):
        pool = api_database_diagnostics.get("pool", {})
        rows += ["", "## API database connection diagnostics (sanitized allowlist)",
            f"- Observer scope: {api_database_diagnostics.get('scope')}; does not observe other Supavisor clients or project-wide connections.",
            f"- Events / truncation / dropped events: {api_database_diagnostics.get('event_count')} / {api_database_diagnostics.get('truncated')} / {api_database_diagnostics.get('dropped_event_count')}",
            f"- Pool size / max overflow / total bounded capacity / timeout / PostgreSQL connect timeout: {pool.get('configured_pool_size', 'n/a')} / {pool.get('configured_max_overflow', 'n/a')} / {pool.get('pool_capacity', 'n/a')} / {pool.get('configured_pool_timeout_seconds', 'n/a')} s / {pool.get('configured_connect_timeout_seconds', 'n/a')} s",
            f"- Peak checked-out / peak overflow / new connections / invalidated / failed connections / invalidated boolean: {pool.get('peak_checked_out_connections', 'n/a')} / {pool.get('peak_overflow', 'n/a')} / {pool.get('new_connection_count', 'n/a')} / {pool.get('invalidated_connection_count', 'n/a')} / {pool.get('failed_connection_count', 'n/a')} / {pool.get('connection_invalidated', 'n/a')}",
            f"- Pool checkout / checkin / physical close event counts: {pool.get('checkout_count', 'n/a')} / {pool.get('checkin_count', 'n/a')} / {pool.get('physical_close_count', 'n/a')}",
            f"- Checkout wait p95/max ms / connection establishment p95/max ms: {pool.get('checkout_wait_ms', {}).get('p95', 'n/a')} / {pool.get('checkout_wait_ms', {}).get('max', 'n/a')} / {pool.get('connection_establishment_ms', {}).get('p95', 'n/a')} / {pool.get('connection_establishment_ms', {}).get('max', 'n/a')}",
            f"- Server identity verification counts (checks / protocol PID equals SQL PID / expected app name preserved / Supavisor-prefixed): {pool.get('connection_identity_checks', 'n/a')} / {pool.get('protocol_pid_matches_server_count', 'n/a')} / {pool.get('application_name_matches_expected_count', 'n/a')} / {pool.get('supavisor_prefixed_application_name_count', 'n/a')}",
            f"- Authorization outcomes: {json.dumps(api_database_diagnostics.get('authorization_outcomes', {}), sort_keys=True)}",
            f"- Safe connection failures: {json.dumps(api_database_diagnostics.get('connection_failures', []), sort_keys=True)}",
            f"- Pool invalidations / pre-ping recovery clues: {json.dumps(api_database_diagnostics.get('invalidations', []), sort_keys=True)}",
            f"- Safe authorization stage timings: {json.dumps(api_database_diagnostics.get('stage_timings', {}), sort_keys=True)}"]
    elif args.api_diagnostics:
        rows += ["", "## API database connection diagnostics", "- Dedicated diagnostics file was unavailable or empty."]
    if connection_budget.get("available"):
        rows += ["", "## Runtime role connection budget (read-only preflight)",
            f"- Role: {connection_budget.get('role')}; actual PostgreSQL CONNECTION LIMIT: {connection_budget.get('runtime_role_connection_limit', 'n/a')}",
            f"- API processes / QueuePool size / max overflow / API pool budget: {connection_budget.get('api_process_count', 'n/a')} / {connection_budget.get('configured_pool_size', 'n/a')} / {connection_budget.get('configured_max_overflow', 'n/a')} / {connection_budget.get('api_pool_connection_budget', 'n/a')}",
            f"- Additional runtime pool budget / other sessions observed / API-owned sessions included in API pool / unverified same-label sessions / genuinely external sessions / reserved: {connection_budget.get('other_runtime_pool_budget', 'n/a')} / {connection_budget.get('observed_other_runtime_connections', 'n/a')} / {connection_budget.get('api_connections_included_in_pool_budget', 'n/a')} / {connection_budget.get('unverified_api_label_connections', 'n/a')} / {connection_budget.get('other_concurrent_runtime_connections', 'n/a')} / {connection_budget.get('reserved_connection_budget', 'n/a')}",
            f"- Additional-runtime sessions included in separate pool budget: {connection_budget.get('additional_connections_in_pool_budget', 'n/a')}; ownership counts by safe process/state label: {json.dumps(connection_budget.get('runtime_sessions_by_process_label', {}), sort_keys=True)}",
            f"- Planned total / remaining capacity / within actual role limit: {connection_budget.get('planned_connection_budget', 'n/a')} / {connection_budget.get('remaining_connection_budget', 'n/a')} / {connection_budget.get('within_role_limit', 'n/a')}",
            f"- External sessions initial / samples / maximum / final; wait resolved: {connection_budget.get('initial_external_session_count', 'n/a')} / {json.dumps(connection_budget.get('external_session_counts_over_window', []))} / {connection_budget.get('maximum_external_session_count_over_window', 'n/a')} / {connection_budget.get('other_concurrent_runtime_connections', 'n/a')}; {connection_budget.get('budget_wait_resolved', 'n/a')}",
            f"- Other idle-session age buckets: {json.dumps(connection_budget.get('other_idle_session_age_buckets', {}), sort_keys=True)}",
            f"- Preflight engine reused / disposed / connection checkouts / new physical connections: {connection_budget.get('preflight_connection_reused', 'n/a')} / {connection_budget.get('preflight_client_engine_disposed', 'n/a')} / {connection_budget.get('preflight_connection_checkouts', 'n/a')} / {connection_budget.get('preflight_physical_connections_created', 'n/a')}",
            f"- Bounded observation samples / window ms / initial-to-final planned budget: {connection_budget.get('budget_observation_samples', 'n/a')} / {connection_budget.get('budget_observation_window_ms', 'n/a')} / {connection_budget.get('initial_planned_connection_budget', 'n/a')} to {connection_budget.get('final_planned_connection_budget', 'n/a')}",
            "- Every visible runtime-role session, including idle/retained sessions, remains in the budget unless exact run-specific application identity and the SQL-observed PostgreSQL backend PID both match the private live-pool registry and fit within that pool's cap. SQL's pg_backend_pid() is authoritative; the protocol BackendKeyData PID is recorded only as a safe equality count. A narrowly recognized `Supavisor - <run label>` session-mode app-name prefix is accepted only with a live SQL-PID registry match. Unknown/re-written labels and unverified sessions stay external. Raw PIDs and app names are never uploaded. In cloud workload runs the same process performs read-only preflight and then reuses its bounded API engine; standalone preflight still disposes its engine.",
            "- OPC UA E2E, when selected, is budgeted as a separate one-connection runtime process and reduces the API pool to two; cleanup/reconciliation uses the separately capped cleanup role."]
    elif args.connection_budget:
        rows += ["", "## Runtime role connection budget", "- Read-only connection budget report is missing or invalid."]
    if args.burst_diagnostic_requested or diagnostic_tested:
        d = sanitized_benchmark if diagnostic_tested else (blocked_before_workload if budget_blocked else {})
        lane = d.get("burst", {}) if isinstance(d.get("burst"), dict) else {}
        db = lane.get("database_metrics", {}) if isinstance(lane.get("database_metrics"), dict) else {}
        query_counts = lane.get("database_query_counts", {}) if isinstance(lane.get("database_query_counts"), dict) else {}
        ack_metrics = d.get("burst_api_ack_ms", {}) if isinstance(d.get("burst_api_ack_ms"), dict) else {}
        rows += ["", "## HTTP burst diagnostic (diagnostic-only; NOT Phase 2.3.1 full acceptance)",
            f"- Status / blocked reason / workload started / selected-test duration: {d.get('status', 'executed' if diagnostic_tested else 'report missing')} / {d.get('block_reason', 'none')} / {d.get('workload_started', diagnostic_tested)} / {d.get('selected_test_duration_seconds', d.get('duration_seconds', 'n/a'))} s",
            f"- Diagnostic-only / diagnostic result: {d.get('diagnostic_only', 'n/a')} / {d.get('diagnostic_passed', 'n/a')}",
            "- Profile: fixed 600 messages, 12 batches × 50, 6 workers; skips the 600-second normal-load stage.",
            f"- Generated / attempted / acknowledged / telemetry persisted / receipts persisted: {d.get('generated_ids_count', 'n/a')} / {d.get('attempted_ids_count', 'n/a')} / {d.get('acknowledged_ids_count', 'n/a')} / {d.get('persisted_telemetry_ids_count', 'n/a')} / {d.get('persisted_receipt_ids_count', 'n/a')}",
            f"- HTTP status / application / transport error categories: {json.dumps(d.get('http_status_error_attempts', {}), sort_keys=True)} / {json.dumps(d.get('failure_categories', {}), sort_keys=True)} / {json.dumps(d.get('transport_error_categories', {}), sort_keys=True)}",
            f"- Safe server SQLSTATE/stage diagnostics / retries: {json.dumps(d.get('server_failure_diagnostics', []), sort_keys=True)} / {d.get('retry', 'n/a')}",
            f"- Telemetry / receipt reconciliation counts / integrity: {d.get('persisted_telemetry_ids_count', 'n/a')} / {d.get('persisted_receipt_ids_count', 'n/a')} / {d.get('message_id_integrity', 'n/a')}; persisted-but-ACK-missing / ACK-but-not-persisted / confirmed-missing / unknown: {d.get('persisted_but_ack_missing_ids_count', 'n/a')} / {d.get('acknowledged_but_not_persisted_ids_count', 'n/a')} / {d.get('confirmed_missing_ids_count', 'n/a')} / {d.get('unknown_unverified_ids_count', 'n/a')}",
            f"- Reconciliation available / server settled / scoped cleanup: {d.get('database_reconciliation_available', 'n/a')} / {d.get('server_transactions_settled', 'n/a')} / {d.get('cleanup_succeeded', 'n/a')}",
            f"- Auth / ingestion SQL query totals: {query_counts.get('authentication_sql_statements', 'n/a')} / {query_counts.get('ingestion_sql_statements', 'n/a')} (per-response p95: {db.get('authentication_sql_statements', {}).get('p95', 'n/a')} / {db.get('ingestion_sql_statements', {}).get('p95', 'n/a')})",
            f"- Pool / transaction / commit / advisory lock p95 ms: {db.get('database_pool_acquisition_ms', {}).get('p95', 'n/a')} / {db.get('transaction_execution_ms', {}).get('p95', 'n/a')} / {db.get('commit_ms', {}).get('p95', 'n/a')} / {db.get('advisory_lock_wait_ms', {}).get('p95', 'n/a')}",
            f"- ACK p50/p95/p99/max ms: {ack_metrics.get('p50', 'n/a')} / {ack_metrics.get('p95', 'n/a')} / {ack_metrics.get('p99', 'n/a')} / {ack_metrics.get('max', 'n/a')}",
            f"- Burst throughput messages/second: {d.get('capacity_burst_messages_per_second', 'n/a')}",
            "- This diagnostic does not satisfy or replace the 600-second/900-message full benchmark acceptance gates."]
    if e2e_tested:
        rows += ["", "## OPC UA simulator → Gateway → temporary SQLite → FastAPI → Supabase",
                 f"- Simulator / Gateway / FastAPI: {sanitized_e2e.get('simulator_started')} / {sanitized_e2e.get('gateway_started')} / {sanitized_e2e.get('fastapi_ready')}",
                 f"- OPC UA telemetry / receipts / machines: {sanitized_e2e.get('telemetry_count')} / {sanitized_e2e.get('receipt_count')} / {sanitized_e2e.get('machine_count')}",
                 f"- Generated / unique DB telemetry / unique receipts / acknowledged: {sanitized_e2e.get('total_generated_messages')} / {sanitized_e2e.get('unique_telemetry_ids')} / {sanitized_e2e.get('unique_receipt_ids')} / {sanitized_e2e.get('acknowledged_messages')}",
                 f"- Pending / in-flight-at-shutdown / ending in-flight / retries / duplicate ACKs / unaccounted: {sanitized_e2e.get('pending_messages')} / {sanitized_e2e.get('in_flight_messages_at_shutdown')} / {sanitized_e2e.get('in_flight_messages')} / {sanitized_e2e.get('retry_count')} / {sanitized_e2e.get('duplicate_count')} / {sanitized_e2e.get('lost_unaccounted_messages')}",
                 f"- ID integrity / SQLite ending pending / error queue / blocked: {sanitized_e2e.get('message_id_integrity')} / {sanitized_e2e.get('gateway_sqlite_queue_end')} / {sanitized_e2e.get('gateway_sqlite_error_queue_end')} / {sanitized_e2e.get('gateway_sqlite_blocked_end')}",
                 f"- Gateway exit / shutdown / drain seconds: {sanitized_e2e.get('gateway_exit_code')} / {sanitized_e2e.get('shutdown_reason')} / {sanitized_e2e.get('shutdown_duration_seconds')} / {sanitized_e2e.get('queue_drain_duration_seconds')}",
                 f"- Shutdown last incomplete stage: {sanitized_e2e.get('shutdown_failure_stage') or 'none reported'}; OPC UA socket fallback: {sanitized_e2e.get('opcua_disconnect_fallback')}",
                 f"- Shutdown stage timings (safe stage names / numeric data): {json.dumps(sanitized_e2e.get('shutdown_stages'), sort_keys=True, separators=(',', ':'))}",
                 f"- E2E / scoped cleanup: {sanitized_e2e.get('e2e_passed')} / {sanitized_e2e.get('cleanup_succeeded')} (separate results)",
                 f"- Failed conditions: {', '.join(sanitized_e2e.get('failed_conditions') or []) or 'none'}",
                 f"- OPC UA gateway timestamp to Supabase persistence p50/p95 (not HTTP ACK round-trip): {sanitized_e2e.get('opcua_to_db_persist_ms_p50')} / {sanitized_e2e.get('opcua_to_db_persist_ms_p95')} ms",
                 "- This is a short synthetic smoke, not a 10-minute capacity test or connection-loss/restart recovery test."]
    if auth_tested:
        rows += ["", "## Supabase Auth / tenant scope",
                 f"- Sign-in A/B: {sanitized_auth.get('login')}",
                 f"- Tenant isolation assertions: {sanitized_auth.get('tenant_isolation')}",
                 f"- Duration: {sanitized_auth.get('duration_seconds', 'n/a')} s"]
    if browser_tested:
        rows += ["", "## Playwright / browser",
                 f"- Login form / sign-in / dashboard: {sanitized_browser.get('auth_form_rendered')} / {sanitized_browser.get('login_succeeded')} / {sanitized_browser.get('dashboard_rendered')}",
                 f"- Failure stage/category: {sanitized_browser.get('stage', 'n/a')} / {sanitized_browser.get('error_category', 'none')}",
                 f"- Duration: {sanitized_browser.get('duration_seconds', 'n/a')} s"]
    rows += ["", "## Not measured by this run", ""] + [f"- {item}" for item in summary["not_measured_in_this_cloud_workflow"]]
    rows += ["", "No DSN, passwords, API keys, bearer tokens, certificate contents, or raw service logs are included.", ""]
    (out / "cloud-integration-report.md").write_text("\n".join(rows), encoding="utf-8")
    print(f"Sanitized reports written: {out / 'cloud-integration-report.json'} and .md")
    return 0 if selected_checks_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
