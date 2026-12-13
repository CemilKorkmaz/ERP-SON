import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_report_only_serializes_allowlisted_metrics_and_never_secrets(tmp_path):
    benchmark = tmp_path / "benchmark.json"
    auth = tmp_path / "auth.json"
    browser = tmp_path / "browser.json"
    benchmark.write_text(json.dumps({
        "run_id": "run123", "duration_seconds": 600, "normal_generated": 900,
        "total_generated_including_burst": 1500, "accepted": 1500, "inserted": 1500,
        "duplicates": 0, "retry": 0, "rejected": 0, "http_errors": 0,
        "normal_message_rate": 1.5, "capacity_burst_messages_per_second": 100,
        "api_ack_ms": {"p50": 10, "p95": 20}, "source_to_api_ack_ms": {"p50": 11, "p95": 21},
        "message_id_integrity": True, "cleanup_succeeded": True,
        "database_url": "postgresql://user:DO_NOT_LEAK@host/db", "access_token": "JWT_DO_NOT_LEAK",
    }))
    auth.write_text(json.dumps({"test": "auth", "passed": True, "password": "PASSWORD_DO_NOT_LEAK",
                                "access_token": "AUTH_TOKEN_DO_NOT_LEAK", "login": {"a": True, "b": True}}))
    browser.write_text(json.dumps({"test": "browser", "passed": True, "dashboard_rendered": True,
                                   "stage": "dashboard", "error_category": None, "secrets_written": False,
                                   "email": "PRIVATE_DO_NOT_LEAK"}))
    output = tmp_path / "reports"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--benchmark", str(benchmark), "--auth", str(auth), "--browser", str(browser),
        "--workflow-status", "success", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    for forbidden in ("DO_NOT_LEAK", "PASSWORD", "JWT", "postgresql://", "PRIVATE"):
        assert forbidden not in rendered
        assert forbidden not in markdown
    report = json.loads(rendered)
    assert report["metrics"]["generated_message_count"] == 1500
    assert report["metrics"]["recorded_message_count"] == 1500
    assert report["metrics"]["starting_queue_count"] is None
    assert report["metrics"]["ending_queue_count"] is None
    assert report["metrics"]["api_ack_latency_ms_p95"] == 20
    assert report["playwright_browser_smoke"]["dashboard_rendered"] is True
    assert report["playwright_browser_smoke"]["stage"] == "dashboard"
    assert report["playwright_browser_smoke"]["secrets_written"] is False
    assert "MQTT broker QoS/application ACK path" in report["not_measured_in_this_cloud_workflow"]


def test_benchmark_report_reconciliation_gate_and_nested_metrics_are_allowlisted(tmp_path):
    benchmark = tmp_path / "benchmark-rich.json"
    benchmark.write_text(json.dumps({
        "run_id": "a1b2c3d4e5f6", "scope": "private connection string DO_NOT_LEAK",
        "fixture_profile": "phase231_ci", "duration_seconds": 606,
        "normal_window_duration_seconds": 600, "normal_sampling_seconds": 2,
        "normal_generated": 900, "total_generated_including_burst": 1500,
        "accepted": 1500, "inserted": 1500, "duplicates": 0,
        "duplicate_db_records": 0, "idempotent_duplicate_acks": 0, "retry": 0,
        "failed_attempt_count": 0, "rejected": 0, "http_errors": 0,
        "unresolved_http_errors": 0, "transport_exception_attempts": 0,
        "transport_error_categories": {"ReadError": 1, "private endpoint DO_NOT_LEAK": 2},
        "http_status_error_attempts": {"503": 1, "private status DO_NOT_LEAK": 1},
        "failure_categories": {"database_retry": 2, "Bearer secret DO_NOT_LEAK": 1},
        "normal_message_rate": 1.5, "normal_acknowledged_rate": 1.5,
        "capacity_burst_messages_per_second": 100, "burst_generated_rate_per_second": 100,
        "burst_elapsed_seconds": 6, "batches_submitted": 30,
        "batches_successfully_acknowledged": 30, "burst_batches_submitted": 12,
        "burst_batch_size": 50, "burst_workers": 6,
        "generated_ids_count": 1500, "attempted_ids_count": 1500,
        "acknowledged_ids_count": 1500, "persisted_telemetry_ids_count": 1500,
        "persisted_receipt_ids_count": 1500, "persisted_but_ack_missing_ids_count": 0,
        "acknowledged_but_not_persisted_ids_count": 0, "unsent_ids_count": 0,
        "confirmed_missing_ids_count": 0, "unknown_unverified_ids_count": 0,
        "database_reconciliation_available": True, "message_id_integrity": True,
        "server_transactions_settled": True, "normal_drain_deadline_exceeded": False,
        "normal_ending_queue_batches": 0, "cleanup_succeeded": True, "duplicate_telemetry_records": 0,
        "duplicate_receipt_records": 0,
        "burst_sql_statement_calls_per_batch": {"count": 12, "p50": 5, "p95": 5, "p99": 5, "max": 5},
        "api_ack_ms": {"count": 900, "p50": 10, "p95": 20, "p99": 30, "max": 40},
        "burst_api_ack_ms": {"count": 12, "p50": 20, "p95": 30, "p99": 40, "max": 50,
                              "access_token": "DO_NOT_LEAK"},
        "normal": {"generated": 900, "attempted": 900, "acknowledged": 900,
                   "api_ack_ms": {"count": 900, "p95": 20, "password": "DO_NOT_LEAK"},
                   "database_metrics": {"commit_ms": {"count": 900, "p95": 2},
                                        "authentication_sql_statements": {"count": 900, "p50": 1, "p95": 1},
                                        "ingestion_sql_statements": {"count": 900, "p50": 6, "p95": 7},
                                        "dsn": "DO_NOT_LEAK"}},
        "burst": {"generated": 600, "attempted": 600, "acknowledged": 600},
        "message_ids": ["DO_NOT_LEAK"], "database_url": "postgresql://DO_NOT_LEAK",
        "run_error": None,
    }))
    output = tmp_path / "benchmark-rich-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--benchmark", str(benchmark), "--benchmark-requested", "--workflow-status", "success",
        "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    for forbidden in ("DO_NOT_LEAK", "postgresql://", "message_ids", "access_token", "private endpoint"):
        assert forbidden not in rendered
        assert forbidden not in markdown
    report = json.loads(rendered)
    clean = report["benchmark"]
    assert clean["scope"] == "fixed synthetic test fixture only"
    assert clean["transport_error_categories"] == {"ReadError": 1, "other": 2}
    assert clean["http_status_error_attempts"] == {"503": 1, "other": 1}
    assert clean["normal"]["database_metrics"]["commit_ms"]["p95"] == 2
    assert clean["normal"]["database_metrics"]["authentication_sql_statements"]["p95"] == 1
    assert clean["normal"]["database_metrics"]["ingestion_sql_statements"]["p95"] == 7
    assert clean["burst_api_ack_ms"]["p95"] == 30
    assert report["metrics"]["unknown_unverified_id_count"] == 0
    assert report["metrics"]["estimated_lost_message_count"] == 0
    assert report["metrics"]["burst_api_ack_latency_ms_p95"] == 30
    assert report["selected_checks_passed"] is True


def test_requested_benchmark_fails_if_reconciliation_is_unknown(tmp_path):
    benchmark = tmp_path / "benchmark-unverified.json"
    benchmark.write_text(json.dumps({
        "normal_generated": 900, "total_generated_including_burst": 1500,
        "accepted": 900, "inserted": 900, "http_errors": 1, "rejected": 0,
        "message_id_integrity": False, "cleanup_succeeded": True,
        "database_reconciliation_available": False, "unknown_unverified_ids_count": 600,
        "unsent_ids_count": 0, "confirmed_missing_ids_count": 0,
    }))
    output = tmp_path / "benchmark-unverified-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--benchmark", str(benchmark), "--benchmark-requested", "--workflow-status", "success",
        "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode != 0
    report = json.loads((output / "cloud-integration-report.json").read_text())
    assert report["selected_checks_passed"] is False
    assert report["metrics"]["estimated_lost_message_count"] is None
    assert report["metrics"]["unknown_unverified_id_count"] == 600
    assert "benchmark_id_reconciliation_incomplete" in report["metrics"]["failed_tests"]


def test_failed_browser_report_stays_sanitized_and_separate_from_preflight(tmp_path):
    browser = tmp_path / "browser-failed.json"
    browser.write_text(json.dumps({
        "test": "browser", "passed": False, "stage": "login_result",
        "error_category": "login_rejected", "secrets_written": False,
        "email": "PRIVATE_BROWSER_EMAIL", "password": "PRIVATE_BROWSER_PASSWORD",
        "storage_state": {"access_token": "PRIVATE_BROWSER_JWT"},
    }))
    preflight = tmp_path / "preflight-passed"
    preflight.touch()
    output = tmp_path / "failed-reports"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--browser", str(browser), "--browser-requested", "--workflow-status", "failure",
        "--preflight-passed-file", str(preflight), "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode != 0
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    for forbidden in ("PRIVATE_BROWSER_EMAIL", "PRIVATE_BROWSER_PASSWORD", "PRIVATE_BROWSER_JWT", "storage_state"):
        assert forbidden not in rendered
        assert forbidden not in markdown
    report = json.loads(rendered)
    assert report["read_only_preflight_passed"] is True
    assert report["playwright_browser_smoke"]["stage"] == "login_result"
    assert report["playwright_browser_smoke"]["error_category"] == "login_rejected"
    assert report["selected_checks_passed"] is False


def test_report_allowlists_optional_opcua_e2e_and_reports_scoped_cleanup(tmp_path):
    e2e = tmp_path / "e2e.json"
    e2e.write_text(json.dumps({
        "test": "opcua_gateway_sqlite_fastapi_supabase", "project_ref": "dycumykhciwzplyiqftz",
        "duration_seconds": 12.5, "simulator_started": True, "gateway_started": True,
        "fastapi_ready": True, "gateway_process_exit_zero": True, "gateway_exit_code": 0,
        "shutdown_reason": "signal_sigterm", "shutdown_duration_seconds": 0.3,
        "queue_drain_duration_seconds": 0.25, "total_generated_messages": 9,
        "unique_telemetry_ids": 9, "unique_receipt_ids": 9, "acknowledged_messages": 9,
        "pending_messages": 0, "in_flight_messages": 0, "in_flight_messages_at_shutdown": 1,
        "retry_count": 0,
        "duplicate_count": 0, "duplicate_enqueue_count": 0, "lost_unaccounted_messages": 0,
        "telemetry_count": 9, "receipt_count": 9, "machine_count": 3, "source_opcua_only": True,
        "message_id_integrity": True, "e2e_passed": True, "failed_conditions": [],
        "shutdown_parent_budget_seconds": 51.0,
        "shutdown_failure_stage": "opcua_disconnected",
        "opcua_disconnect_fallback": False,
        "shutdown_stages": {
            "signal_received": {"completed": True, "elapsed_seconds": 0.0, "duration_seconds": 0.0},
            "opcua_disconnected": {"completed": False, "elapsed_seconds": 2.5, "duration_seconds": 2.5,
                                   "secret": "DO_NOT_LEAK_STAGE"},
            "attacker_controlled": {"credential": "DO_NOT_LEAK_STAGE"},
        },
        "gateway_sqlite_queue_start": 0,
        "gateway_sqlite_queue_end": 0, "gateway_sqlite_error_queue_end": 0,
        "gateway_sqlite_blocked_end": 0, "opcua_to_db_persist_ms_p50": 12.0,
        "opcua_to_db_persist_ms_p95": 25.0, "cleanup_attempted": True,
        "cleanup_succeeded": True, "passed": True, "dsn": "postgresql://SECRET_NOT_LOGGED",
        "access_token": "JWT_NOT_LOGGED", "message_ids": ["RAW_ID_NOT_LOGGED"],
    }))
    output = tmp_path / "e2e-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--opcua-e2e", str(e2e), "--opcua-e2e-requested",
        "--workflow-status", "success", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    for forbidden in ("SECRET_NOT_LOGGED", "JWT_NOT_LOGGED", "RAW_ID_NOT_LOGGED", "postgresql://", "DO_NOT_LEAK_STAGE", "attacker_controlled"):
        assert forbidden not in rendered
        assert forbidden not in markdown
    report = json.loads(rendered)
    assert report["opcua_gateway_supabase_e2e"]["cleanup_succeeded"] is True
    assert report["opcua_gateway_supabase_e2e"]["e2e_passed"] is True
    assert report["metrics"]["generated_message_count"] == 9
    assert report["metrics"]["recorded_message_count"] == 9
    assert report["metrics"]["acknowledged_message_count"] == 9
    assert report["metrics"]["lost_unaccounted_message_count"] == 0
    assert report["metrics"]["gateway_exit_code"] == 0
    assert report["metrics"]["in_flight_at_shutdown_count"] == 1
    assert "Failed conditions: none" in markdown
    assert report["metrics"]["starting_queue_count"] == 0
    assert report["metrics"]["ending_queue_count"] == 0
    assert report["metrics"]["api_ack_latency_ms_p95"] is None
    assert report["metrics"]["opcua_to_db_persist_latency_ms_p95"] == 25.0
    assert report["metrics"]["shutdown_stages"]["signal_received"]["completed"] is True
    assert report["metrics"]["shutdown_stages"]["opcua_disconnected"]["elapsed_seconds"] == 2.5
    assert "attacker_controlled" not in report["metrics"]["shutdown_stages"]
    assert report["metrics"]["shutdown_failure_stage"] == "opcua_disconnected"
    assert report["metrics"]["shutdown_parent_budget_seconds"] == 51.0


def test_ci_benchmark_profile_is_distinct_from_mac_fixture():
    import importlib.util
    script = ROOT / "scripts/phase231_mac_benchmark.py"
    spec = importlib.util.spec_from_file_location("phase231_bench", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    mac = module.FIXTURE_PROFILES["phase22"]
    ci = module.FIXTURE_PROFILES["phase231_ci"]
    assert ci["tenant_id"] == mac["tenant_id"]  # both remain under synthetic tenant A
    assert ci["factory_id"] != mac["factory_id"]
    assert ci["gateway_id"] != mac["gateway_id"]
    assert ci["machines"].isdisjoint(mac["machines"])


def test_cloud_env_preparation_fails_closed_without_secret_echo(tmp_path):
    env_file = tmp_path / "phase231-cloud-env.sh"
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_ENV": str(tmp_path / "unused-github-env"),
        "ERPSON_CLOUD_TEST_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": "dycumykhciwzplyiqftz",
        "ERPSON_EXPECTED_DB_HOST": "db.example.invalid",
        "ERPSON_SUPABASE_CA_B64": "NOT_A_CERT",
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_runtime:SECRET_NOT_FOR_LOG@db.example.invalid/postgres",
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py")],
                            env=env, capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert "SECRET_NOT_FOR_LOG" not in result.stdout + result.stderr
    assert not env_file.exists() or "DATABASE_URL=" not in env_file.read_text()


def test_gateway_backlog_report_is_in_general_report_and_duration_is_selected(tmp_path):
    gateway = tmp_path / "gateway-backlog.json"
    gateway.write_text(json.dumps({
        "test": "gateway_historical_backlog_with_live_opcua",
        "profile": "phase232_gateway_backlog", "status": "passed", "passed": True,
        "duration_seconds": 42.5, "historical_source_count": 3500,
        "historical_acknowledged": 3500, "live_source_count": 180,
        "live_acknowledged": 180, "historical_backlog_drain_seconds": 195.75,
        "live_source_to_ack_p95_ms": 158257.513, "demoted_message_count": 123,
        "live_ack_over_10s_count": 90,
        "live_delivery_delays": {"over_5s": 150, "over_10s": 90, "over_30s": 20, "over_60s": 2},
        "source_sampling_gap_count": 1, "ack_delivery_gap_count": 80,
        "db_arrival_gap_count": 75, "latest_snapshot_age_ms": 1100,
        "per_machine_latest_state_gaps": {
            f"machine_{i}": {"latest_snapshot_age_ms": 900 + i * 100,
                             "source_sampling_gap_count": i - 1,
                             "snapshot_update_gap_count": None}
            for i in range(1, 4)},
        "real_supabase_execution": True, "supavisor_behavior_verified": False,
        "timing_coverage_notes": "Gateway stages use monotonic clocks; FastAPI reports per-batch auth/pool/transaction/commit durations and server-receive UTC. Latest-snapshot update gaps/ages are inferred from persisted source timestamps and DB arrival times; cross-host clock uncertainty remains unmeasured. API durations are batch-level mapped to each message.",
        "message_ids": ["PRIVATE_MESSAGE_ID"], "token": "TOKEN_DO_NOT_LEAK",
    }))
    output = tmp_path / "gateway-general-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--gateway-backlog", str(gateway), "--gateway-backlog-requested",
        "--workflow-status", "success", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    assert "TOKEN_DO_NOT_LEAK" not in rendered + markdown
    assert "PRIVATE_MESSAGE_ID" not in rendered + markdown
    report = json.loads(rendered)
    assert report["selected_checks_passed"] is True
    assert report["metrics"]["selected_test_duration_seconds"] == 42.5
    assert report["metrics"]["gateway_backlog_live_source_to_ack_p95_ms"] == 158257.513
    assert report["gateway_backlog_e2e"]["real_supabase_execution"] is True
    assert report["gateway_backlog_e2e"]["supavisor_behavior_verified"] is False
    assert report["gateway_backlog_e2e"]["timing_coverage_notes"] is not None
    assert "Gateway historical backlog and live telemetry" in markdown
    assert "158257.513" in markdown


def test_phase252_mqtt_cloud_report_sanitizes_runtime_pool_evidence_and_raw_ids(tmp_path):
    mqtt = tmp_path / "gateway-mqtt.json"
    phase_cohorts = {}
    for index, (phase, count, require_source_read) in enumerate((
            ("historical_backlog", 3500, False),
            ("mqtt_comparison", 8, True),
            ("broker_recovery", 9, True),
            ("http_comparison", 7, True))):
        phase_cohorts[phase] = {
            "cohort_id_set_sha256": f"{index + 1:x}" * 64,
            "cohort_count": count, "generated_count": count,
            "source_read_count": count if require_source_read else 0,
            "attempted_count": count, "gateway_application_ack_count": count,
            "gateway_acknowledged_count": count, "persisted_telemetry_count": count,
            "receipt_count": count, "duplicate_telemetry_rows": 0,
            "duplicate_receipt_rows": 0, "cohort_pending_count": 0,
            "cohort_error_count": 0, "queue_pending_count": 2,
            "require_source_read": require_source_read, "elapsed_seconds": 3.5,
            "deadline_seconds": 180, "passed": True,
            "private_message_id": "RAW_PHASE_COHORT_ID",
        }
    mqtt.write_text(json.dumps({
        "schema_version": 2, "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt", "status": "blocked", "passed": False,
        "workload_started": False, "secret_free": True,
        "tested_commit": "a" * 40, "run_id": "a1b2c3d4e5f67890",
        "github_run_id": "123456789", "github_run_attempt": "2",
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failure_category": "preflight_blocked", "failed_conditions": ["preflight_blocked"],
        "phase_cohort_reconciliation": phase_cohorts,
        "database_sqlstate_summary": {"failure_event_count": 1,
            "sqlstate_counts": {"53300": 1, "NOT_A_CODE": 5},
            "error_category_counts": {"postgres_connection_limit": 1, "private": 3}},
        "sender_health_evidence": {"metric_sample_count": 19, "healthy": True,
            "send_calls": 12, "successful_send_calls": 11, "application_ack_progress": 30,
            "acknowledged_messages": 30,
            "network_loop_alive": True, "sender_task_alive": True,
            "last_exception_class": "MqttPublishFailure", "url": "mqtts://private"},
        "paho_failure_summary": {"failure_event_count": 2, "recoverable_event_count": 2,
            "paho_return_codes": [{"code": 4, "symbol": "CONN_REFUSED", "count": 2},
                {"code": 5, "symbol": "PRIVATE_SECRET", "count": 9},
                {"code": 6, "symbol": ["PRIVATE_SECRET"], "count": 1}],
            "exception_classes": ["MqttPublishFailure", "mqtts://private"]},
        "initial_witness_evidence": {"witness_count": 3,
            "gateway_application_ack_count": 3, "sqlite_acknowledged_count": 3,
            "persisted_telemetry_count": 3, "persisted_receipt_count": 3,
            "outbound_pending_count": 0, "duplicate_telemetry_rows": 0,
            "duplicate_receipt_rows": 0, "all_gateway_application_acked": True,
            "all_sqlite_acknowledged": True, "all_persisted": True,
            "all_receipts_present": True, "witness_id_set_sha256": "a" * 64,
            "private_message_id": "PRIVATE_INITIAL_WITNESS_ID"},
        "initial_queue_drain_evidence": {
            "drain_timeout_seconds": 20, "sampling_interval_seconds": .5,
            "initial_source_count": 3, "initial_application_ack_count": 3,
            "drained": False, "timed_out": True, "waited_seconds": 20,
            "sample_count": 2, "queue_samples_unavailable": 0,
            "queue_at_drain_start": {"pending": 1, "live_pending": 1,
                "history_pending": 0, "in_flight": 1, "blocked_pending": 0,
                "failed": 0, "error_queue": 0, "retry_deferred": 0,
                "oldest_pending_age_seconds": 2.5,
                "retry_categories": {"mqtt_publish_conn_lost": 1,
                    "private diagnostic details": 9}, "message_id": "PRIVATE_INITIAL_DRAIN_ID"},
            "queue_at_timeout": {"pending": 1, "live_pending": 1,
                "history_pending": 0, "in_flight": 1, "blocked_pending": 0,
                "failed": 0, "error_queue": 0, "retry_deferred": 0,
                "source_read_count": 5, "application_ack_count": 3},
            "samples": [{"sample_stage": "timeout", "elapsed_seconds": 20,
                "sampled_unix_seconds": 1760000000.5,
                "observation_duration_ms": 1.2,
                "queue": {"pending": 1, "live_pending": 1, "history_pending": 0,
                    "in_flight": 1, "blocked_pending": 0, "failed": 0,
                    "error_queue": 0, "retry_deferred": 0},
                "sender": {"successful_send_calls": 9, "send_calls": 11,
                    "acknowledged_messages": 3, "mqtt_transport_metrics": {
                        "published": 8, "broker_puback": 8, "application_ack": 0,
                        "application_ack_latency_ms": {"count": 0, "p50": None,
                            "p95": None, "max": None}, "private": "DROP_ME"}},
                "consumer": {"sample_age_seconds": .1, "sample_count": 8,
                    "queue_size": 1, "unfinished_tasks": 1, "worker_count": 2,
                    "workers_alive": 2, "worker_active": 1,
                    "worker_batches_started": 8, "worker_batches_completed": 7,
                    "persist_batch_count": 7, "persist_message_count": 8,
                    "persist_failure_count": 0, "accepted": 0, "ack_published": 3,
                    "active_workers": 1, "batches_started": 8, "batches_completed": 7,
                    "seconds_since_last_batch_started": .1,
                    "seconds_since_last_batch_completed": .2,
                    "persistence_timing": {"db_transaction_ms": {"count": 7,
                        "total": 14, "p50": 2, "p95": 3, "max": 4},
                        "advisory_lock_wait_ms": {"count": 7, "total": 7,
                            "p50": 0.5, "p95": 1.0, "max": 1.0},
                        "snapshot_lock_wait_ms": {"count": 7, "total": 2.1,
                            "p50": 0.2, "p95": 0.4, "max": 0.4}},
                    "persistence_timing_window_batches": 7,
                    "password": "REPORT_SECRET"},
                "source_rate_per_second": 1, "application_ack_rate_per_second": 0}],
            "classification": {"classification": "application_ack_delay_or_loss",
                "observed_classifications": ["application_ack_delay_or_loss", "private-class"],
                "pending_delta": 1, "peak_pending": 2, "small_queue_limit": 3,
                "growing_backlog_windows": 0, "published_delta": 5,
                "broker_puback_delta": 5, "application_ack_delta": 0,
                "sender_healthy": True,
                "source_rate_per_second": 1, "application_ack_rate_per_second": 0,
                "message_id": "PRIVATE_INITIAL_DRAIN_ID"},
            "delay_probe": {"enabled": True, "requested_delay_ms": 4500,
                "requested_delay_count": 1, "entered_count": 1, "applied_count": 1,
                "total_observed_delay_ms": 4510,
                "fault_entered": True, "fault_applied": True,
                "fingerprint_match": True, "fault_delay_matches": True,
                "observed_delay_ms": 4510, "sample_count_during_delay": 8,
                "queue_peak_pending_during_delay": 1,
                "oldest_pending_age_peak_seconds_during_delay": 4.5,
                "active_worker_sample_count": 8,
                "source_generation_rate_per_second": 1.5,
                "application_ack_rate_per_second": .5,
                "application_ack_delta": 2, "passed": True,
                "private_message_id": "PRIVATE_INITIAL_DRAIN_ID"},
            "paho_failure_summary": {"failure_event_count": 1,
                "recoverable_event_count": 1,
                "paho_return_codes": [{"code": 7, "symbol": "CONN_LOST", "count": 1}],
                "exception_classes": ["ConnectionError"]},
            "failure_time_sender_progress": {"successful_send_calls": 9,
                "send_calls": 11, "acknowledged_messages": 3,
                "mqtt_transport_metrics": {"application_ack": 0, "published": 8,
                    "broker_puback": 8}},
            "failure_time_consumer_state": {"sample_age_seconds": .1,
                "metrics": {"worker_active": 1, "accepted": 0, "ack_published": 3},
                "worker_activity": {"active_workers": 1, "batches_started": 8,
                    "batches_completed": 7}},
            "failure_time_paho_summary": {"failure_event_count": 0,
                "recoverable_event_count": 0, "paho_return_codes": [],
                "exception_classes": []},
            "failure_time_retry_categories": {"mqtt_publish_conn_lost": 1,
                "raw secret": 7},
            "diagnostic_collection_complete": True,
        },
        "failure_time_queue_measurements": {"pending": 1, "live_pending": 1,
            "in_flight": 1, "private": "DROP_ME"},
        "queue_after_source_stop": {"pending": 1, "live_pending": 1,
            "in_flight": 1, "application_ack_count": 3},
        "queue_after_drain": {"pending": 0, "in_flight": 0},
        "queue_after_graceful_shutdown": None,
        "sender_after_source_stop": {"mqtt_transport_metrics": {
            "published": 10, "broker_puback": 9, "application_ack": 8,
            "private": "DROP_ME"}, "mqtt_sender_lifecycle": {
                "healthy": True, "successful_send_calls": 8, "last_ack_count": 1}},
        "gateway_shutdown_progress": {"shutdown_reason": "normal_exit",
            "queue_after_source_stop": {"pending": 1},
            "queue_after_drain": {"pending": 0},
            "sender_after_source_stop": {"mqtt_transport_metrics": {
                "application_ack": 8}},
            "mqtt_sender_lifecycle": {"healthy": True, "successful_send_calls": 8},
            "mqtt_sender_healthy": True, "drain_timed_out": False},
        "connection_budget": {
            "role_limit": 4, "api_pool_size": 3, "max_overflow": 0,
            "reserved_connections": 1, "planned_total_with_reserve": 4,
            "peak_runtime_sessions": 3, "runtime_session_sample_count": 22,
            "runtime_session_monitor_error_count": 0,
            "peak_checked_out_connections": 3, "api_process_count": 1,
            "gateway_direct_database_clients": 0, "shared_api_mqtt_engine": True,
        },
        "database_url": "postgresql://user:REPORT_SECRET@host/private",
        "access_token": "JWT_REPORT_SECRET", "message_ids": ["RAW_PHASE252_ID"],
    }))
    output = tmp_path / "mqtt-general-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--gateway-mqtt", str(mqtt), "--gateway-mqtt-requested",
        "--workflow-status", "success", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode != 0
    rendered = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    for forbidden in ("REPORT_SECRET", "JWT", "RAW_PHASE252_ID", "RAW_PHASE_COHORT_ID",
                      "PRIVATE_INITIAL_DRAIN_ID", "PRIVATE_INITIAL_WITNESS_ID", "postgresql://",
                      "private diagnostic details", "raw secret"):
        assert forbidden not in rendered + markdown
    report = json.loads(rendered)
    budget = report["gateway_mqtt_phase252"]["connection_budget"]
    assert budget["peak_runtime_sessions"] == 3
    assert budget["runtime_session_sample_count"] == 22
    assert budget["runtime_session_monitor_error_count"] == 0
    assert budget["peak_checked_out_connections"] == 3
    clean_mqtt = report["gateway_mqtt_phase252"]
    assert clean_mqtt["tested_commit"] == "a" * 40
    assert clean_mqtt["github_run_id"] == "123456789"
    assert clean_mqtt["github_run_attempt"] == 2
    assert clean_mqtt["database_sqlstate_summary"]["sqlstate_counts"] == {"53300": 1}
    assert clean_mqtt["database_sqlstate_summary"]["error_category_counts"] == {"postgres_connection_limit": 1}
    assert clean_mqtt["sender_health_evidence"]["healthy"] is True
    assert clean_mqtt["sender_health_evidence"]["application_ack_progress"] == 30
    witness = clean_mqtt["initial_witness_evidence"]
    assert witness["witness_count"] == witness["gateway_application_ack_count"] == 3
    assert witness["persisted_telemetry_count"] == witness["persisted_receipt_count"] == 3
    assert witness["all_gateway_application_acked"] is True
    assert witness["all_persisted"] is witness["all_receipts_present"] is True
    cohorts = clean_mqtt["phase_cohort_reconciliation"]
    assert set(cohorts) == {"historical_backlog", "mqtt_comparison", "broker_recovery", "http_comparison"}
    assert cohorts["historical_backlog"]["cohort_count"] == 3500
    assert cohorts["historical_backlog"]["source_read_count"] == 0
    assert cohorts["mqtt_comparison"]["queue_pending_count"] == 2
    assert cohorts["broker_recovery"]["passed"] is True
    drain = clean_mqtt["initial_queue_drain_evidence"]
    assert drain["timed_out"] is True
    assert drain["queue_at_drain_start"]["pending"] == 1
    assert drain["queue_at_timeout"]["application_ack_count"] == 3
    assert drain["classification"]["classification"] == "application_ack_delay_or_loss"
    assert drain["classification"]["application_ack_delta"] == 0
    assert drain["samples"][0]["sender"]["mqtt_transport_metrics"]["application_ack"] == 0
    assert drain["samples"][0]["sender"]["mqtt_transport_metrics"][
        "application_ack_latency_ms"]["p50"] is None
    assert drain["samples"][0]["consumer"]["metrics"]["worker_active"] == 1
    assert drain["samples"][0]["consumer"]["metrics"]["persist_batch_count"] == 7
    assert drain["samples"][0]["consumer"]["persistence_timing"][
        "db_transaction_ms"]["p95"] == 3
    assert drain["samples"][0]["consumer"]["persistence_timing"][
        "advisory_lock_wait_ms"]["p95"] == 1
    assert drain["samples"][0]["consumer"]["persistence_timing"][
        "snapshot_lock_wait_ms"]["max"] == 0.4
    assert drain["samples"][0]["sampled_unix_seconds"] == 1760000000.5
    assert drain["queue_at_timeout"]["oldest_pending_age_seconds"] is None
    assert drain["classification"]["observed_classifications"] == [
        "application_ack_delay_or_loss"]
    assert drain["delay_probe"]["passed"] is True
    assert drain["delay_probe"]["observed_delay_ms"] == 4510
    assert drain["delay_probe"]["applied_count"] == drain["delay_probe"]["requested_delay_count"] == 1
    assert drain["delay_probe"]["total_observed_delay_ms"] == 4510
    assert drain["paho_failure_summary"]["paho_return_codes"] == [
        {"code": 7, "symbol": "CONN_LOST", "count": 1}]
    assert drain["queue_at_drain_start"]["retry_categories"] == {"mqtt_publish_conn_lost": 1}
    assert clean_mqtt["failure_time_queue_measurements"]["pending"] == 1
    assert clean_mqtt["queue_after_source_stop"]["pending"] == 1
    assert clean_mqtt["queue_after_drain"]["pending"] == 0
    assert clean_mqtt["gateway_shutdown_progress"]["shutdown_reason"] == "normal_exit"
    assert clean_mqtt["sender_after_source_stop"]["mqtt_transport_metrics"]["application_ack"] == 8
    assert "Initial readiness / classification" in markdown
    assert "Initial witness count / Gateway application ACK / persisted telemetry" in markdown
    assert "Controlled persistence-delay probe" in markdown
    assert "Failure-time pending / in-flight / application-ACK progress" in markdown
    assert clean_mqtt["paho_failure_summary"]["paho_return_codes"] == [
        {"code": 4, "symbol": "CONN_REFUSED", "count": 2}]
    assert "mqtts://private" not in rendered + markdown
    assert "private" not in clean_mqtt["database_sqlstate_summary"]["error_category_counts"]
    assert "Phase 2.5.2 protected Gateway MQTT transport" in markdown


def test_phase252_cohort_report_schema_exports_only_allowlisted_count_evidence():
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_integration_report import sanitize_gateway_mqtt

    phases = {}
    for index, (name, count, require_source_read) in enumerate((
            ("historical_backlog", 3500, False),
            ("mqtt_comparison", 12, True),
            ("broker_recovery", 21, True),
            ("http_comparison", 11, True))):
        phases[name] = {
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
            "queue_pending_count": 3,
            "require_source_read": require_source_read,
            "elapsed_seconds": 7.5,
            "deadline_seconds": 180,
            "passed": True,
            "message_ids": ["PRIVATE_COHORT_MESSAGE_ID"],
            "database_url": "postgresql://private",
        }
    clean = sanitize_gateway_mqtt({"phase_cohort_reconciliation": phases}, requested=True)
    cohorts = clean["phase_cohort_reconciliation"]
    assert set(cohorts) == set(phases)
    assert cohorts["historical_backlog"]["cohort_count"] == 3500
    assert cohorts["historical_backlog"]["source_read_count"] == 0
    assert cohorts["mqtt_comparison"]["queue_pending_count"] == 3
    assert cohorts["broker_recovery"]["passed"] is True
    rendered = json.dumps(clean, sort_keys=True)
    assert "PRIVATE_COHORT_MESSAGE_ID" not in rendered
    assert "postgresql://" not in rendered
    assert "message_ids" not in rendered


def test_phase252_forged_ack_probe_diagnostic_is_allowlisted_and_secret_free():
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_integration_report import sanitize_gateway_mqtt

    clean = sanitize_gateway_mqtt({
        "failure_code": "mqtt_forged_ack_probe_publish_failed",
        "forged_ack_probe_diagnostic": {
            "status": "failed", "broker_puback_observed": False,
            "failure_reason": "publisher_exception",
            "publisher_exception_class": "RuntimeError", "waited_seconds": 0.25,
            "message_id": "PRIVATE_ID", "exception_message": "PRIVATE_PAYLOAD",
        },
    }, requested=True)

    assert clean["failure_code"] == "mqtt_forged_ack_probe_publish_failed"
    assert clean["forged_ack_probe_diagnostic"] == {
        "status": "failed", "broker_puback_observed": False,
        "failure_reason": "publisher_exception",
        "publisher_exception_class": "RuntimeError", "waited_seconds": 0.25,
    }
    assert "PRIVATE_ID" not in json.dumps(clean)
    assert "PRIVATE_PAYLOAD" not in json.dumps(clean)


def test_phase252_precommit_puback_probe_diagnostic_is_allowlisted_and_secret_free():
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_integration_report import sanitize_gateway_mqtt

    clean = sanitize_gateway_mqtt({
        "precommit_probe_diagnostic": {
            "status": "timeout", "evidence_available": True,
            "order_verified": False, "outbox_pending": True,
            "waited_seconds": 3.0, "sample_count": 61,
            "publish_started_count": 1, "broker_puback_count": 0,
            "application_ack_event_count": 0, "valid_ack_event_count": 0,
            "sqlite_ack_commit_event_count": 0,
            "message_id": "PRIVATE_MESSAGE_ID", "raw_events": ["PRIVATE_EVENT"],
        },
    }, requested=True)

    assert clean["precommit_probe_diagnostic"] == {
        "status": "timeout", "evidence_available": True,
        "order_verified": False, "outbox_pending": True,
        "waited_seconds": 3.0, "sample_count": 61,
        "publish_started_count": 1, "broker_puback_count": 0,
        "application_ack_event_count": 0, "valid_ack_event_count": 0,
        "sqlite_ack_commit_event_count": 0,
    }
    rendered = json.dumps(clean, sort_keys=True)
    assert "PRIVATE_MESSAGE_ID" not in rendered
    assert "PRIVATE_EVENT" not in rendered


def test_phase252_initial_delivery_readiness_is_allowlisted_and_keeps_freshness_evidence():
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_integration_report import sanitize_gateway_mqtt

    clean = sanitize_gateway_mqtt({
        "initial_delivery_readiness": {
            "readiness_passed": True, "timed_out": False,
            "classification": "bounded_live_progress",
            "reason_codes": [], "initial_witnesses_verified": True,
            "timeout_seconds": 20, "waited_seconds": 15,
            "sampling_interval_seconds": 0.5, "sample_count": 1,
            "queue_samples_unavailable": 0, "progress_window_count": 3,
            "successive_progress_windows_required": 3,
            "progress_windows": [{"start_elapsed_seconds": 0, "end_elapsed_seconds": 5,
                "source_delta": 6, "minimum_source_delta": 6,
                "application_ack_delta": 5, "publish_attempt_delta": 6,
                "broker_puback_delta": 6, "consumer_received_delta": 6,
                "consumer_accepted_delta": 5, "consumer_ack_published_delta": 5,
                "consumer_batches_completed_delta": 2, "live_backlog_delta": 1,
                "progress": True, "message_id": "PRIVATE_ID"}],
            "source_delta": 6, "application_ack_delta": 5,
            "net_backlog_growth": 1, "source_rate_per_second": 1.2,
            "application_ack_rate_per_second": 1.0,
            "initial_live_inflight": 3, "final_live_inflight": 4,
            "peak_pending": 4, "peak_live_pending": 4,
            "max_live_pending_bound": 12,
            "peak_oldest_live_pending_age_seconds": 2.0,
            "max_oldest_live_pending_age_seconds": 5.0,
            "bounds": {"source_messages_per_poll_batch": 3,
                "source_poll_interval_seconds": 2, "nominal_source_rate_per_second": 1.5,
                "application_ack_latency_objective_seconds": 5,
                "progress_window_seconds": 5,
                "required_successive_progress_windows": 3},
            "diagnostic_collection_complete": True,
            "sender_healthy_sample_count": 1, "consumer_healthy_sample_count": 1,
            "queue_at_start": {"pending": 3, "live_pending": 3,
                "oldest_live_pending_age_seconds": 1},
            "queue_at_readiness": {"pending": 4, "live_pending": 4,
                "oldest_live_pending_age_seconds": 2},
            "samples": [{"sample_stage": "readiness_complete", "elapsed_seconds": 0,
                "sampled_unix_seconds": 1_800_000_000,
                "sample_completed_unix_seconds": 1_800_000_001,
                "queue_sampled_unix_seconds": 1_800_000_000,
                "sender_sampled_unix_seconds": 1_800_000_000,
                "observation_duration_ms": 10,
                "queue": {"pending": 3, "live_pending": 3, "history_pending": 0,
                    "live_source_count": 6, "live_application_ack_count": 3,
                    "live_publish_attempt_count": 6, "live_broker_puback_count": 6,
                    "live_inflight_count": 3, "oldest_live_pending_age_seconds": 1},
                "sender": {"healthy": True, "sample_age_seconds": 0.1,
                    "sampled_unix_seconds": 1_800_000_000,
                    "network_loop_alive": True, "transport_ready": True,
                    "sender_task_alive": True,
                    "mqtt_transport_metrics": {"published": 6, "broker_puback": 6,
                        "application_ack": 3, "application_ack_callback_valid": 3,
                        "ack_subscription_request_rc": -4,
                        "ack_subscription_reason_codes": [131, "DROP_ME"],
                        "password": "DROP_ME"}},
                "consumer": {"sample_age_seconds": 0.1, "enabled": True,
                    "connected": True, "network_loop_alive": True,
                    "worker_count": 2, "workers_alive": 2,
                    "metrics": {"worker_active": 1, "received": 6, "accepted": 5,
                        "ack_published": 5, "ack_publish_error": 0},
                    "worker_activity": {"active_workers": 1,
                        "batches_started": 6, "batches_completed": 5,
                        "private": "DROP_ME"}, "access_token": "DROP_ME"}}],
            "synthetic_ack_stage_trace": {"available": True, "enabled": True,
                "capture_source": "Gateway SQLite audit plus protected API-process MQTT ingestion health",
                "consumer_publish_semantics": "Paho publish() return code only; not broker PUBACK or Gateway validation",
                "captured_unix_seconds": 1_800_000_002, "message_limit_per_source": 128,
                "record_limit": 256, "gateway_trace_message_count": 1,
                "consumer_trace_message_count": 1, "matched_consumer_gateway_message_count": 1,
                "records": [{"message_id_sha256": "a" * 64, "message_id": "PRIVATE_ID",
                    "gateway_events": [{"event": "mqtt_application_ack_received",
                        "monotonic_ns": 1000000000, "recorded_at_unix_seconds": 1800000000,
                        "duration_ms": 4.2, "context": {"ack_validation_ok": True,
                            "ack_correlation_ok": True, "signature": "DROP_ME"}},
                        {"event": "sqlite_ack_commit_complete", "monotonic_ns": 1000002000,
                            "recorded_at_unix_seconds": 1800000000.002, "duration_ms": 0.2,
                            "context": {"sqlite_ack_transaction_ms": 0.2,
                                "application_ack_commit_delay_ms": 1.4}}],
                    "consumer_events": [{"event": "consumer_ack_publish_returned",
                        "monotonic_ns": 999999000, "sampled_unix_seconds": 1800000000,
                        "duration_ms": 0.4, "paho_return_code": 0,
                        "signed_payload": "DROP_ME"}]}]},
            "private": "DROP_ME",
        },
    }, requested=True)
    readiness = clean["initial_delivery_readiness"]
    assert readiness["classification"] == "bounded_live_progress"
    assert readiness["progress_windows"][0]["consumer_ack_published_delta"] == 5
    assert readiness["samples"][0]["sender"]["sample_age_seconds"] == 0.1
    assert readiness["samples"][0]["queue"]["oldest_live_pending_age_seconds"] == 1
    sender_metrics = readiness["samples"][0]["sender"]["mqtt_transport_metrics"]
    assert sender_metrics["application_ack_callback_valid"] == 3
    assert sender_metrics["ack_subscription_request_rc"] == -4
    assert sender_metrics["ack_subscription_reason_codes"] == [131]
    trace = readiness["synthetic_ack_stage_trace"]
    assert trace["matched_consumer_gateway_message_count"] == 1
    assert trace["records"][0]["message_id_sha256"] == "a" * 64
    assert trace["records"][0]["gateway_events"][0]["context"] == {
        "ack_validation_ok": True, "ack_correlation_ok": True}
    assert trace["records"][0]["consumer_events"][0]["paho_return_code"] == 0
    encoded = json.dumps(readiness)
    assert "DROP_ME" not in encoded
    assert "PRIVATE_ID" not in encoded
    assert "access_token" not in encoded


def test_phase252_initial_readiness_report_renders_bounds_progress_and_live_age(tmp_path):
    mqtt = tmp_path / "gateway-readiness.json"
    mqtt.write_text(json.dumps({
        "schema_version": 2, "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt", "status": "failed", "passed": False,
        "workload_started": True, "secret_free": True,
        "failure_category": "mqtt_initial_delivery_readiness_timeout",
        "failed_conditions": ["mqtt_initial_delivery_readiness_timeout"],
        "initial_delivery_readiness": {
            "readiness_passed": True, "timed_out": False,
            "classification": "bounded_live_progress", "reason_codes": [],
            "initial_witnesses_verified": True,
            "timeout_seconds": 20, "waited_seconds": 15,
            "sampling_interval_seconds": 0.5, "sample_count": 41,
            "queue_samples_unavailable": 0, "progress_window_count": 3,
            "successive_progress_windows_required": 3,
            "source_delta": 36, "application_ack_delta": 30,
            "net_backlog_growth": 6,
            "source_rate_per_second": 1.5,
            "application_ack_rate_per_second": 1.35,
            "peak_pending": 9, "peak_live_pending": 9,
            "max_live_pending_bound": 12,
            "peak_oldest_live_pending_age_seconds": 4.832,
            "max_oldest_live_pending_age_seconds": 5,
            "bounds": {"source_messages_per_poll_batch": 3,
                "source_poll_interval_seconds": 2,
                "nominal_source_rate_per_second": 1.5,
                "application_ack_latency_objective_seconds": 5,
                "max_oldest_live_pending_age_seconds": 5,
                "progress_window_seconds": 5,
                "required_successive_progress_windows": 3},
            "diagnostic_collection_complete": True,
            "sender_healthy_sample_count": 41,
            "consumer_healthy_sample_count": 41,
            "queue_at_start": {"pending": 3, "live_pending": 3,
                "oldest_live_pending_age_seconds": 0},
            "queue_at_readiness": {"pending": 6, "live_pending": 6,
                "oldest_live_pending_age_seconds": 3.717},
            "progress_windows": [{"start_elapsed_seconds": 0,
                "end_elapsed_seconds": 5, "source_delta": 9,
                "minimum_source_delta": 6, "application_ack_delta": 7,
                "publish_attempt_delta": 9, "broker_puback_delta": 9,
                "consumer_received_delta": 9, "consumer_accepted_delta": 8,
                "consumer_ack_published_delta": 8,
                "consumer_batches_completed_delta": 4,
                "live_backlog_delta": 1, "progress": True}],
            "samples": [{"sample_stage": "readiness_sample",
                "elapsed_seconds": 15, "queue": {"pending": 9,
                    "live_pending": 9, "history_pending": 0,
                    "oldest_live_pending_age_seconds": 4.832},
                "sender": {"healthy": True, "network_loop_alive": True,
                    "sender_task_alive": True,
                    "mqtt_transport_metrics": {"published": 36,
                        "broker_puback": 36, "application_ack": 30}},
                "consumer": {"sample_age_seconds": 0.1,
                    "worker_count": 2, "workers_alive": 2,
                    "metrics": {"worker_active": 1, "received": 36,
                        "accepted": 30, "ack_published": 30}}}],
        },
    }))
    output = tmp_path / "readiness-report"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--gateway-mqtt", str(mqtt), "--gateway-mqtt-requested",
        "--workflow-status", "failure", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode != 0

    report = json.loads((output / "cloud-integration-report.json").read_text())
    readiness = report["gateway_mqtt_phase252"]["initial_delivery_readiness"]
    assert readiness["sample_count"] == 41
    assert readiness["max_live_pending_bound"] == 12
    assert readiness["progress_windows"][0]["minimum_source_delta"] == 6
    markdown = (output / "cloud-integration-report.md").read_text()
    assert "bounded_live_progress" in markdown
    assert "36 / 30 / 6" in markdown
    assert "Readiness sampling / source batch / source poll interval" in markdown
    assert "Gateway / consumer diagnostic stale limits" in markdown
    assert "12 / 9 / 5 / 4.832 s" in markdown
