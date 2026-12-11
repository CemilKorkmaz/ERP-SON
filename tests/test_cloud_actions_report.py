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
    mqtt.write_text(json.dumps({
        "schema_version": 2, "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt", "status": "blocked", "passed": False,
        "workload_started": False, "secret_free": True,
        "tested_commit": "a" * 40, "run_id": "a1b2c3d4e5f67890",
        "github_run_id": "123456789", "github_run_attempt": "2",
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failure_category": "preflight_blocked", "failed_conditions": ["preflight_blocked"],
        "database_sqlstate_summary": {"failure_event_count": 1,
            "sqlstate_counts": {"53300": 1, "NOT_A_CODE": 5},
            "error_category_counts": {"postgres_connection_limit": 1, "private": 3}},
        "sender_health_evidence": {"metric_sample_count": 19, "healthy": True,
            "send_calls": 12, "successful_send_calls": 11, "acknowledged_messages": 30,
            "network_loop_alive": True, "sender_task_alive": True,
            "last_exception_class": "MqttPublishFailure", "url": "mqtts://private"},
        "paho_failure_summary": {"failure_event_count": 2, "recoverable_event_count": 2,
            "paho_return_codes": [{"code": 4, "symbol": "CONN_REFUSED", "count": 2},
                {"code": 5, "symbol": "PRIVATE_SECRET", "count": 9},
                {"code": 6, "symbol": ["PRIVATE_SECRET"], "count": 1}],
            "exception_classes": ["MqttPublishFailure", "mqtts://private"]},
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
    for forbidden in ("REPORT_SECRET", "JWT", "RAW_PHASE252_ID", "postgresql://"):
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
    assert clean_mqtt["paho_failure_summary"]["paho_return_codes"] == [
        {"code": 4, "symbol": "CONN_REFUSED", "count": 2}]
    assert "mqtts://private" not in rendered + markdown
    assert "private" not in clean_mqtt["database_sqlstate_summary"]["error_category_counts"]
    assert "Phase 2.5.2 protected Gateway MQTT transport" in markdown
