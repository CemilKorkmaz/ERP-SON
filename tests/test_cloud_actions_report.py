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
