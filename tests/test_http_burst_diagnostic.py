from __future__ import annotations

import importlib.util
import os
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def load_report_module():
    path = ROOT / "scripts/cloud_integration_report.py"
    spec = importlib.util.spec_from_file_location("cloud_report_diagnostic_test", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def diagnostic_report(**overrides):
    report = {
        "run_id": "0123456789ab",
        "fixture_profile": "phase231_ci",
        "diagnostic_only": True,
        "diagnostic_profile": "http_burst_600_12x50_workers6",
        "diagnostic_passed": True,
        "normal_generated": 0,
        "total_generated_including_burst": 600,
        "generated_ids_count": 600,
        "attempted_ids_count": 600,
        "acknowledged_ids_count": 600,
        "persisted_telemetry_ids_count": 600,
        "persisted_receipt_ids_count": 600,
        "database_reconciliation_available": True,
        "message_id_integrity": True,
        "cleanup_succeeded": True,
        "server_transactions_settled": True,
        "unsent_ids_count": 0,
        "unknown_unverified_ids_count": 0,
        "confirmed_missing_ids_count": 0,
        "duplicate_db_records": 0,
        "retry": 0,
        "http_errors": 0,
        "rejected": 0,
        "burst_batches_submitted": 12,
        "burst_batch_size": 50,
        "burst_workers": 6,
        "accepted": 600,
        "server_failure_diagnostics": [],
        "burst_api_ack_ms": {"count": 12, "p50": 12, "p95": 19, "p99": 22, "max": 25},
        "burst": {
            "database_query_counts": {"all_sql_statements": 100, "authentication_sql_statements": 12,
                "ingestion_sql_statements": 88},
            "database_metrics": {
                "authentication_sql_statements": {"count": 12, "p50": 1, "p95": 1, "p99": 1, "max": 1},
                "ingestion_sql_statements": {"count": 12, "p50": 7, "p95": 8, "p99": 8, "max": 8},
                "database_pool_acquisition_ms": {"count": 12, "p50": 1, "p95": 2, "p99": 3, "max": 4},
                "transaction_execution_ms": {"count": 12, "p50": 4, "p95": 6, "p99": 7, "max": 8},
                "commit_ms": {"count": 12, "p50": 1, "p95": 2, "p99": 3, "max": 4},
                "advisory_lock_wait_ms": {"count": 12, "p50": 0, "p95": 1, "p99": 1, "max": 2},
            },
        },
        "capacity_burst_messages_per_second": 100.0,
    }
    report.update(overrides)
    return report


def test_diagnostic_workflow_input_is_opt_in_and_never_shares_fixture_write_profiles():
    workflow = (ROOT / ".github/workflows/cloud-integration.yml").read_text(encoding="utf-8")
    assert "run_http_burst_diagnostic:" in workflow
    assert "type: boolean" in workflow
    assert "default: false" in workflow[workflow.index("run_http_burst_diagnostic:"):]
    assert "Reject concurrent fixture-writing profiles" in workflow
    assert "inputs.run_gateway_cloud_backlog_e2e" in workflow
    assert "inputs.run_http_burst_diagnostic && (inputs.run_600s_http_benchmark || inputs.run_opcua_gateway_supabase_e2e)" in workflow
    diag_step = workflow.split("- name: Run HTTP burst-only diagnostic", 1)[1].split("- name:", 1)[0]
    assert "--diagnostic-burst-only" in diag_step
    assert "--duration-seconds 600" not in diag_step
    assert "--write" in diag_step
    assert "supabase-integration-test" in workflow
    assert "run_http_burst_diagnostic" in workflow
    assert "ERPSON_CLOUD_DIAGNOSTICS_FILE" in workflow
    assert "--api-diagnostics" in workflow
    assert "--connection-budget" in workflow
    assert "ERPSON_DB_POOL_SIZE=\"$ERPSON_DB_POOL_SIZE\"" in workflow
    assert "ERPSON_DB_MAX_OVERFLOW=\"$ERPSON_DB_MAX_OVERFLOW\"" in workflow
    assert "same bounded connection pool" in workflow
    assert workflow.index("Verify project, TLS, runtime role and application schema") < workflow.index("Verify read-only and start API")
    assert "ERPSON_DB_API_APPLICATION_NAME=\"$ERPSON_DB_API_APPLICATION_NAME\"" in workflow
    assert workflow.index("Stop API and flush bounded database diagnostics") < workflow.index("Create credential-free JSON and Markdown run reports")
    assert "python backend/scripts/cloud_api_preflight.py >/dev/null 2>&1" in workflow
    assert "ERPSON_CLOUD_STARTUP_PREFLIGHT=1" in workflow
    benchmark_source = (ROOT / "scripts/phase231_mac_benchmark.py").read_text(encoding="utf-8")
    assert "if os.getenv(\"ERPSON_CLOUD_STARTUP_PREFLIGHT\") != \"1\":" in benchmark_source


def test_diagnostic_profile_is_fixed_to_600_messages_12_batches_and_six_workers():
    spec = importlib.util.spec_from_file_location("phase231_mac_benchmark_diagnostic_test",
        ROOT / "scripts/phase231_mac_benchmark.py")
    benchmark = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(benchmark)
    assert benchmark.HTTP_BURST_DIAGNOSTIC_MESSAGES == 600
    assert benchmark.HTTP_BURST_DIAGNOSTIC_BATCH_SIZE == 50
    assert benchmark.HTTP_BURST_DIAGNOSTIC_MESSAGES // benchmark.HTTP_BURST_DIAGNOSTIC_BATCH_SIZE == 12
    assert benchmark.HTTP_BURST_DIAGNOSTIC_WORKERS == 6
    assert "--diagnostic-burst-only" in benchmark.main.__code__.co_consts


def test_report_marks_diagnostic_only_and_never_counts_it_as_full_acceptance(tmp_path):
    module = load_report_module()
    data = diagnostic_report()
    assert module.burst_diagnostic_passed(data) is True
    assert module.benchmark_acceptance_passed(data) is False
    assert module.burst_diagnostic_passed(diagnostic_report(diagnostic_only=False)) is False
    assert module.burst_diagnostic_passed(diagnostic_report(normal_generated=900)) is False

    source = tmp_path / "diagnostic.json"
    source.write_text(json.dumps(data), encoding="utf-8")
    output = tmp_path / "reports"
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--benchmark", str(source), "--burst-diagnostic-requested",
        "--workflow-status", "success", "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    rendered = json.loads((output / "cloud-integration-report.json").read_text(encoding="utf-8"))
    markdown = (output / "cloud-integration-report.md").read_text(encoding="utf-8")
    assert rendered["selected_checks_passed"] is True
    assert rendered["http_burst_diagnostic"]["diagnostic_only"] is True
    assert rendered["benchmark"] == {"status": "not selected"}
    assert rendered["metrics"]["http_burst_generated_count"] == 600
    assert rendered["metrics"]["http_burst_acknowledged_count"] == 600
    assert rendered["metrics"]["http_burst_persisted_receipt_count"] == 600
    assert rendered["metrics"]["estimated_lost_message_count"] is None
    assert rendered["metrics"]["overall_loss_count"] is None
    assert "NOT Phase 2.3.1 full acceptance" in markdown
    assert "does not satisfy or replace the 600-second/900-message" in markdown
    assert "Auth / ingestion SQL query totals: 12 / 88" in markdown


def test_http_error_response_captures_only_allowlisted_sqlstate_and_failure_stage():
    import httpx
    spec = importlib.util.spec_from_file_location("phase231_runner_diagnostic_test",
        ROOT / "scripts/phase231_benchmark_runner.py")
    runner = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(runner)

    def handler(request):
        return httpx.Response(500, json={"detail": {
            "error_category": "deadlock", "failure_stage": "transaction_commit", "sqlstate": "40P01",
            "message": "postgresql://user:SECRET@host/db SHOULD_NOT_APPEAR",
        }})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        outcome = runner.send_batch_with_retry(client, "https://fixture.invalid/ingest",
            [{"message_id": "synthetic-only"}], {}, max_attempts=1)
    assert outcome["http_status_errors"] == {"500": 1}
    assert outcome["server_failure_categories"] == {"deadlock": 1}
    assert outcome["server_failure_diagnostics"] == [{
        "error_category": "deadlock", "failure_stage": "transaction_commit", "sqlstate": "40P01",
        "exception_class": None, "driver_exception_class": None, "failure_subtype": None,
        "connection_invalidated": False, "retryable": None}]
    assert "SHOULD_NOT_APPEAR" not in json.dumps(outcome["server_failure_diagnostics"])


def test_safe_sqlstate_failure_stage_reporting_drops_untrusted_text():
    module = load_report_module()
    sanitized = module.sanitize_server_failure_diagnostics([{
        "error_category": "deadlock", "failure_stage": "transaction_commit", "sqlstate": "40p01",
        "message": "postgresql://user:secret@host/db SHOULD_NOT_APPEAR",
    }, {
        "error_category": "leaked-secret-category", "failure_stage": "arbitrary SQL", "sqlstate": "not-a-state",
        "message": "SHOULD_NOT_APPEAR",
    }])
    assert sanitized == [
        {"error_category": "deadlock", "failure_stage": "transaction_commit", "sqlstate": "40P01",
            "exception_class": None, "driver_exception_class": None, "failure_subtype": None,
            "connection_invalidated": False, "retryable": None, "count": 1},
        {"error_category": "other", "failure_stage": None, "sqlstate": None,
            "exception_class": None, "driver_exception_class": None, "failure_subtype": None,
            "connection_invalidated": False, "retryable": None, "count": 1},
    ]
    assert "SHOULD_NOT_APPEAR" not in json.dumps(sanitized)


def test_cloud_environment_requires_existing_protected_write_credentials_for_diagnostic(tmp_path):
    env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "RUNNER_TEMP": str(tmp_path),
        "ERPSON_CLOUD_TEST_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": "dycumykhciwzplyiqftz",
        "ERPSON_EXPECTED_DB_HOST": "db.example.invalid",
        "ERPSON_SUPABASE_CA_B64": "NOT_A_CERT",
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://runtime:SECRET_DO_NOT_ECHO@db.example.invalid/postgres",
    }
    result = subprocess.run([
        sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"), "--require-burst-diagnostic",
    ], env=env, capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert "--require-burst-diagnostic" in result.stdout + result.stderr or "cleanup DSN" in result.stderr
    assert "SECRET_DO_NOT_ECHO" not in result.stdout + result.stderr
    assert not (tmp_path / "phase231-cloud-env.sh").exists()
