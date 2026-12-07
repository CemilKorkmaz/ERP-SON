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
    assert "MQTT broker QoS/application ACK path" in report["not_measured_in_this_cloud_workflow"]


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
