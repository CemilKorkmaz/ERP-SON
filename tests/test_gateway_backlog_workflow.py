from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import certifi
import yaml

ROOT = Path(__file__).resolve().parents[1]


def _cert_b64() -> str:
    text = Path(certifi.where()).read_text()
    match = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", text, re.S)
    assert match
    return base64.b64encode(match.group(0).encode()).decode()


def test_backlog_input_is_opt_in_main_only_environment_gated_and_exclusive():
    path = ROOT / ".github/workflows/cloud-integration.yml"
    workflow_text = path.read_text()
    workflow = yaml.safe_load(workflow_text)
    triggers = workflow.get("on", workflow.get(True, {}))  # PyYAML's YAML 1.1 parser treats `on` as boolean.
    inputs = triggers["workflow_dispatch"]["inputs"]
    assert inputs["run_gateway_cloud_backlog_e2e"]["default"] is False
    assert "refs/heads/main" in workflow["jobs"]["cloud-integration"]["if"]
    assert "!inputs.run_gateway_cloud_backlog_e2e || github.ref == 'refs/heads/main'" in workflow["jobs"]["cloud-integration"]["if"]
    assert workflow["jobs"]["cloud-integration"]["environment"] == "supabase-integration-test"
    assert workflow["concurrency"]["group"] == "supabase-integration-phase231-ci-fixture"
    overlap = next(step for step in workflow["jobs"]["cloud-integration"]["steps"]
                   if step.get("name") == "Reject concurrent fixture-writing profiles")
    assert "inputs.run_gateway_cloud_backlog_e2e" in overlap["if"]
    assert "inputs.run_600s_http_benchmark" in overlap["if"]
    assert "inputs.run_http_burst_diagnostic" in overlap["if"]
    assert "inputs.run_opcua_gateway_supabase_e2e" in overlap["if"]
    assert "ERPSON_CLOUD_CLEANUP_DATABASE_URL" in workflow_text
    assert "ERPSON_CLOUD_TEST_GATEWAY_TOKEN" in workflow_text
    assert "run_gateway_cloud_backlog_e2e" in workflow_text
    assert "ERPSON_CLOUD_GATEWAY_BACKLOG_REPORT" in workflow_text
    assert "Upload standalone Gateway backlog JSON and Markdown report" in workflow_text
    secret_names = set(re.findall(r"secrets\.([A-Z0-9_]+)", workflow_text))
    assert secret_names <= {"ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_CLEANUP_DATABASE_URL",
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN", "ERPSON_CLOUD_TEST_A_EMAIL", "ERPSON_CLOUD_TEST_A_PASSWORD",
        "ERPSON_CLOUD_TEST_B_EMAIL", "ERPSON_CLOUD_TEST_B_PASSWORD"}


def test_cloud_env_selects_api_pool_three_without_additional_runtime_client_for_backlog(tmp_path):
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path), "RUN_GATEWAY_BACKLOG": "true",
        "ERPSON_CLOUD_TEST_ENABLED": "true", "ERPSON_SUPABASE_PROJECT_REF": "dycumykhciwzplyiqftz",
        "ERPSON_EXPECTED_DB_HOST": "db.dycumykhciwzplyiqftz.supabase.co",
        "ERPSON_SUPABASE_CA_B64": _cert_b64(), "ERPSON_CLOUD_OPCUA_E2E_ENABLED": "true",
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_cloud_ci_runtime.dycumykhciwzplyiqftz:PRIVATE@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": "postgresql://erp_cloud_ci_cleanup.dycumykhciwzplyiqftz:CLEANUP_PRIVATE@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": "phase232-synthetic-only-gateway-token-0123456789",
        "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(tmp_path / "budget.json"),
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(tmp_path / "runtime.jsonl"),
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"),
                             "--require-gateway-backlog"], cwd=ROOT, env=env,
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_DB_POOL_SIZE=3" in prepared
    assert "ERPSON_DB_MAX_OVERFLOW=0" in prepared
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in prepared
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in prepared
    assert "ERPSON_CLOUD_GATEWAY_BACKLOG_E2E_ENABLED=1" in prepared
    assert "CLEANUP_PRIVATE" in prepared and "PRIVATE" in prepared
    assert "PRIVATE" not in result.stdout + result.stderr

    env["ERPSON_CLOUD_OPCUA_E2E_ENABLED"] = "false"
    blocked = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"),
                              "--require-gateway-backlog"], cwd=ROOT, env=env,
                             capture_output=True, text=True, check=False)
    assert blocked.returncode == 2
    assert "Gateway/OPC UA cloud E2E additionally requires" in blocked.stderr
    assert "PRIVATE" not in blocked.stdout + blocked.stderr


def test_blocked_backlog_run_always_writes_safe_standalone_reports(tmp_path, monkeypatch, capsys):
    import importlib.util
    backlog_path = ROOT / "scripts/cloud_gateway_backlog_e2e.py"
    backlog_spec = importlib.util.spec_from_file_location("cloud_gateway_backlog_blocked_test", backlog_path)
    backlog = importlib.util.module_from_spec(backlog_spec)
    assert backlog_spec.loader is not None
    backlog_spec.loader.exec_module(backlog)

    json_path = tmp_path / "gateway-backlog-report.json"
    monkeypatch.setenv("ERPSON_CLOUD_GATEWAY_BACKLOG_REPORT", str(json_path))
    monkeypatch.delenv("ERPSON_CLOUD_TEST_ENABLE", raising=False)
    monkeypatch.delenv("ERPSON_CLOUD_GATEWAY_BACKLOG_E2E_ENABLED", raising=False)
    result = backlog.main()
    assert result == 1
    report = json.loads(json_path.read_text())
    markdown = json_path.with_suffix(".md").read_text()
    assert report["status"] == "blocked"
    assert report["passed"] is False
    assert report["historical_source_count"] == 0
    assert report["actual_supavisor_validation"] is False
    assert "not owner-approved" in markdown
    assert "postgresql://" not in json_path.read_text() + markdown
    assert "Gateway_TOKEN" not in json_path.read_text() + markdown
    assert "must-not-appear" not in capsys.readouterr().out
