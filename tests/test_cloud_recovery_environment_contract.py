from __future__ import annotations

import base64
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import textwrap
import sys

import certifi
import pytest

ROOT = Path(__file__).resolve().parents[1]
PREPARE = ROOT / "scripts/prepare_cloud_ci_env.py"
RECOVERY = ROOT / "scripts/cloud_gateway_offline_recovery_e2e.py"
EXPECTED_REF = "dycumykhciwzplyiqftz"
SYNTHETIC_TOKEN = "synthetic-only-gateway-token-not-a-secret-000000000000"
SYNTHETIC_PASSWORD = "synthetic-only-database-password"
SYNTHETIC_HOST = "db.synthetic.invalid"


def _synthetic_inputs(tmp_path: Path, *, opcua_authorization: str | None = "true",
                      recovery_selected: bool = True, profile: str = "recovery") -> dict[str, str]:
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
                    Path(certifi.where()).read_text(), re.S)
    assert pem
    env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", ""),
        "RUNNER_TEMP": str(tmp_path),
        "ERPSON_CLOUD_TEST_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": EXPECTED_REF,
        "ERPSON_EXPECTED_DB_HOST": SYNTHETIC_HOST,
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": (
            f"postgresql://erp_cloud_ci_runtime:{SYNTHETIC_PASSWORD}@{SYNTHETIC_HOST}:5432/app"),
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": (
            f"postgresql://erp_cloud_ci_cleanup:{SYNTHETIC_PASSWORD}@{SYNTHETIC_HOST}:5432/app"),
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": SYNTHETIC_TOKEN,
        "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(tmp_path / "connection-budget.json"),
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(tmp_path / "runtime-connections.jsonl"),
        "ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT": str(tmp_path / "gateway-offline-recovery-report.json"),
        "ERPSON_CLOUD_GATEWAY_SOAK_REPORT": str(tmp_path / "gateway-soak-report.json"),
        "RUN_BENCHMARK": "false", "RUN_BURST_DIAGNOSTIC": "false",
        "RUN_OPCUA_E2E": "false", "RUN_GATEWAY_BACKLOG": "false",
        "RUN_GATEWAY_OFFLINE_RECOVERY": "true" if recovery_selected else "false",
        "RUN_GATEWAY_SOAK": "true" if profile == "soak" else "false",
        "ERPSON_GATEWAY_SOAK_PROFILE": "long" if profile == "soak" else "",
    }
    if opcua_authorization is not None:
        env["ERPSON_CLOUD_OPCUA_E2E_ENABLED"] = opcua_authorization
    if profile == "benchmark":
        env.update(RUN_BENCHMARK="true", RUN_GATEWAY_OFFLINE_RECOVERY="false")
    elif profile == "burst":
        env.update(RUN_BURST_DIAGNOSTIC="true", RUN_GATEWAY_OFFLINE_RECOVERY="false")
    elif profile == "opcua":
        env.update(RUN_OPCUA_E2E="true", RUN_GATEWAY_OFFLINE_RECOVERY="false")
    elif profile == "backlog":
        env.update(RUN_GATEWAY_BACKLOG="true", RUN_GATEWAY_OFFLINE_RECOVERY="false")
    elif profile == "soak":
        env.update(RUN_GATEWAY_SOAK="true", RUN_GATEWAY_OFFLINE_RECOVERY="false")
    return env


def _prepare(tmp_path: Path, *, authorization: str | None = "true",
             recovery_selected: bool = True, profile: str = "recovery",
             required: bool = True) -> subprocess.CompletedProcess[str]:
    env = _synthetic_inputs(tmp_path, opcua_authorization=authorization,
                            recovery_selected=recovery_selected, profile=profile)
    args = [sys.executable, str(PREPARE)]
    required_flag = {
        "recovery": "--require-gateway-offline-recovery",
        "benchmark": "--require-benchmark",
        "burst": "--require-burst-diagnostic",
        "opcua": "--require-opcua-e2e",
        "backlog": "--require-gateway-backlog",
        "soak": "--require-gateway-soak",
    }.get(profile)
    if required and required_flag:
        args.append(required_flag)
    return subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True, check=False)


def _fresh_shell_guard(env_file: Path) -> tuple[int, dict, str]:
    command = ("set -euo pipefail; source \"$ENV_FILE\"; cd \"$WORKSPACE\"; "
               f"exec {shlex.quote(sys.executable)} scripts/cloud_gateway_offline_recovery_e2e.py "
               "--check-startup-guard")
    # env -i semantics: preparation-step variables are absent; the workflow-created file alone
    # supplies the recovery contract, as in the later Actions step.
    env = {**({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", ""), "ENV_FILE": str(env_file), "WORKSPACE": str(ROOT)}
    result = subprocess.run(["bash", "-c", command], cwd=ROOT, env=env,
                            capture_output=True, text=True, check=False)
    parsed = json.loads(result.stdout)
    return result.returncode, parsed, result.stdout + result.stderr


def test_recovery_profile_propagates_authorization_through_actual_builder_and_fresh_shell(tmp_path):
    result = _prepare(tmp_path)
    assert result.returncode == 0, result.stderr
    env_file = tmp_path / "phase231-cloud-env.sh"
    assert env_file.is_file()
    text = env_file.read_text()
    assert "ERPSON_CLOUD_OPCUA_E2E_ENABLED=true" in text
    assert "ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_E2E_ENABLED=1" in text
    assert "verify-full" in text
    assert SYNTHETIC_TOKEN not in result.stdout + result.stderr
    assert SYNTHETIC_PASSWORD not in result.stdout + result.stderr
    if os.name != "nt":
        assert stat.S_IMODE(env_file.stat().st_mode) == 0o600

    code, report, output = _fresh_shell_guard(env_file)
    assert code == 0, output
    assert report["failed_conditions"] == []
    assert all(report["startup_guard_checks"].values())
    assert report["runtime_connection_budget"]["planned"] == 4
    assert report["runtime_connection_budget"]["api_pool_size"] == 3
    assert report["runtime_connection_budget"]["max_overflow"] == 0
    assert report["runtime_connection_budget"]["reserved_connections"] == 1
    assert SYNTHETIC_TOKEN not in output and SYNTHETIC_PASSWORD not in output
    assert "postgresql://" not in output


def _fresh_shell_soak_guard(env_file: Path) -> tuple[int, dict, str]:
    command = ("set -euo pipefail; source \"$ENV_FILE\"; cd \"$WORKSPACE\"; "
               f"exec {shlex.quote(sys.executable)} "
               "scripts/cloud_gateway_soak_e2e.py --check-startup-guard")
    env = {**({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", ""), "ENV_FILE": str(env_file), "WORKSPACE": str(ROOT)}
    result = subprocess.run(["bash", "-c", command], cwd=ROOT, env=env,
        capture_output=True, text=True, check=False)
    return result.returncode, json.loads(result.stdout), result.stdout + result.stderr


def test_soak_profile_propagates_existing_authorization_and_budget_through_fresh_shell(tmp_path):
    result = _prepare(tmp_path, profile="soak", recovery_selected=False)
    assert result.returncode == 0, result.stderr
    env_file = tmp_path / "phase231-cloud-env.sh"
    text = env_file.read_text()
    assert "ERPSON_CLOUD_GATEWAY_SOAK_E2E_ENABLED=1" in text
    assert "ERPSON_GATEWAY_SOAK_PROFILE=long" in text
    assert "ERPSON_API_URL=http://127.0.0.1:8000" in text
    assert "ERPSON_CLOUD_OPCUA_E2E_ENABLED=true" in text
    assert "ERPSON_DB_POOL_SIZE=3" in text
    assert "ERPSON_DB_MAX_OVERFLOW=0" in text
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in text
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in text
    code, diagnostics, output = _fresh_shell_soak_guard(env_file)
    assert code == 0, output
    assert diagnostics["failed_conditions"] == []
    assert diagnostics["connection_budget"]["planned"] == diagnostics["connection_budget"]["role_limit"] == 4


@pytest.mark.parametrize("authorization", [None, "false", "TRUE"])
def test_soak_requires_existing_opcua_authorization_and_writes_blocked_report(tmp_path, authorization):
    env = _synthetic_inputs(tmp_path, opcua_authorization=authorization,
                            recovery_selected=False, profile="soak")
    result = subprocess.run([sys.executable, str(PREPARE), "--require-gateway-soak"],
        cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode != 0
    report = json.loads((tmp_path / "gateway-soak-report.json").read_text())
    assert report["status"] == "blocked" and report["workload_started"] is False
    assert report["generation_measured_seconds"] is None
    assert "secret" not in json.dumps(report).lower() or report["secret_free"] is True


@pytest.mark.parametrize("authorization", [None, "false", "yes"])
def test_missing_disabled_and_invalid_opcua_authorization_fail_closed(tmp_path, authorization):
    rejected = tmp_path / "protected"
    rejected.mkdir()
    blocked = _prepare(rejected, authorization=authorization, required=True)
    assert blocked.returncode == 2
    assert "Gateway/OPC UA cloud E2E additionally requires" in blocked.stderr
    assert not (rejected / "phase231-cloud-env.sh").exists()
    blocked_report_path = rejected / "gateway-offline-recovery-report.json"
    assert blocked_report_path.is_file()
    blocked_report = json.loads(blocked_report_path.read_text())
    assert blocked_report["failure_category"] == "opcua_authorization_missing_or_disabled"
    assert blocked_report["startup_guard_checks"]["opcua_authorized"] is False
    assert blocked_report["workload_started"] is False
    assert blocked_report["workload_duration_seconds"] is None
    assert SYNTHETIC_TOKEN not in blocked_report_path.read_text()
    assert SYNTHETIC_PASSWORD not in blocked_report_path.read_text()

    # Exercise the real startup guard against a fresh environment file produced by the actual
    # builder. No authorization is injected into the shell after sourcing that file.
    unrequired = tmp_path / "guard"
    unrequired.mkdir()
    prepared = _prepare(unrequired, authorization=authorization, required=False)
    assert prepared.returncode == 0, prepared.stderr
    code, report, output = _fresh_shell_guard(unrequired / "phase231-cloud-env.sh")
    assert code == 1
    assert report["startup_guard_checks"]["opcua_authorized"] is False
    assert "opcua_authorization_missing_or_disabled" in report["failed_conditions"]
    assert report["failure_category"] == "opcua_authorization_missing_or_disabled"
    assert "postgresql://" not in output and SYNTHETIC_TOKEN not in output


def test_disabled_recovery_profile_and_other_profiles_keep_their_budget_contract(tmp_path):
    disabled_dir = tmp_path / "disabled-recovery"
    disabled_dir.mkdir()
    result = _prepare(disabled_dir, recovery_selected=False, required=False)
    assert result.returncode == 0, result.stderr
    code, report, output = _fresh_shell_guard(disabled_dir / "phase231-cloud-env.sh")
    assert code == 1
    assert report["startup_guard_checks"]["offline_recovery_profile_enabled"] is False
    assert "offline_recovery_profile_missing_or_disabled" in report["failed_conditions"]
    assert "postgresql://" not in output
    protected_dir = tmp_path / "protected-disabled-profile"
    protected_dir.mkdir()
    blocked = _prepare(protected_dir, recovery_selected=False, required=True)
    assert blocked.returncode == 2
    blocked_report = json.loads((protected_dir / "gateway-offline-recovery-report.json").read_text())
    assert blocked_report["failure_category"] == "offline_recovery_profile_missing_or_disabled"

    expected = {"benchmark": ("3", "0"), "burst": ("2", "0"),
                "opcua": ("2", "1"), "backlog": ("3", "0"),
                "recovery": ("3", "0")}
    for profile, (pool, additional) in expected.items():
        profile_dir = tmp_path / profile
        profile_dir.mkdir()
        prepared = _prepare(profile_dir, profile=profile, required=True)
        assert prepared.returncode == 0, (profile, prepared.stderr)
        contents = (profile_dir / "phase231-cloud-env.sh").read_text()
        assert f"ERPSON_DB_POOL_SIZE={pool}" in contents
        assert "ERPSON_DB_MAX_OVERFLOW=0" in contents
        assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in contents
        assert f"ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET={additional}" in contents
        if profile in {"opcua", "backlog", "recovery"}:
            assert "ERPSON_CLOUD_OPCUA_E2E_ENABLED=true" in contents


def test_startup_guard_reports_fixed_failures_without_exposing_values(tmp_path):
    env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", ""),
        "ERPSON_CLOUD_TEST_ENABLE": "0",
        "ERPSON_SUPABASE_PROJECT_REF": "wrong-synthetic-project",
        "ERPSON_CLOUD_OPCUA_E2E_ENABLED": "no",
        "ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_E2E_ENABLED": "0",
        "GATEWAY_TOKEN": "synthetic-never-output-with-enough-length-0000",
        "DATABASE_URL": "postgresql://synthetic-runtime-dsn",
        "ERPSON_FIXTURE_DATABASE_URL": "postgresql://synthetic-private-dsn",
        "ERPSON_DB_POOL_SIZE": "2", "ERPSON_DB_MAX_OVERFLOW": "0",
        "ERPSON_DB_RESERVED_CONNECTIONS": "1", "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "1",
    }
    result = subprocess.run([sys.executable, str(RECOVERY), "--check-startup-guard"], cwd=ROOT,
                            env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    diagnostic = json.loads(result.stdout)
    assert diagnostic["failed_conditions"] == [
        "cloud_execution_disabled", "project_scope_mismatch",
        "opcua_authorization_missing_or_disabled", "offline_recovery_profile_missing_or_disabled",
        "connection_budget_mismatch",
    ]
    assert diagnostic["startup_guard_checks"]["required_credentials_available"] is True
    assert "synthetic-never-output" not in result.stdout + result.stderr
    assert "postgresql://" not in result.stdout + result.stderr

    env.pop("GATEWAY_TOKEN")
    env.pop("ERPSON_FIXTURE_DATABASE_URL")
    result = subprocess.run([sys.executable, str(RECOVERY), "--check-startup-guard"], cwd=ROOT,
                            env=env, capture_output=True, text=True, check=False)
    diagnostic = json.loads(result.stdout)
    assert "required_credential_unavailable" in diagnostic["failed_conditions"]


def test_general_report_integrates_selected_recovery_and_fails_missing_report(tmp_path):
    good = tmp_path / "recovery.json"
    good.write_text(json.dumps({
        "status": "passed", "passed": True, "failure_category": None,
        "failed_conditions": [], "workload_started": True, "workload_duration_seconds": 37.5,
        "scenario_a": {"status": "passed"}, "scenario_b": {"status": "passed"},
        "scenario_c": {"status": "passed"}, "independent_source_read_count": 81,
        "durable_generated_count": 81, "acknowledged_count": 81,
        "persisted_telemetry_count": 81, "persisted_receipt_count": 81,
        "missing_telemetry_ids": 0, "missing_receipt_ids": 0, "unknown_persisted_ids": 0,
        "duplicate_telemetry_rows": 0, "queue_empty": True,
        "sqlite_integrity": {"scenario_a": "ok", "scenario_b": "ok", "scenario_c": "ok"},
        "cleanup_attempted": True, "cleanup_succeeded": True,
    }))
    output = tmp_path / "good"
    command = [sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-offline-recovery", str(good),
        "--gateway-offline-recovery-requested", "--output-dir", str(output)]
    passed = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
    assert passed.returncode == 0, passed.stderr
    report = json.loads((output / "cloud-integration-report.json").read_text())
    recovery = report["gateway_offline_recovery"]
    assert report["selected_checks_passed"] is True
    assert recovery["profile_selected"] is True and recovery["status"] == "passed"
    assert recovery["workload_duration_seconds"] == 37.5
    assert [recovery[key]["status"] for key in ("scenario_a", "scenario_b", "scenario_c")] == ["passed"] * 3
    assert recovery["durable_reconciliation"]["matched"] is True
    assert recovery["cleanup_succeeded"] is True
    assert "Gateway SQLite queue restart/recovery" not in report["not_measured_in_this_cloud_workflow"]
    markdown = (output / "cloud-integration-report.md").read_text()
    assert "actual workload duration: 37.5 s" in markdown

    missing_output = tmp_path / "missing"
    missing = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-offline-recovery", str(tmp_path / "absent.json"),
        "--gateway-offline-recovery-requested", "--output-dir", str(missing_output)],
        cwd=ROOT, capture_output=True, text=True, check=False)
    assert missing.returncode == 1
    missing_report = json.loads((missing_output / "cloud-integration-report.json").read_text())
    assert missing_report["selected_checks_passed"] is False
    assert missing_report["gateway_offline_recovery"]["status"] == "report missing"
    assert missing_report["gateway_offline_recovery"]["workload_duration_seconds"] is None
    assert "gateway_offline_recovery_report_missing" in missing_report["metrics"]["failed_tests"]


def test_selected_blocked_recovery_is_not_measured_as_completed_and_category_is_sanitized(tmp_path):
    blocked = tmp_path / "blocked.json"
    blocked.write_text(json.dumps({
        "status": "blocked", "passed": False, "failure_category": "secret=do-not-print",
        "failed_conditions": ["cloud_execution_disabled", "secret=do-not-print"],
        "workload_started": False, "workload_duration_seconds": None,
        "scenario_a": {"status": "blocked"}, "scenario_b": {"status": "blocked"},
        "scenario_c": {"status": "blocked"}, "cleanup_attempted": False,
        "cleanup_succeeded": None,
    }))
    output = tmp_path / "blocked-report"
    result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "failure", "--gateway-offline-recovery", str(blocked),
        "--gateway-offline-recovery-requested", "--output-dir", str(output)],
        cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    data = (output / "cloud-integration-report.json").read_text()
    report = json.loads(data)
    recovery = report["gateway_offline_recovery"]
    assert recovery["status"] == "blocked" and recovery["passed"] is False
    assert recovery["workload_duration_seconds"] is None
    assert recovery["failure_category"] == "other"
    assert recovery["failed_conditions"] == ["cloud_execution_disabled"]
    assert "do-not-print" not in data
    assert report["metrics"]["gateway_offline_recovery_workload_duration_seconds"] is None


def test_cloud_workflow_regression_timeout_is_bounded_and_success_gates_cloud_job():
    workflow = (ROOT / ".github/workflows/cloud-integration.yml").read_text()
    local = re.search(r"(?ms)^  local-regression:\n(?P<body>.*?)(?=^  cloud-integration:)", workflow)
    cloud = re.search(r"(?ms)^  cloud-integration:\n(?P<body>.*?)(?=^  offline-recovery-blocked-report:)", workflow)
    assert local and cloud
    local_timeout = re.search(r"(?m)^    timeout-minutes: (\d+)\s*$", local["body"])
    cloud_timeout = re.search(r"(?m)^    timeout-minutes: (.+)$", cloud["body"])
    assert local_timeout and int(local_timeout[1]) == 45
    assert cloud_timeout and "run_gateway_cloud_soak_e2e && 90 || 45" in cloud_timeout[1]
    assert "needs: local-regression" in cloud["body"]
    assert "needs.local-regression.result == 'success'" in cloud["body"]
    assert "pytest -q --tb=short" in local["body"]

    blocked_step_start = workflow.find("      - name: Write sanitized blocked Phase 2.4.1 report\n")
    assert blocked_step_start >= 0
    run_start = workflow.find("        run: |\n", blocked_step_start)
    heredoc_start = workflow.find("          python - <<'PY'\n", run_start)
    heredoc_end = workflow.find("\n          PY\n", heredoc_start)
    assert run_start >= 0 and heredoc_start >= 0 and heredoc_end >= 0
    script_lines = workflow[heredoc_start:heredoc_end].splitlines()[1:]
    script = textwrap.dedent("\n".join(line[10:] for line in script_lines))
    report_path = ROOT / ".pytest-tmp-blocked-report.json"
    env = {**os.environ,
        "ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT": str(report_path),
        "ERPSON_OFFLINE_RECOVERY_BLOCK_REASON": "local_regression_cancelled",
        "ERPSON_LOCAL_REGRESSION_RESULT": "cancelled",
    }
    try:
        generated = subprocess.run([sys.executable, "-c", script], cwd=ROOT, env=env,
            capture_output=True, text=True, check=False)
        assert generated.returncode == 0, generated.stderr
        report = json.loads(report_path.read_text())
        assert report["status"] == "blocked"
        assert report["upstream_local_regression_result"] == "cancelled"
        assert report["cloud_workload_started"] is False and report["workload_started"] is False
        assert report["failure_category"] == "local_regression_cancelled"
        assert report["workload_duration_seconds"] is None
        assert all(value is None for value in report["metrics"].values())
    finally:
        report_path.unlink(missing_ok=True)
        report_path.with_suffix(".md").unlink(missing_ok=True)


def test_phase242_workflow_profile_is_protected_serialized_and_separately_bounded():
    workflow = (ROOT / ".github/workflows/cloud-integration.yml").read_text()
    assert "run_gateway_cloud_soak_e2e:" in workflow
    assert "default: false" in workflow[workflow.index("run_gateway_cloud_soak_e2e:"):]
    cloud = re.search(r"(?ms)^  cloud-integration:\n(?P<body>.*?)(?=^  gateway-soak-blocked-report:)", workflow)
    assert cloud
    body = cloud["body"]
    assert "needs: local-regression" in body
    assert "environment: supabase-integration-test" in body
    assert "github.ref == 'refs/heads/main'" in body
    assert "needs.local-regression.result == 'success'" in body
    assert "timeout-minutes: ${{ inputs.run_gateway_cloud_soak_e2e && 90 || 45 }}" in body
    assert "all 450s of planned" in body and "3,600s generation" in body
    assert "concurrency:" in workflow and "cancel-in-progress: false" in workflow
    overlap_step = body[body.index("      - name: Reject concurrent fixture-writing profiles"):]
    overlap = re.search(r"(?m)^        if: \$\{\{ (.*) \}\}$", overlap_step)
    assert overlap and "inputs.run_gateway_cloud_soak_e2e" in overlap[1]
    for writer in ("run_600s_http_benchmark", "run_http_burst_diagnostic",
                   "run_opcua_gateway_supabase_e2e", "run_gateway_cloud_backlog_e2e",
                   "run_gateway_cloud_offline_recovery_e2e"):
        assert writer in overlap[1]
    assert "--durations=30" in re.search(r"(?ms)^  local-regression:\n(?P<body>.*?)(?=^  cloud-integration:)", workflow)["body"]
    assert "run_gateway_cloud_soak_e2e" in workflow[workflow.index("gateway-soak-blocked-report:"):]


def test_blocked_report_preserves_upstream_result_and_null_unexecuted_metrics(tmp_path):
    blocked = tmp_path / "blocked.json"
    blocked.write_text(json.dumps({
        "status": "blocked", "passed": False, "failure_category": "local_regression_cancelled",
        "failed_conditions": ["local_regression_cancelled"],
        "upstream_local_regression_result": "cancelled", "cloud_workload_started": False,
        "workload_started": False, "workload_duration_seconds": None,
        "scenario_a": {"status": "blocked"}, "scenario_b": {"status": "blocked"},
        "scenario_c": {"status": "blocked"},
    }))
    output = tmp_path / "blocked-report"
    result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "failure", "--gateway-offline-recovery", str(blocked),
        "--gateway-offline-recovery-requested", "--output-dir", str(output)],
        cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    report = json.loads((output / "cloud-integration-report.json").read_text())
    recovery = report["gateway_offline_recovery"]
    assert recovery["upstream_local_regression_result"] == "cancelled"
    assert recovery["cloud_workload_started"] is False
    assert recovery["failure_category"] == "local_regression_cancelled"
    assert recovery["workload_duration_seconds"] is None
    assert all(recovery[key]["status"] == "blocked" for key in ("scenario_a", "scenario_b", "scenario_c"))
    assert recovery["durable_reconciliation"]["matched"] is None
    assert all(value is None for key, value in recovery["durable_reconciliation"].items() if key != "matched")
    metrics = report["metrics"]
    assert metrics["gateway_offline_recovery_upstream_local_regression_result"] == "cancelled"
    assert metrics["gateway_offline_recovery_cloud_workload_started"] is False
    assert metrics["gateway_offline_recovery_workload_duration_seconds"] is None
    assert metrics["selected_test_duration_seconds"] is None


def test_diagnostics_report_keeps_aggregate_drop_count_beyond_bounded_event_details(tmp_path):
    sys.path.insert(0, str(ROOT / "scripts"))
    from cloud_integration_report import sanitize_api_database_diagnostics
    path = tmp_path / "diagnostics.jsonl"
    events = [{"event": "database_stage_timing", "failure_stage": "ingest", "duration_ms": 1.0}
              for _ in range(1023)]
    events.append({"event": "database_pool_summary", "event_dropped_count": 9576,
        "configured_pool_size": 3, "configured_max_overflow": 0, "checkout_count": 4234,
        "checkin_count": 4234, "physical_close_count": 7, "new_connection_count": 7,
        "failed_connection_count": 0})
    path.write_text("".join(json.dumps(event) + "\n" for event in events))
    report = sanitize_api_database_diagnostics(path)
    assert report["available"] is True
    assert report["event_count"] == 1024
    assert report["truncated"] is True
    assert report["dropped_event_count"] == 9576
    assert report["pool"]["checkout_count"] == report["pool"]["checkin_count"] == 4234
    assert report["pool"]["physical_close_count"] == report["pool"]["new_connection_count"] == 7


def test_soak_report_is_allowlisted_integrated_and_missing_measurements_fail_closed(tmp_path):
    raw = {"test": "phase242_gateway_soak", "profile": "long", "status": "passed", "passed": True,
        "workload_started": True, "generation_target_seconds": 3600,
        "generation_measured_seconds": 3600, "duration_seconds": 5000,
        "cleanup_attempted": True, "cleanup_succeeded": True, "secret_free": True,
        "final_queue": {key: 0 for key in ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")},
        "interruptions": [{"index": i, "requested_duration_seconds": duration,
            "measured_duration_seconds": duration + .2, "blocked_requests": 5,
            "blocked_batches": 5, "blocked_messages": 20} for i, duration in enumerate((30, 120, 300), 1)],
        "recovery_proofs": [{"fault_index": i, "recovery_observed": True,
            "healthy_window_observed_seconds": 30} for i in (1, 2, 3)],
        "failure_category": "secret=do-not-export", "failed_conditions": ["database_missing_ids", "secret=do-not-export"],
        "sampling_metrics": {"available": True, "machine_count": 3,
            "interval_seconds": {"count": 20, "p95": 2.0}, "delay_ms": {"count": 20, "p95": 50},
            "source_read_count_by_machine": {"machine-a": 10, "machine-b": 10, "machine-c": 10},
            "reference_delay_p95_ms": 250, "reference_is_acceptance_gate": False},
        "resource_report": {"gateway": {"availability": True, "rss_bytes": {"full_run": {"p95": 20000000}}},
            "api": {"availability": True}, "queue": {"backlog_growth_during_generation": 3,
            "drain_growth_after_generation_end": -3, "post_drain_growth": 0}},
        "generation_ledger": "must not be exported", "token": SYNTHETIC_TOKEN}
    source = tmp_path / "soak.json"
    source.write_text(json.dumps(raw))
    output = tmp_path / "soak-report"
    result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-soak", str(source),
        "--gateway-soak-requested", "--output-dir", str(output)], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert result.returncode == 1, result.stderr
    content = (output / "cloud-integration-report.json").read_text()
    report = json.loads(content)
    assert report["selected_checks_passed"] is False
    assert "gateway_soak_acceptance" in report["metrics"]["failed_tests"]
    assert report["gateway_long_running_soak"]["generation_measured_seconds"] == 3600
    assert report["metrics"]["gateway_soak_selected"] is True and report["metrics"]["gateway_soak_fault_count"] == 3
    assert report["gateway_long_running_soak"]["failure_category"] == "other"
    assert report["gateway_long_running_soak"]["failed_conditions"] == ["other", "other"]
    sampling = report["gateway_long_running_soak"]["sampling_metrics"]
    assert sampling["source_read_count_by_machine"] == {"machine_1": 10, "machine_2": 10, "machine_3": 10}
    assert sampling["reference_is_acceptance_gate"] is False
    assert "token" not in content and SYNTHETIC_TOKEN not in content
    assert "generation_ledger" not in content
    assert "Phase 2.4.2 Gateway one-hour soak" in (output / "cloud-integration-report.md").read_text()

    complete = json.loads(json.dumps(raw))
    complete.update(failure_category=None, failed_conditions=[], source_reads_continue_during_fault=True,
        gateway_process_terminated_by_harness=False, gateway_shutdown={"graceful": True},
        resource_report_available=True, resource_measurement_validation={"available": True,
            "failed_measurements": [], "performance_criteria": {
                "post_drain_growth_zero": {"passed": True, "value": 0.0, "reason": None}}},
        sqlite_integrity="ok", sqlite_bytes=4096, sqlite_wal_bytes=0,
        snapshot_ordering_verified=True, cleanup_attempted=True, cleanup_succeeded=True,
        settlement={"settled": True},
        queue_id_reconciliation={key: True for key in ("generated_equals_source",
            "independent_manifest_matches_source", "attempted_equals_acknowledged",
            "acked_equals_persisted", "telemetry_equals_receipts")},
        generated_ids_count=100, durably_queued_ids_count=100, source_read_ids_count=100,
        independent_manifest_ids_count=100, attempted_ids_count=100, acknowledged_ids_count=100,
        sqlite_deleted_ids_count=100, persisted_telemetry_ids_count=100, persisted_receipt_ids_count=100,
        missing_ids_count=0, unknown_ids_count=0, duplicate_rows=0, missing_receipt_ids_count=0,
        unknown_receipt_ids_count=0, missing_attempted_ids_count=0, unknown_attempted_ids_count=0,
        missing_acknowledged_ids_count=0, unknown_acknowledged_ids_count=0, unresolved_queue_ids_count=0,
        source_read_manifest_mismatch_count=0)
    complete["interruptions"] = [{**item, "blocked_requests": 5,
        "queue_depth_at_start": 0, "queue_depth_before_recovery": 2,
        "queue_growth_during_fault": 2, "blocked_http_requests_per_second": .2,
        "blocked_batch_requests_per_second": .2, "blocked_heartbeat_requests_per_second": 0}
        for item in complete["interruptions"]]
    complete["recovery_proofs"] = [{**item, "healthy_window_target_seconds": 30,
        "healthy_window_observed_seconds": 30} for item in complete["recovery_proofs"]]
    complete["resource_report"] = {"gateway": {"availability": True}, "api": {"availability": True},
        "queue": {"backlog_growth_during_generation": 2, "drain_growth_after_generation_end": -2,
            "post_drain_growth": 0, "availability": {"backlog_growth_during_generation": True,
                "drain_growth_after_generation_end": True, "post_drain_growth": True}}}
    complete["final_queue"] = {key: 0 for key in
        ("pending", "history_pending", "live_pending", "in_flight", "blocked_pending", "failed")}
    complete["sampling_metrics"].update(clock_anomaly_count=0)
    complete.update(http_metrics={"response_latency_ms": {"count": 10}},
        gateway_timing_aggregates={"clock_or_stamp_anomaly_count": 0},
        live_latency_populations_ms={"populations_are_disjoint": True,
            "healthy_source_read_to_ack": {"count": 99},
            "interruption_origin_source_read_to_ack": {"count": 1}},
        proxy={"upstream_transport_error_count": 0, "upstream_http_error_count": 0},
        retry_populations={key: 1 for key in (
            "retry_message_attempt_events", "unique_messages_retried", "attempted_message_ids",
            "http_batch_request_count", "healthy_forwarded_batch_count",
            "http_request_count_including_heartbeat", "heartbeat_request_count",
            "fault_http_response_count", "fault_batch_attempt_count", "fault_heartbeat_request_count",
            "fault_other_request_count", "fault_message_attempt_count")})
    complete["retry_populations"]["request_count_by_population"] = {"batch": 1, "heartbeat": 1}
    complete_path = tmp_path / "complete-soak.json"
    complete_path.write_text(json.dumps(complete))
    complete_output = tmp_path / "complete-soak-report"
    accepted = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-soak", str(complete_path),
        "--gateway-soak-requested", "--output-dir", str(complete_output)], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert accepted.returncode == 0, accepted.stderr
    assert json.loads((complete_output / "cloud-integration-report.json").read_text())["selected_checks_passed"] is True

    positive_growth = json.loads(json.dumps(complete))
    positive_growth["resource_report"]["queue"]["post_drain_growth"] = 1.0
    positive_growth["resource_measurement_validation"]["performance_criteria"]["post_drain_growth_zero"] = {
        "passed": False, "value": 1.0, "reason": "nonzero_growth"}
    positive_path = tmp_path / "positive-post-drain-growth.json"
    positive_path.write_text(json.dumps(positive_growth))
    positive_output = tmp_path / "positive-post-drain-report"
    positive_result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-soak", str(positive_path),
        "--gateway-soak-requested", "--output-dir", str(positive_output)], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert positive_result.returncode == 1
    positive_report = json.loads((positive_output / "cloud-integration-report.json").read_text())
    assert positive_report["gateway_long_running_soak"]["resource_report_available"] is True
    assert positive_report["gateway_long_running_soak"]["resource_report"]["queue"]["post_drain_growth"] == 1.0
    assert positive_report["gateway_long_running_soak"]["resource_measurement_validation"]["available"] is True
    assert positive_report["gateway_long_running_soak"]["resource_measurement_validation"]["performance_criteria"]["post_drain_growth_zero"]["passed"] is False
    assert "gateway_soak_acceptance" in positive_report["metrics"]["failed_tests"]

    missing_output = tmp_path / "missing-soak-report"
    missing = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--gateway-soak", str(tmp_path / "absent.json"),
        "--gateway-soak-requested", "--output-dir", str(missing_output)], cwd=ROOT,
        capture_output=True, text=True, check=False)
    assert missing.returncode == 1
    missing_report = json.loads((missing_output / "cloud-integration-report.json").read_text())
    assert missing_report["gateway_long_running_soak"]["generation_measured_seconds"] is None
    assert missing_report["gateway_long_running_soak"]["resource_report"]["gateway"]["availability"] is False
    assert "gateway_soak_report_missing" in missing_report["metrics"]["failed_tests"]
