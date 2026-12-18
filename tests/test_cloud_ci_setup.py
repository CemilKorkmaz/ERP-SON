from __future__ import annotations

import base64
import importlib.util
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

import pytest

from backend.scripts import cloud_ci_roles

ROOT = Path(__file__).resolve().parents[1]


def load_setup_module():
    path = ROOT / "backend/scripts/setup_cloud_ci.py"
    spec = importlib.util.spec_from_file_location("setup_cloud_ci_test", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_ci_roles_are_separate_and_bounded_from_phase22_mac_fixture():
    forbidden = {"phase22-int-factory-a", "phase22-sim-gateway-a", "'furnace-melt-01'",
                 "'furnace-hold-01'", "'furnace-homo-01'"}
    for table, predicate in (*cloud_ci_roles.RUNTIME_POLICIES.items(), *cloud_ci_roles.CLEANUP_POLICIES.items()):
        assert table == "profiles" or "phase231-ci-factory-a" in predicate or "phase22-int-tenant-a" in predicate
        assert all(value not in predicate for value in forbidden)
    assert "phase231-ci-factory-a" in cloud_ci_roles.RUNTIME_POLICIES["factories"]
    assert "phase231-ci-gateway-a" in cloud_ci_roles.RUNTIME_POLICIES["gateways"]
    assert "phase231-ci-gateway-a" in cloud_ci_roles.CLEANUP_POLICIES["telemetry"]


def test_runtime_and_cleanup_dml_are_least_privilege_and_distinct():
    runtime = cloud_ci_roles.expected_privileges(
        cloud_ci_roles.RUNTIME_SELECT, cloud_ci_roles.RUNTIME_INSERT,
        cloud_ci_roles.RUNTIME_UPDATE, cloud_ci_roles.RUNTIME_DELETE)
    cleanup = cloud_ci_roles.expected_privileges(
        cloud_ci_roles.CLEANUP_SELECT, cloud_ci_roles.CLEANUP_INSERT,
        cloud_ci_roles.CLEANUP_UPDATE, cloud_ci_roles.CLEANUP_DELETE)
    assert not any(priv == "DELETE" for _table, priv in runtime)
    assert {table for table, priv in cleanup if priv == "DELETE"} == {
        "telemetry", "telemetry_ingestion_receipts", "machine_latest_values", "gateway_health"}
    assert {table for table, priv in cleanup if priv == "INSERT"} == {"machine_latest_values"}
    assert "factory_access" in cloud_ci_roles.RUNTIME_SELECT
    assert "profiles" in cloud_ci_roles.RUNTIME_SELECT
    assert cloud_ci_roles.RUNTIME_SEQUENCE_PRIVILEGES == {"telemetry_id_seq": frozenset({"USAGE"})}


def test_private_file_creation_refuses_overwrite_and_sets_owner_only_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("ERPSON_CLOUD_CI_SECRET_DIR", str(tmp_path / "private"))
    setup = load_setup_module()
    destination = setup.secret_path("gateway_token")
    setup.write_private(destination, "high-entropy-placeholder")
    assert destination.read_text() == "high-entropy-placeholder"
    if os.name != "nt":
        assert stat.S_IMODE(destination.stat().st_mode) == 0o600
        assert stat.S_IMODE(destination.parent.stat().st_mode) == 0o700
    try:
        setup.write_private(destination, "do-not-overwrite")
    except setup.SetupBlocked:
        pass
    else:
        raise AssertionError("existing local CI secret was overwritten")
    assert destination.read_text() == "high-entropy-placeholder"


def test_role_ddl_uses_local_scram_verifier_not_plaintext_password():
    setup = load_setup_module()
    password = "local-only-placeholder-never-print"
    verifier = setup.postgres_scram_verifier(password)
    assert verifier.startswith("SCRAM-SHA-256$4096:")
    assert password not in verifier
    assert re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/]+={0,2}\$[A-Za-z0-9+/]+={0,2}:[A-Za-z0-9+/]+={0,2}", verifier)


def test_ci_setup_help_exposes_preflight_as_safe_default():
    result = subprocess.run([sys.executable, str(ROOT / "backend/scripts/setup_cloud_ci.py"), "--help"],
                            cwd=ROOT, capture_output=True, text=True, check=False)
    assert result.returncode == 0
    assert "Default mode performs only the read-only Supabase preflight" in result.stdout
    assert "--apply-runtime-role" in result.stdout and "--apply-cleanup-role" in result.stdout
    assert "--seed-fixture" in result.stdout
    assert "ERPSON_CLOUD_TEST_GATEWAY_TOKEN" not in result.stdout
    assert "ERPSON_CLOUD_CLEANUP_DATABASE_URL" not in result.stdout


def test_ci_environment_builder_requires_new_narrow_runtime_identity(tmp_path):
    import certifi
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", Path(certifi.where()).read_text(), re.S)
    assert pem
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path),
        "ERPSON_CLOUD_TEST_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": cloud_ci_roles.PROJECT_REF,
        "ERPSON_EXPECTED_DB_HOST": "db.dycumykhciwzplyiqftz.supabase.co",
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_cloud_ci_runtime.dycumykhciwzplyiqftz:NEVER_LOG_THIS@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(tmp_path / "connection-budget.json"),
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(tmp_path / "runtime-pool-connections.jsonl"),
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py")],
                            cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_EXPECTED_RUNTIME_ROLE=erp_cloud_ci_runtime" in prepared
    assert "sslmode=verify-full" in prepared
    assert "NEVER_LOG_THIS" in prepared  # protected temp env contains the secret for trusted job steps only
    assert "ERPSON_DB_POOL_SIZE=3" in prepared
    api_application_name = re.search(r"ERPSON_DB_API_APPLICATION_NAME='?(erp-son-ci-api-[0-9a-f]{12})", prepared)
    opcua_application_name = re.search(r"ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME='?(erp-son-ci-opcua-[0-9a-f]{12})", prepared)
    assert api_application_name and opcua_application_name
    assert "ERPSON_DB_APPLICATION_NAME=" + api_application_name.group(1) in prepared
    assert "ERPSON_DB_MAX_OVERFLOW=0" in prepared
    assert "ERPSON_DB_POOL_TIMEOUT_SECONDS=30" in prepared
    assert "ERPSON_DB_CONNECT_TIMEOUT_SECONDS=10" in prepared
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in prepared
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in prepared
    assert str(tmp_path / "connection-budget.json") in prepared
    assert str(tmp_path / "runtime-pool-connections.jsonl") in prepared
    assert "NEVER_LOG_THIS" not in result.stdout + result.stderr
    if os.name != "nt":
        assert stat.S_IMODE((tmp_path / "phase231-cloud-env.sh").stat().st_mode) == 0o600


def test_burst_only_cloud_profile_uses_pool_two_without_changing_full_profile(tmp_path):
    import certifi
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", Path(certifi.where()).read_text(), re.S)
    assert pem
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path), "RUN_BURST_DIAGNOSTIC": "true",
        "ERPSON_CLOUD_TEST_ENABLED": "true", "ERPSON_SUPABASE_PROJECT_REF": cloud_ci_roles.PROJECT_REF,
        "ERPSON_EXPECTED_DB_HOST": "db.dycumykhciwzplyiqftz.supabase.co",
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_cloud_ci_runtime.dycumykhciwzplyiqftz:NEVER_LOG@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": "postgresql://erp_cloud_ci_cleanup.dycumykhciwzplyiqftz:NEVER_LOG@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": "synthetic-gateway-token-for-test-only-0123456789",
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"), "--require-burst-diagnostic"],
        cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_DB_POOL_SIZE=2" in prepared
    assert "ERPSON_DB_MAX_OVERFLOW=0" in prepared
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in prepared
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in prepared
    assert "NEVER_LOG" not in result.stdout + result.stderr


def test_phase252_mqtt_cloud_preparation_uses_shared_api_pool_and_requires_explicit_gates(tmp_path):
    import certifi
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
        Path(certifi.where()).read_text(), re.S)
    assert pem
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path), "RUN_GATEWAY_MQTT": "true",
        "ERPSON_CLOUD_TEST_ENABLED": "true", "ERPSON_SUPABASE_PROJECT_REF": cloud_ci_roles.PROJECT_REF,
        "ERPSON_EXPECTED_DB_HOST": "db.dycumykhciwzplyiqftz.supabase.co",
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_cloud_ci_runtime.dycumykhciwzplyiqftz:NEVER_LOG@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": "postgresql://erp_cloud_ci_cleanup.dycumykhciwzplyiqftz:NEVER_LOG@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": "synthetic-gateway-token-for-test-only-0123456789",
        "ERPSON_CLOUD_OPCUA_E2E_ENABLED": "true",
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"), "--require-gateway-mqtt"],
        cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_DB_POOL_SIZE=3" in prepared
    assert "ERPSON_DB_MAX_OVERFLOW=0" in prepared
    assert "ERPSON_DB_RESERVED_CONNECTIONS=1" in prepared
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=0" in prepared
    assert "ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED=1" in prepared
    assert "NEVER_LOG" not in result.stdout + result.stderr


def test_phase252_mqtt_profile_handoff_reaches_real_cli_from_fresh_shell_with_synthetic_inputs(tmp_path):
    import certifi
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
        Path(certifi.where()).read_text(), re.S)
    assert pem
    runner_temp = tmp_path / "runner"
    home = tmp_path / "home"
    hook_dir = tmp_path / "hook"
    runner_temp.mkdir()
    home.mkdir()
    hook_dir.mkdir()
    report_path = runner_temp / "phase252-cli-report.json"
    workdir = runner_temp / "phase252-gateway-mqtt"
    probe_path = tmp_path / "handoff-state.json"
    sha = "e1a86c1df4870461b0e0f9c162b6d7e48da52284"
    synthetic_runtime_password = "SYNTHETIC_RUNTIME_PASSWORD_DO_NOT_LEAK"
    synthetic_cleanup_password = "SYNTHETIC_CLEANUP_PASSWORD_DO_NOT_LEAK"
    synthetic_gateway_token = "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789"
    synthetic_exception_message = "SYNTHETIC_HANDOFF_EXCEPTION_DO_NOT_LEAK"
    expected_host = "127.0.0.1"
    prepare_env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "RUNNER_TEMP": str(runner_temp),
        "ERPSON_CLOUD_TEST_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": cloud_ci_roles.PROJECT_REF,
        "ERPSON_EXPECTED_DB_HOST": expected_host,
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": (
            "postgresql://erp_cloud_ci_runtime.dycumykhciwzplyiqftz:"
            f"{synthetic_runtime_password}@{expected_host}:5432/phase252_synthetic"),
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": (
            "postgresql://erp_cloud_ci_cleanup.dycumykhciwzplyiqftz:"
            f"{synthetic_cleanup_password}@{expected_host}:5432/phase252_synthetic"),
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": synthetic_gateway_token,
        "ERPSON_CLOUD_OPCUA_E2E_ENABLED": "true",
        "RUN_GATEWAY_MQTT": "true",
    }
    prepared = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"),
        "--require-gateway-mqtt"], cwd=ROOT, env=prepare_env,
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    assert prepared.returncode == 0, prepared.stderr
    profile_file = runner_temp / "phase231-cloud-env.sh"
    assert profile_file.is_file()
    if os.name != "nt":
        assert stat.S_IMODE(profile_file.stat().st_mode) == 0o600

    (hook_dir / "sitecustomize.py").write_text("""\
import asyncio, builtins, json, os, socket, subprocess
from pathlib import Path
profile_state = {
    "protected_mqtt_profile_enabled": os.getenv("ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED") == "1",
    "runtime_dsn_handed_off": bool(os.getenv("DATABASE_URL")),
    "cleanup_dsn_handed_off": bool(os.getenv("ERPSON_FIXTURE_DATABASE_URL")),
    "gateway_token_handed_off": len(os.getenv("GATEWAY_TOKEN", "")) >= 32,
    "opcua_authorization_handed_off": os.getenv("ERPSON_CLOUD_OPCUA_E2E_ENABLED") == "true",
    "pool_size": os.getenv("ERPSON_DB_POOL_SIZE"),
    "max_overflow": os.getenv("ERPSON_DB_MAX_OVERFLOW"),
    "reserved_connections": os.getenv("ERPSON_DB_RESERVED_CONNECTIONS"),
    "additional_runtime_budget": os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET"),
}
Path(os.environ["PHASE252_HANDOFF_PROFILE_STATE"]).write_text(
    json.dumps(profile_state, sort_keys=True), encoding="utf-8")
state_path = Path(os.environ["PHASE252_HANDOFF_STATE"])
state = {"db_or_external_tcp_attempts": 0, "database_engine_attempts": 0,
         "child_process_starts": 0}
def persist():
    state_path.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
persist()
original_connect = socket.socket.connect
def guarded_connect(sock, address):
    if isinstance(address, tuple):
        state["db_or_external_tcp_attempts"] += 1
        persist()
        raise OSError("synthetic outbound network blocked")
    return original_connect(sock, address)
socket.socket.connect = guarded_connect
original_popen = subprocess.Popen
def guarded_popen(*args, **kwargs):
    state["child_process_starts"] += 1
    persist()
    return original_popen(*args, **kwargs)
subprocess.Popen = guarded_popen
try:
    import sqlalchemy
    def guarded_create_engine(*args, **kwargs):
        state["database_engine_attempts"] += 1
        persist()
        raise RuntimeError("synthetic database engine blocked")
    sqlalchemy.create_engine = guarded_create_engine
except BaseException:
    pass
original_import = builtins.__import__
def fail_gateway_import(name, globals=None, locals=None, fromlist=(), level=0):
    if name == "gateway.core":
        raise ModuleNotFoundError(
            "SYNTHETIC_HANDOFF_EXCEPTION_DO_NOT_LEAK "
            "SYNTHETIC_RUNTIME_PASSWORD_DO_NOT_LEAK "
            "SYNTHETIC_CLEANUP_PASSWORD_DO_NOT_LEAK "
            "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789",
            name="gateway")
    return original_import(name, globals, locals, fromlist, level)
builtins.__import__ = fail_gateway_import
""", encoding="utf-8")
    shell_env = {
        **({"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}), "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "RUNNER_TEMP": str(runner_temp),
        "GITHUB_SHA": sha,
        "GITHUB_RUN_ID": "99000123463",
        "GITHUB_RUN_ATTEMPT": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": str(hook_dir),
        "PHASE252_HANDOFF_STATE": str(probe_path),
        "PHASE252_HANDOFF_PROFILE_STATE": str(tmp_path / "handoff-observed-profile.json"),
    }
    command = 'source "$1"; exec "$2" "$3" --workdir "$4" --report "$5" --tested-commit "$6"'
    handoff = subprocess.run([
        "bash", "--noprofile", "--norc", "-c", command, "phase252-fresh-shell",
        str(profile_file), sys.executable, str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
        str(workdir), str(report_path), sha,
    ], cwd=tmp_path, env=shell_env, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=20)
    assert handoff.returncode == 1
    state = json.loads(probe_path.read_text(encoding="utf-8"))
    assert state == {
        "db_or_external_tcp_attempts": 0,
        "database_engine_attempts": 0,
        "child_process_starts": 0,
    }
    report_text = report_path.read_text(encoding="utf-8")
    report = json.loads(report_text)
    marker = json.loads((tmp_path / "handoff-observed-profile.json").read_text(encoding="utf-8"))
    assert marker == {
        "protected_mqtt_profile_enabled": True,
        "runtime_dsn_handed_off": True,
        "cleanup_dsn_handed_off": True,
        "gateway_token_handed_off": True,
        "opcua_authorization_handed_off": True,
        "pool_size": "3",
        "max_overflow": "0",
        "reserved_connections": "1",
        "additional_runtime_budget": "0",
    }
    assert report["status"] == "failed" and report["passed"] is False
    assert report["failure_category"] == "ModuleNotFoundError"
    assert report["failure_stage"] == "runner_imports"
    assert report["failure_code"] == "runner_import_failed"
    assert report["workload_started"] is False
    assert report["cleanup_attempted"] is False and report["cleanup_succeeded"] is None
    assert report["tested_commit"] == sha
    assert report["github_run_id"] == "99000123463"
    assert report["startup_diagnostic"]["missing_internal_module"] == "gateway"
    assert report["startup_diagnostic"]["cleanup_attempted"] is False
    assert list(workdir.iterdir()) == []
    markdown = report_path.with_suffix(".md").read_text(encoding="utf-8")
    public_output = report_text + markdown + handoff.stdout + handoff.stderr + prepared.stdout + prepared.stderr
    for private in (synthetic_runtime_password, synthetic_cleanup_password,
                    synthetic_gateway_token, synthetic_exception_message,
                    "SYNTHETIC_HANDOFF_EXCEPTION_DO_NOT_LEAK",
                    "127.0.0.1:5432/phase252_synthetic"):
        assert private not in public_output
    assert "DATABASE_URL" not in prepared.stdout + prepared.stderr


def test_phase252_mqtt_preparation_block_writes_only_a_safe_report(tmp_path):
    report = tmp_path / "mqtt-blocked.json"
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path), "ERPSON_CLOUD_GATEWAY_MQTT_REPORT": str(report),
        "ERPSON_CLOUD_TEST_ENABLED": "false",
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"),
        "--require-gateway-mqtt"], cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 2
    blocked = json.loads(report.read_text())
    assert blocked["status"] == "blocked" and blocked["workload_started"] is False
    assert blocked["secret_free"] is True
    assert "ERPSON_CLOUD_GATEWAY_MQTT_REPORT" not in json.dumps(blocked)
    assert (tmp_path / "mqtt-blocked.md").is_file()


def test_policy_normalization_requires_exact_comparisons_not_marker_presence():
    expected = "tenant_id='phase22-int-tenant-a' AND machine_id IN ('phase231-ci-furnace-melt-01','phase231-ci-furnace-hold-01')"
    rendered = "((tenant_id = 'phase22-int-tenant-a'::text) AND (machine_id = ANY (ARRAY['phase231-ci-furnace-melt-01'::character varying, 'phase231-ci-furnace-hold-01'::character varying])))"
    assert cloud_ci_roles.normalize_policy_expression(rendered) == cloud_ci_roles.normalize_policy_expression(expected)
    assert cloud_ci_roles.normalize_policy_expression("tenant_id <> 'phase22-int-tenant-a'") != cloud_ci_roles.normalize_policy_expression("tenant_id = 'phase22-int-tenant-a'")


def test_safe_preflight_diagnostic_reports_stage_without_echoing_untrusted_output():
    setup = load_setup_module()
    secret = "postgresql://user:private-password@host/database"
    payload = json.dumps({
        "ok": False, "stage": "runtime_sequence_grants", "category": "sequence_privileges_mismatch",
        "error": f"driver leaked {secret}",
    })
    diagnostic = setup.safe_preflight_diagnostic("", payload, 2)
    assert diagnostic["stage"] == "runtime_sequence_grants"
    assert diagnostic["category"] == "sequence_privileges_mismatch"
    assert "telemetry sequence" in diagnostic["error"].lower()
    assert secret not in json.dumps(diagnostic)


def test_role_policy_selection_and_sqlalchemy_dsn_to_libpq_conversion():
    from sqlalchemy.engine import URL
    from psycopg.conninfo import conninfo_to_dict

    setup = load_setup_module()
    runtime_policies = setup.role_policy_catalog()["erp_cloud_ci_runtime"]
    cleanup_policies = setup.role_policy_catalog()["erp_cloud_ci_cleanup"]
    assert setup.target_tables(runtime_policies) == set(runtime_policies)
    assert setup.target_tables(cleanup_policies) == set(cleanup_policies)
    assert setup.target_tables(runtime_policies) != setup.target_tables(cleanup_policies)

    url = URL.create(
        "postgresql+psycopg", username="erp_cloud_ci_runtime", password="local-password",
        host="db.example.invalid", port=5432, database="postgres",
        query={"sslmode": "verify-full", "sslrootcert": "/private/test-ca.pem"},
    )
    conninfo = setup.psycopg_conninfo_from_url(url)
    parsed = conninfo_to_dict(conninfo)
    assert parsed["host"] == "db.example.invalid"
    assert parsed["user"] == "erp_cloud_ci_runtime"
    assert parsed["dbname"] == "postgres"
    assert parsed["sslmode"] == "verify-full"
    assert parsed["sslrootcert"] == "/private/test-ca.pem"
    assert "postgresql+psycopg://" not in conninfo
    assert parsed["password"] == "local-password"


def test_setup_role_policy_constants_are_fixed_ci_only():
    assert cloud_ci_roles.ROLE_POLICY_NAMES == {
        "erp_cloud_ci_runtime": "runtime_scope",
        "erp_cloud_ci_cleanup": "cleanup_scope",
    }
    assert set(cloud_ci_roles.RUNTIME_POLICIES) == cloud_ci_roles.RUNTIME_SELECT
    assert set(cloud_ci_roles.CLEANUP_POLICIES) == cloud_ci_roles.CLEANUP_SELECT
    assert cloud_ci_roles.CLEANUP_DELETE <= cloud_ci_roles.CLEANUP_SELECT
    assert "phase231-ci-factory-a" in cloud_ci_roles.RUNTIME_POLICIES["factories"]
    assert "phase22-int-factory-a" not in json.dumps(cloud_ci_roles.RUNTIME_POLICIES)


def test_ci_benchmark_normal_and_burst_rows_only_use_validated_ci_machine_ids():
    from datetime import datetime, timezone
    benchmark_path = ROOT / "scripts/phase231_mac_benchmark.py"
    benchmark_spec = importlib.util.spec_from_file_location("phase231_benchmark_ids_test", benchmark_path)
    benchmark = importlib.util.module_from_spec(benchmark_spec)
    assert benchmark_spec.loader is not None
    benchmark_spec.loader.exec_module(benchmark)

    profile = benchmark.FIXTURE_PROFILES["phase231_ci"]
    config = {"tenant_id": profile["tenant_id"], "factory_id": profile["factory_id"],
              "gateway_id": profile["gateway_id"]}
    machine_ids = tuple(sorted(profile["machines"]))
    normal = benchmark.generate_profile_rows(config, machine_ids, "test-run", datetime.now(timezone.utc), 0)
    burst = benchmark.generate_profile_rows(config, machine_ids, "test-run", datetime.now(timezone.utc), 3,
                                  count=600, interval_ms=1)
    assert {row["machine_id"] for row in normal} == set(machine_ids)
    assert {row["machine_id"] for row in burst} == set(machine_ids)
    assert all(not row["machine_id"].startswith("furnace-") for row in normal + burst)
    assert len(burst) == 600
    assert set(cloud_ci_roles.MACHINES) == set(machine_ids)


def test_cleanup_preflight_rejects_wrong_host_with_safe_tls_category():
    path = ROOT / "scripts/cloud_cleanup_preflight.py"
    spec = importlib.util.spec_from_file_location("cloud_cleanup_preflight_test", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    secret_dsn = "postgresql://erp_cloud_ci_cleanup:NEVER_LEAK@wrong.invalid:5432/ci_role_e2e_test?sslmode=disable"
    with pytest.raises(module.CleanupPreflightError) as failure:
        module.verify_cleanup_readonly({}, "PRIVATE_GATEWAY_TOKEN", secret_dsn, "127.0.0.1")
    assert failure.value.category == "tls_or_connection_error"
    assert failure.value.stage == "cleanup_connection"
    assert failure.value.read_only_transaction is False
    assert "NEVER_LEAK" not in str(failure.value)
    assert "PRIVATE_GATEWAY_TOKEN" not in str(failure.value)


def test_local_tls_override_is_only_for_named_loopback_disposable_database(monkeypatch):
    from sqlalchemy.engine import make_url
    from backend.scripts.local_pg_test_security import is_disposable_ci_pg_url

    monkeypatch.setenv("ERPSON_CI_ROLE_SETUP_E2E", "1")
    monkeypatch.setenv("ERPSON_CI_ROLE_TEST_URL", "postgresql://postgres:postgres@localhost:5432/erp_phase231")
    allowed = make_url("postgresql://erp_fixture:test@localhost:5432/ci_role_e2e_abc?sslmode=disable")
    denied_remote = make_url("postgresql://erp_fixture:test@db.example.invalid:5432/ci_role_e2e_abc?sslmode=disable")
    denied_database = make_url("postgresql://erp_fixture:test@localhost:5432/postgres?sslmode=disable")
    assert is_disposable_ci_pg_url(allowed, "erp_fixture")
    assert not is_disposable_ci_pg_url(denied_remote, "erp_fixture")
    assert not is_disposable_ci_pg_url(denied_database, "erp_fixture")
    monkeypatch.setenv("ERPSON_CI_ROLE_SETUP_E2E", "0")
    assert not is_disposable_ci_pg_url(allowed, "erp_fixture")


def test_e2e_config_uses_only_opcua_simulator_and_fresh_runner_sqlite(tmp_path):
    path = ROOT / "scripts/cloud_opcua_gateway_e2e.py"
    spec = importlib.util.spec_from_file_location("cloud_e2e_config_test", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    target = tmp_path / "gateway.json"
    queue = tmp_path / "new-runner-queue.sqlite3"
    module.gateway_config("opc.tcp://127.0.0.1:4849/freeopcua/server/", queue, target)
    config = json.loads(target.read_text())
    assert config["transport"] == "http" and config["source"] == "opcua"
    assert config["sqlite_path"] == str(queue)
    assert config["gateway_id"] == "phase231-ci-gateway-a"
    assert {machine["machine_id"] for machine in config["machines"]} == set(cloud_ci_roles.MACHINES)
    assert all("alarm_active" not in {tag["name"] for tag in machine["tags"]} for machine in config["machines"])
    assert str(ROOT / "gateway-data/phase22-cloud-gateway.sqlite3") not in config["sqlite_path"]
    assert set(module.REPORT_KEYS).isdisjoint({"message_ids", "access_token", "dsn", "password"})
