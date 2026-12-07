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
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py")],
                            cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_EXPECTED_RUNTIME_ROLE=erp_cloud_ci_runtime" in prepared
    assert "sslmode=verify-full" in prepared
    assert "NEVER_LOG_THIS" in prepared  # protected temp env contains the secret for trusted job steps only
    assert "NEVER_LOG_THIS" not in result.stdout + result.stderr
    if os.name != "nt":
        assert stat.S_IMODE((tmp_path / "phase231-cloud-env.sh").stat().st_mode) == 0o600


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
    assert set(cloud_ci_roles.RUNTIME_POLICIES) == cloud_ci_roles.RUNTIME_SELECT
    assert set(cloud_ci_roles.CLEANUP_POLICIES) == cloud_ci_roles.CLEANUP_SELECT
    assert cloud_ci_roles.CLEANUP_DELETE <= cloud_ci_roles.CLEANUP_SELECT
    assert "phase231-ci-factory-a" in cloud_ci_roles.RUNTIME_POLICIES["factories"]
    assert "phase22-int-factory-a" not in json.dumps(cloud_ci_roles.RUNTIME_POLICIES)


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
