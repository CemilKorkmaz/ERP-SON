from __future__ import annotations

import base64
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from backend.app.connection_budget import ConnectionBudgetError, calculate_connection_budget

ROOT = Path(__file__).resolve().parents[1]


def test_ci_connection_budget_leaves_one_of_four_runtime_slots_reserved():
    budget = calculate_connection_budget(role_connection_limit=4, pool_size=3, max_overflow=0,
        api_process_count=1, reserved_connections=1, other_runtime_pool_budget=0,
        other_runtime_connections=0)
    assert budget["api_pool_connection_budget"] == 3
    assert budget["planned_connection_budget"] == 4
    assert budget["remaining_connection_budget"] == 0
    assert budget["within_role_limit"] is True


def test_opcua_second_runtime_engine_is_budgeted_with_api_pool_reduced():
    budget = calculate_connection_budget(role_connection_limit=4, pool_size=2, max_overflow=0,
        api_process_count=1, reserved_connections=1, other_runtime_pool_budget=1,
        other_runtime_connections=0)
    assert budget["api_pool_connection_budget"] == 2
    assert budget["other_runtime_pool_budget"] == 1
    assert budget["planned_connection_budget"] == 4
    assert budget["within_role_limit"] is True


def test_preflight_fails_when_observed_connections_or_overflow_exceed_role_budget():
    budget = calculate_connection_budget(role_connection_limit=4, pool_size=3, max_overflow=0,
        api_process_count=1, reserved_connections=1, other_runtime_connections=1)
    assert budget["planned_connection_budget"] == 5
    assert budget["within_role_limit"] is False
    overflow = calculate_connection_budget(role_connection_limit=4, pool_size=5, max_overflow=10,
        api_process_count=1, reserved_connections=1)
    assert overflow["planned_connection_budget"] == 16
    assert overflow["within_role_limit"] is False


def test_budget_rejects_unlimited_or_unbounded_configuration():
    with pytest.raises(ConnectionBudgetError):
        calculate_connection_budget(role_connection_limit=-1, pool_size=3, max_overflow=0,
            api_process_count=1, reserved_connections=1)
    with pytest.raises(ConnectionBudgetError):
        calculate_connection_budget(role_connection_limit=4, pool_size=3, max_overflow=1,
            api_process_count=100, reserved_connections=0)


def test_cloud_ci_opcua_profile_reserves_one_additional_runtime_pool(tmp_path):
    import certifi
    pem = re.search(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
        Path(certifi.where()).read_text(), re.S)
    assert pem
    env = os.environ.copy()
    env.update({
        "RUNNER_TEMP": str(tmp_path), "RUN_OPCUA_E2E": "true",
        "ERPSON_CLOUD_TEST_ENABLED": "true", "ERPSON_CLOUD_OPCUA_E2E_ENABLED": "true",
        "ERPSON_SUPABASE_PROJECT_REF": "dycumykhciwzplyiqftz",
        "ERPSON_EXPECTED_DB_HOST": "db.dycumykhciwzplyiqftz.supabase.co",
        "ERPSON_SUPABASE_CA_B64": base64.b64encode(pem.group(0).encode()).decode(),
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL": "postgresql://erp_cloud_ci_runtime.project:NEVER_LOG_THIS@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL": "postgresql://erp_cloud_ci_cleanup.project:NEVER_LOG_THIS@db.dycumykhciwzplyiqftz.supabase.co:5432/postgres",
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": "synthetic-gateway-token-for-test-only-0123456789",
    })
    result = subprocess.run([sys.executable, str(ROOT / "scripts/prepare_cloud_ci_env.py"), "--require-opcua-e2e"],
        cwd=ROOT, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    prepared = (tmp_path / "phase231-cloud-env.sh").read_text()
    assert "ERPSON_DB_POOL_SIZE=2" in prepared
    assert "ERPSON_DB_MAX_OVERFLOW=0" in prepared
    assert "ERPSON_DB_OPCUA_POOL_SIZE=1" in prepared
    assert "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET=1" in prepared
    assert "NEVER_LOG_THIS" not in result.stdout + result.stderr
    if os.name != "nt":
        assert stat.S_IMODE((tmp_path / "phase231-cloud-env.sh").stat().st_mode) == 0o600
