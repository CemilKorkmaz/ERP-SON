from __future__ import annotations

import base64
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from backend.app.connection_budget import (
    ConnectionBudgetError, attribute_runtime_sessions, calculate_connection_budget)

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


def test_runtime_session_ownership_avoids_only_verified_pool_double_counting():
    api_name = "erp-son-ci-api-012345abcdef"
    rows = [
        (101, api_name, "idle"),
        (102, "erp-son-cloud-preflight", "idle"),
        (103, "erp-son-ci-independent", "idle"),
        (104, None, "idle in transaction"),
        (105, api_name, "idle"),  # retained session with a matching label but no live pool PID
    ]
    ownership = attribute_runtime_sessions(rows, api_application_name=api_name,
        api_pool_budget=3, additional_application_name="erp-son-ci-opcua-012345abcdef",
        additional_pool_budget=0, api_backend_pids={101})
    assert ownership["observed_other_runtime_connections"] == 5
    assert ownership["api_labeled_runtime_connections"] == 2
    assert ownership["api_owned_runtime_connections"] == 1
    assert ownership["api_connections_included_in_pool_budget"] == 1
    assert ownership["unverified_api_label_connections"] == 1
    # Preflight, independent, stale same-label and unlabeled sessions remain external.
    assert ownership["other_concurrent_runtime_connections"] == 4
    assert ownership["runtime_sessions_by_process_label"]["cloud_api"] == {"idle": 1}
    assert ownership["runtime_sessions_by_process_label"]["cloud_api_unverified"] == {"idle": 1}
    assert ownership["runtime_sessions_by_process_label"]["unlabelled"] == {"idle in transaction": 1}

    # A matching label cannot exempt connections beyond the API pool's hard capacity.
    excess = attribute_runtime_sessions([(pid, api_name, "idle") for pid in range(100, 104)],
        api_application_name=api_name, api_pool_budget=3, additional_application_name="",
        additional_pool_budget=0, api_backend_pids={100, 101, 102, 103})
    assert excess["api_connections_included_in_pool_budget"] == 3
    assert excess["other_concurrent_runtime_connections"] == 1


def test_supavisor_protocol_pid_and_application_name_rewrite_require_sql_identity():
    from backend.app.runtime_connection_registry import (
        observe_postgres_identity, verified_server_backend_pid)

    expected = "erp-son-ci-api-012345abcdef"

    class Info:
        # Supavisor sends its own cancellation key PID, not PostgreSQL's backend PID.
        backend_pid = 123456

    class Cursor:
        def execute(self, query):
            assert query == "SELECT pg_backend_pid(), current_setting('application_name')"
        def fetchone(self):
            return (654321, f"Supavisor - {expected}")
        def close(self):
            pass

    class ProxyDBAPIConnection:
        info = Info()
        def cursor(self):
            return Cursor()

    identity = observe_postgres_identity(ProxyDBAPIConnection())
    assert identity == {"protocol_pid": 123456, "server_pid": 654321,
        "application_name": f"Supavisor - {expected}"}
    assert verified_server_backend_pid(identity, expected) == 654321
    # A proxy-rewritten name other than the exact supported session prefix is unverified.
    rewritten = {**identity, "application_name": "Supavisor"}
    assert verified_server_backend_pid(rewritten, expected) is None

    # Attribution must use the SQL PID in the live registry, never the protocol PID.
    owned = attribute_runtime_sessions([(654321, f"Supavisor - {expected}", "idle")],
        api_application_name=expected, api_pool_budget=2, additional_application_name="",
        additional_pool_budget=0, api_backend_pids={654321})
    assert owned["api_owned_runtime_connections"] == 1
    assert owned["other_concurrent_runtime_connections"] == 0
    mismatch = attribute_runtime_sessions([(654321, "Supavisor", "idle")],
        api_application_name=expected, api_pool_budget=2, additional_application_name="",
        additional_pool_budget=0, api_backend_pids={654321})
    assert mismatch["api_owned_runtime_connections"] == 0
    assert mismatch["other_concurrent_runtime_connections"] == 1
    protocol_pid_only = attribute_runtime_sessions([(654321, f"Supavisor - {expected}", "idle")],
        api_application_name=expected, api_pool_budget=2, additional_application_name="",
        additional_pool_budget=0, api_backend_pids={123456})
    assert protocol_pid_only["other_concurrent_runtime_connections"] == 1


def test_bounded_observation_requires_two_safe_tail_samples_and_reports_resolution():
    from backend.scripts.cloud_preflight import _finalize_budget_observation

    def snapshot(external, within, planned):
        return {"other_concurrent_runtime_connections": external,
            "within_role_limit": within, "planned_connection_budget": planned,
            "runtime_role_connection_limit": 4}

    resolved = _finalize_budget_observation([
        snapshot(2, False, 5), snapshot(1, True, 4), snapshot(1, True, 4)], 510)
    assert resolved["within_role_limit"] is True
    assert resolved["budget_wait_resolved"] is True
    assert resolved["external_session_counts_over_window"] == [2, 1, 1]
    assert resolved["maximum_external_session_count_over_window"] == 2
    assert resolved["initial_planned_connection_budget"] == 5
    assert resolved["final_planned_connection_budget"] == 4

    unstable = _finalize_budget_observation([
        snapshot(1, True, 4), snapshot(1, True, 4), snapshot(2, False, 5)], 510)
    assert unstable["within_role_limit"] is False
    assert unstable["budget_wait_resolved"] is False


def test_two_connection_pool_fits_one_external_idle_session_and_one_reserve():
    ownership = attribute_runtime_sessions([
        (201, "erp-son-ci-independent", "idle"),
        (202, "erp-son-ci-api-012345abcdef", "idle"),
    ], api_application_name="erp-son-ci-api-012345abcdef", api_pool_budget=2,
        additional_application_name="", additional_pool_budget=0, api_backend_pids={202})
    budget = calculate_connection_budget(role_connection_limit=4, pool_size=2, max_overflow=0,
        api_process_count=1, reserved_connections=1,
        other_runtime_connections=ownership["other_concurrent_runtime_connections"])
    assert ownership["other_concurrent_runtime_connections"] == 1
    assert budget["api_pool_connection_budget"] == 2
    assert budget["planned_connection_budget"] == 4 and budget["within_role_limit"] is True


def test_opcua_owned_session_is_counted_inside_its_separate_budget_only():
    rows = [(301, "erp-son-ci-opcua-012345abcdef", "idle"),
            (302, "erp-son-ci-independent", "active")]
    ownership = attribute_runtime_sessions(rows,
        api_application_name="erp-son-ci-api-012345abcdef", api_pool_budget=2,
        additional_application_name="erp-son-ci-opcua-012345abcdef", additional_pool_budget=1,
        additional_backend_pids={301})
    assert ownership["additional_connections_in_pool_budget"] == 1
    assert ownership["other_concurrent_runtime_connections"] == 1


def test_private_pool_registry_tracks_only_current_allowlisted_backend_pids(tmp_path, monkeypatch):
    from backend.app.runtime_connection_registry import active_backend_pids, record_pool_connection

    registry = tmp_path / "pool-registry.jsonl"
    monkeypatch.setenv("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", str(registry))
    record_pool_connection("open", 41001, "cloud_api")
    record_pool_connection("open", 41002, "cloud_api")
    record_pool_connection("close", 41001, "cloud_api")
    record_pool_connection("open", 41003, "other")
    assert active_backend_pids(str(registry), "cloud_api") == {41002}
    assert '"backend_pid":41002' in registry.read_text()
    if sys.platform != "win32":
        assert registry.stat().st_mode & 0o777 == 0o600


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
    assert re.search(r"ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME=erp-son-ci-opcua-[0-9a-f]{12}", prepared)
    assert "NEVER_LOG_THIS" not in result.stdout + result.stderr
    if os.name != "nt":
        assert stat.S_IMODE((tmp_path / "phase231-cloud-env.sh").stat().st_mode) == 0o600
