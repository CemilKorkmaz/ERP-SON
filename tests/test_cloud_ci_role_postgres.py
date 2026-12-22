from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest


def _assert_provisioned_role_cap_and_api_burst(runtime_url, admin_conninfo, runtime_role,
        tenant_id, factory_id, gateway_id, machine_ids, token, cleanup_factory, profile, cli_env, tmp_path):
    """Reproduce role cap=4, then run both cold/warm 600 HTTP bursts via that same restricted role."""
    import threading
    import time
    import sys
    from concurrent.futures import ThreadPoolExecutor
    from datetime import timedelta
    from backend.app.runtime_connection_registry import active_backend_pids

    from fastapi.testclient import TestClient
    from psycopg import connect
    from sqlalchemy import create_engine, event, func, select, text
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import sessionmaker

    from backend.app import database_diagnostics, main
    from backend.app.database import instrument_pool

    with connect(admin_conninfo) as admin:
        role_limit = admin.execute("SELECT rolconnlimit FROM pg_roles WHERE rolname=%s", (runtime_role,)).fetchone()[0]
    assert role_limit == 4
    api_application_name = f"erp-son-ci-api-{uuid.uuid4().hex[:12]}"
    additional_application_name = f"erp-son-ci-opcua-{uuid.uuid4().hex[:12]}"
    old_registry_path = os.environ.get("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE")
    old_process_label = os.environ.get("ERPSON_DB_PROCESS_LABEL")
    old_api_application_name = os.environ.get("ERPSON_DB_API_APPLICATION_NAME")
    registry_path = tmp_path / "live-runtime-pool.jsonl"
    os.environ["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = str(registry_path)
    os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_api"
    os.environ["ERPSON_DB_API_APPLICATION_NAME"] = api_application_name
    external_engine = create_engine(runtime_url, connect_args={"connect_timeout": 3,
        "application_name": "erp-son-ci-independent"}, pool_size=1, max_overflow=0)
    external_connection = external_engine.connect()

    def run_preflight(pool_size: int, report_path: Path):
        env = dict(cli_env)
        env.update({
            "DATABASE_URL": runtime_url.render_as_string(hide_password=False),
            "ERPSON_EXPECTED_RUNTIME_ROLE": runtime_role,
            "ERPSON_EXPECTED_DB_HOST": runtime_url.host,
            "ERPSON_DB_POOL_SIZE": str(pool_size),
            "ERPSON_DB_MAX_OVERFLOW": "0",
            "ERPSON_DB_POOL_TIMEOUT_SECONDS": "30",
            "ERPSON_DB_CONNECT_TIMEOUT_SECONDS": "10",
            "ERPSON_DB_API_PROCESS_COUNT": "1",
            "ERPSON_DB_RESERVED_CONNECTIONS": "1",
            "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "0",
            "ERPSON_DB_API_APPLICATION_NAME": api_application_name,
            "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME": additional_application_name,
            "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(report_path),
            "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(registry_path),
        })
        return subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1] /
            "backend/scripts/cloud_preflight.py")], cwd=Path(__file__).resolve().parents[1],
            env=env, capture_output=True, text=True, check=False)

    # One independently labelled idle session is genuinely external. At pool=3 it
    # exceeds the budget, while pool=2 plus that session plus one reserved slot is 4.
    with connect(admin_conninfo) as admin:
        external_state = admin.execute("SELECT application_name,state FROM pg_stat_activity WHERE usename=%s AND application_name=%s",
            (runtime_role, "erp-son-ci-independent")).fetchone()
        assert external_state == ("erp-son-ci-independent", "idle")
    over_budget = run_preflight(3, tmp_path / "budget-over.json")
    assert over_budget.returncode != 0
    over_budget_report = json.loads(over_budget.stderr)["connection_budget"]
    assert over_budget_report["runtime_role_connection_limit"] == 4
    assert over_budget_report["observed_other_runtime_connections"] == 1
    assert over_budget_report["other_concurrent_runtime_connections"] == 1
    assert over_budget_report["planned_connection_budget"] == 5
    assert over_budget_report["within_role_limit"] is False
    assert over_budget_report["write_performed"] is False
    bounded_preflight = run_preflight(2, tmp_path / "budget-two.json")
    assert bounded_preflight.returncode == 0, bounded_preflight.stderr
    bounded_report = json.loads((tmp_path / "budget-two.json").read_text())
    assert bounded_report["planned_connection_budget"] == 4
    assert bounded_report["within_role_limit"] is True
    assert bounded_report["budget_observation_samples"] == 3
    assert bounded_report["external_session_counts_over_window"] == [1, 1, 1], f"bounded report: {bounded_report}"
    assert bounded_report["initial_external_session_count"] == 1, f"bounded report: {bounded_report}"
    assert bounded_report["preflight_client_engine_disposed"] is True
    assert bounded_report["preflight_connection_excluded_from_observed_count"] is True
    assert bounded_report["preflight_physical_connections_created"] == 1
    assert bounded_report["preflight_connection_checkouts"] == 1
    assert set(bounded_report["other_idle_session_age_buckets"]) == {
        "under_5_seconds", "5_to_30_seconds", "30_to_120_seconds",
        "120_seconds_or_more", "unknown"}
    assert all(isinstance(value, int) and value >= 0
        for value in bounded_report["other_idle_session_age_buckets"].values())

    # Integration regression: the same cloud_api process performs the complete read-only
    # preflight, keeps its one verified DBAPI connection checked into the bounded pool,
    # then serves readiness without opening another runtime-role backend connection.
    import urllib.request
    api_report = tmp_path / "api-startup-budget.json"
    api_diagnostics = tmp_path / "api-startup-diagnostics.jsonl"
    api_registry = tmp_path / "api-startup-registry.jsonl"
    api_env = dict(cli_env)
    from gateway_backlog_harness import free_port
    from gateway_test_process import launch_gateway
    api_port = free_port()
    api_env.update({
        "ERPSON_API_PORT": str(api_port), "ERPSON_API_HOST": "127.0.0.1",
        "DATABASE_URL": runtime_url.render_as_string(hide_password=False),
        "ERPSON_EXPECTED_RUNTIME_ROLE": runtime_role,
        "ERPSON_DB_POOL_SIZE": "2", "ERPSON_DB_MAX_OVERFLOW": "0",
        "ERPSON_DB_POOL_TIMEOUT_SECONDS": "30", "ERPSON_DB_CONNECT_TIMEOUT_SECONDS": "10",
        "ERPSON_DB_API_PROCESS_COUNT": "1", "ERPSON_DB_RESERVED_CONNECTIONS": "1",
        "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "0",
        "ERPSON_DB_APPLICATION_NAME": api_application_name,
        "ERPSON_DB_API_APPLICATION_NAME": api_application_name,
        "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME": additional_application_name,
        "ERPSON_DB_PROCESS_LABEL": "cloud_api",
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(api_registry),
        "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(api_report),
        "ERPSON_CLOUD_DIAGNOSTICS_FILE": str(api_diagnostics),
        "ERPSON_CLOUD_STARTUP_PREFLIGHT": "1",
        "APP_ENV": "cloud_test",
    })
    api_process = launch_gateway([sys.executable, str(Path(__file__).resolve().parents[1] /
        "backend/scripts/cloud_api_preflight.py")], cwd=Path(__file__).resolve().parents[1],
        env=api_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if api_process.poll() is not None:
                raise AssertionError(f"integrated API startup exited early: {api_process.returncode}")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{api_port}/ready", timeout=1) as response:
                    assert response.status == 200
                    break
            except Exception:
                time.sleep(.1)
        else:
            raise AssertionError("integrated API read-only preflight/readiness timed out")
        startup_budget = json.loads(api_report.read_text())
        assert startup_budget["preflight_connection_reused"] is True
        assert startup_budget["preflight_client_engine_disposed"] is False
        assert startup_budget["preflight_physical_connections_created"] == 1
        assert startup_budget["preflight_connection_checkouts"] == 1
        assert startup_budget["within_role_limit"] is True
    finally:
        api_process.terminate()
        try:
            api_process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            api_process.kill()
            api_process.wait(timeout=5)
    diagnostic_events = [json.loads(line) for line in api_diagnostics.read_text().splitlines()]
    summary = [event for event in diagnostic_events if event.get("event") == "database_pool_summary"][-1]
    assert summary["new_connection_count"] == 1
    assert summary["physical_close_count"] == 1
    assert summary["connection_identity_checks"] == 1
    assert summary["protocol_pid_matches_server_count"] == 1
    assert summary["application_name_matches_expected_count"] == 1
    assert active_backend_pids(str(api_registry), "cloud_api") == set()

    # Two genuine external sessions make pool=2 + external=2 + reserve=1 exceed
    # CONNECTION LIMIT 4. The integrated launcher must exit before Uvicorn/readiness.
    second_external_engine = create_engine(runtime_url, connect_args={"application_name": "erp-son-ci-independent-two"},
        pool_size=1, max_overflow=0)
    second_external_connection = second_external_engine.connect()
    try:
        blocked_env = dict(api_env)
        blocked_env["ERPSON_CLOUD_CONNECTION_BUDGET_REPORT"] = str(tmp_path / "api-startup-blocked.json")
        blocked_env["ERPSON_CLOUD_DIAGNOSTICS_FILE"] = str(tmp_path / "api-startup-blocked-diagnostics.jsonl")
        blocked = subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1] /
            "backend/scripts/cloud_api_preflight.py")], cwd=Path(__file__).resolve().parents[1],
            env=blocked_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20, check=False)
        assert blocked.returncode != 0, f"integrated preflight unexpectedly passed: {blocked.returncode}"
        blocked_budget = json.loads((tmp_path / "api-startup-blocked.json").read_text())
        assert blocked_budget["within_role_limit"] is False, f"integrated blocked budget: {blocked_budget}"
        assert blocked_budget["block_reason"] == "connection_budget_exceeded", f"integrated blocked budget: {blocked_budget}"
        assert blocked_budget["initial_external_session_count"] == 2, f"integrated blocked budget: {blocked_budget}"
        assert blocked_budget["external_session_counts_over_window"] == [2, 2, 2], f"integrated blocked budget: {blocked_budget}"
        assert blocked_budget["budget_wait_resolved"] is False, f"integrated blocked budget: {blocked_budget}"
        with connect(admin_conninfo) as admin:
            assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s",
                (runtime_role,)).fetchone()[0] == 2
    finally:
        second_external_connection.close()
        second_external_engine.dispose()

    # Simulate a retained idle server-side session with the API app label but no live
    # QueuePool registry entry. It must remain external rather than being exempted.
    retained_engine = create_engine(runtime_url, connect_args={"application_name": api_application_name},
        pool_size=1, max_overflow=0)
    retained_connection = retained_engine.connect()
    try:
        retained_budget = run_preflight(2, tmp_path / "budget-retained-idle.json")
        assert retained_budget.returncode != 0
        retained_report = json.loads(retained_budget.stderr)["connection_budget"]
        assert retained_report["api_labeled_runtime_connections"] == 1
        assert retained_report["api_owned_runtime_connections"] == 0
        assert retained_report["unverified_api_label_connections"] == 1
        assert retained_report["other_concurrent_runtime_connections"] == 2
        assert set(retained_report["other_idle_session_age_buckets"]) == {
            "under_5_seconds", "5_to_30_seconds", "30_to_120_seconds",
            "120_seconds_or_more", "unknown"}
        assert retained_report["external_session_counts_over_window"] == [2, 2, 2], f"retained report: {retained_report}"
        assert retained_report["planned_connection_budget"] == 5
    finally:
        retained_connection.close()
        retained_engine.dispose()
    with connect(admin_conninfo) as admin:
        assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s AND application_name='erp-son-cloud-preflight'",
            (runtime_role,)).fetchone()[0] == 0

    # Faithfully reproduce the old default 5+10 QueuePool against the provisioned role.
    legacy = create_engine(runtime_url, connect_args={"connect_timeout": 3}, pool_size=5,
        max_overflow=10, pool_timeout=2, pool_pre_ping=True)
    held = []
    try:
        for _ in range(3):
            held.append(legacy.connect())
        with pytest.raises(OperationalError) as exhausted:
            legacy.connect()
        observed = database_diagnostics.classify_exception(exhausted.value)
        assert observed["sqlstate"] == "53300"
        assert observed["error_category"] == "postgres_connection_limit"
        assert observed["failure_subtype"] == "postgres_connection_limit"
        assert observed["retryable"] is False
        with connect(admin_conninfo) as admin:
            assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s",
                (runtime_role,)).fetchone()[0] == 4
    finally:
        for connection in held:
            connection.close()
        legacy.dispose()
    with connect(admin_conninfo) as admin:
        assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s",
            (runtime_role,)).fetchone()[0] == 1
        assert admin.execute("SELECT application_name,state FROM pg_stat_activity WHERE usename=%s",
            (runtime_role,)).fetchone() == ("erp-son-ci-independent", "idle")

    old_session, old_engine, old_pool_size, old_overflow, old_env = (
        main.SessionLocal, main.engine, main.POOL_SIZE, main.MAX_OVERFLOW, main.APP_ENV)
    reports = []
    try:
        for pool_condition in ("cold", "warm"):
            database_diagnostics.reset_for_tests()
            engine = create_engine(runtime_url, connect_args={"connect_timeout": 10,
                "application_name": api_application_name}, pool_size=2, max_overflow=0,
                pool_timeout=30, pool_pre_ping=True, pool_recycle=1800,
                pool_reset_on_return="rollback")
            instrument_pool(engine, pool_size=2, max_overflow=0, pool_timeout=30, connect_timeout=10)
            Session = sessionmaker(bind=engine, expire_on_commit=False)
            if pool_condition == "warm":
                # Keep exactly one already-established API connection checked in.
                warmed = engine.connect()
                warmed.close()
                assert engine.pool.checkedin() == 1 and engine.pool.checkedout() == 0
            budget_path = tmp_path / f"budget-{pool_condition}.json"
            verified_budget = run_preflight(2, budget_path)
            assert verified_budget.returncode == 0, verified_budget.stderr
            budget = json.loads(budget_path.read_text())
            expected_api_sessions = 1 if pool_condition == "warm" else 0
            assert budget["observed_other_runtime_connections"] == 1 + expected_api_sessions
            assert budget["api_owned_runtime_connections"] == expected_api_sessions
            assert budget["api_connections_included_in_pool_budget"] == expected_api_sessions
            assert budget["other_concurrent_runtime_connections"] == 1
            assert budget["planned_connection_budget"] == 4 and budget["within_role_limit"] is True
            with connect(admin_conninfo) as admin:
                assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s AND application_name='erp-son-cloud-preflight'",
                    (runtime_role,)).fetchone()[0] == 0
            main.SessionLocal = Session
            main.engine = engine
            main.POOL_SIZE = 2
            main.MAX_OVERFLOW = 0
            main.APP_ENV = "cloud_test"
            run_id = uuid.uuid4().hex[:12]
            message_ids = [str(uuid.uuid4()) for _ in range(600)]
            base = datetime.now(timezone.utc)
            rows = [{
                "schema_version": 1, "message_id": message_ids[i], "tenant_id": tenant_id,
                "factory_id": factory_id, "gateway_id": gateway_id, "machine_id": machine_ids[i % len(machine_ids)],
                "timestamp": (base + timedelta(milliseconds=i)).isoformat(),
                "gateway_received_at": base.isoformat(), "source": "simulation", "quality": "GOOD",
                "values": {"temperature_actual": 700 + i % 20},
            } for i in range(600)]
            batches = [rows[i:i + 50] for i in range(0, 600, 50)]
            headers = {"X-Gateway-Token": token, "X-Benchmark-Run-ID": run_id}
            poll_stop = threading.Event()
            observed_sessions = []

            def poll_runtime_role_sessions():
                with connect(admin_conninfo, autocommit=True) as admin:
                    while not poll_stop.is_set():
                        observed_sessions.append(admin.execute(
                            "SELECT count(*) FROM pg_stat_activity WHERE usename=%s", (runtime_role,)).fetchone()[0])
                        poll_stop.wait(.01)

            poller = threading.Thread(target=poll_runtime_role_sessions, daemon=True)
            poller.start()
            started = time.perf_counter()
            cleanup = cleanup_factory(profile, token, "phase231_ci")
            assert cleanup.engine.pool.size() == 1
            assert cleanup.engine.pool._max_overflow == 0
            try:
                with TestClient(main.app) as api:
                    def send(batch):
                        return api.post("/api/telemetry/ingest/batch", json={"messages": batch}, headers=headers)
                    with ThreadPoolExecutor(max_workers=6) as executor:
                        responses = list(executor.map(send, batches))
                    failures = [{"status": response.status_code, "detail": response.text[:400]}
                        for response in responses if response.status_code != 200]
                    assert not failures, failures
                    results = [item for response in responses for item in response.json()["results"]]
                    acknowledged_ids = {item["message_id"] for item in results}
                    assert len(responses) == 12
                    assert len(results) == 600 and all(item["accepted"] for item in results)
                    assert acknowledged_ids == set(message_ids)
                    assert all(not item["duplicate"] for item in results)
                    settlement = api.get("/api/telemetry/ingest/benchmark-settlement",
                        params={"run_id": run_id, "expected_requests": 12}, headers={**headers,
                            "Tenant-Id": tenant_id, "Factory-Id": factory_id, "Gateway-Id": gateway_id})
                    assert settlement.status_code == 200, settlement.text[:400]
                    settled = settlement.json()
                    assert settled["settled"] is True and settled["started"] == settled["completed"] == 12
                    assert settled["active"] == 0

                with Session() as db:
                    telemetry_ids = set(db.scalars(select(main.Telemetry.message_id).where(
                        main.Telemetry.tenant_id == tenant_id, main.Telemetry.factory_id == factory_id,
                        main.Telemetry.gateway_id == gateway_id, main.Telemetry.message_id.in_(message_ids))).all())
                    receipt_ids = set(db.scalars(select(main.TelemetryIngestionReceipt.message_id).where(
                        main.TelemetryIngestionReceipt.tenant_id == tenant_id,
                        main.TelemetryIngestionReceipt.factory_id == factory_id,
                        main.TelemetryIngestionReceipt.gateway_id == gateway_id,
                        main.TelemetryIngestionReceipt.message_id.in_(message_ids))).all())
                    assert telemetry_ids == receipt_ids == set(message_ids)
                    assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
                        main.Telemetry.message_id.in_(message_ids))) == 600
                    assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
                        main.TelemetryIngestionReceipt.message_id.in_(message_ids))) == 600
                cleanup.record([{"message_id": mid} for mid in message_ids])
                assert cleanup.cleanup() is True
                with Session() as db:
                    assert db.scalar(select(func.count()).select_from(main.Telemetry).where(
                        main.Telemetry.tenant_id == tenant_id, main.Telemetry.gateway_id == gateway_id,
                        main.Telemetry.message_id.in_(message_ids))) == 0
                    assert db.scalar(select(func.count()).select_from(main.TelemetryIngestionReceipt).where(
                        main.Telemetry.tenant_id == tenant_id, main.Telemetry.gateway_id == gateway_id,
                        main.Telemetry.message_id.in_(message_ids))) == 0
                assert engine.pool.checkedout() == 0
                # QueuePool.overflow() is negative while the pool has free slots;
                # zero is the saturation point when no extra overflow is allowed.
                assert engine.pool.overflow() <= 0
                pool_metrics = database_diagnostics.pool_snapshot(engine.pool, 2, 0, 30, 10)
                # Process-wide diagnostics can include the API lifespan's one
                # startup connection alongside the bounded two-slot request pool.
                # The runtime-role poll below independently enforces total sessions
                # (API pool plus one external connection) at no more than three.
                assert pool_metrics["peak_checked_out_connections"] <= 3
                assert pool_metrics["peak_overflow"] == 0
                # Connection creation is a lifetime count and may include a
                # replacement/startup connection; pool capacity is asserted via
                # QueuePool configuration, overflow, checkout peak, and live sessions.
                assert pool_metrics["new_connection_count"] >= 1
                assert max(observed_sessions or [0]) <= 3
                reports.append({"condition": pool_condition, "generated": 600, "attempted_batches": len(batches),
                    "acknowledged": len(results), "persisted_telemetry": len(telemetry_ids),
                    "persisted_receipts": len(receipt_ids), "http_errors": 0, "retries": 0,
                    "unknown_ids": 0, "duplicate_db_records": 0, "cleanup_succeeded": True,
                    "role_connection_limit": role_limit, "api_pool_size": 2, "max_overflow": 0,
                    "independent_idle_runtime_sessions": 1,
                    "peak_checked_out": pool_metrics["peak_checked_out_connections"],
                    "peak_all_observed_runtime_sessions": max(observed_sessions or [0]),
                    "pool_checkout_wait_p95_ms": pool_metrics["checkout_wait_ms"]["p95"],
                    "new_connections": pool_metrics["new_connection_count"],
                    "elapsed_seconds": round(time.perf_counter() - started, 3)})
            finally:
                poll_stop.set()
                poller.join(timeout=2)
                engine.dispose()
                assert active_backend_pids(str(registry_path), "cloud_api") == set()
                with connect(admin_conninfo) as admin:
                    assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s",
                        (runtime_role,)).fetchone()[0] == 1
                    assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s AND application_name=%s",
                        (runtime_role, api_application_name)).fetchone()[0] == 0
        return observed, reports
    finally:
        main.SessionLocal, main.engine, main.POOL_SIZE, main.MAX_OVERFLOW, main.APP_ENV = (
            old_session, old_engine, old_pool_size, old_overflow, old_env)
        external_connection.close()
        external_engine.dispose()
        with connect(admin_conninfo) as admin:
            assert admin.execute("SELECT count(*) FROM pg_stat_activity WHERE usename=%s",
                (runtime_role,)).fetchone()[0] == 0
        if old_registry_path is None:
            os.environ.pop("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", None)
        else:
            os.environ["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = old_registry_path
        if old_process_label is None:
            os.environ.pop("ERPSON_DB_PROCESS_LABEL", None)
        else:
            os.environ["ERPSON_DB_PROCESS_LABEL"] = old_process_label
        if old_api_application_name is None:
            os.environ.pop("ERPSON_DB_API_APPLICATION_NAME", None)
        else:
            os.environ["ERPSON_DB_API_APPLICATION_NAME"] = old_api_application_name


@pytest.mark.skipif(
    os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1",
    reason="requires the explicitly enabled disposable PostgreSQL role-test service",
)
def test_full_ci_cleanup_preflight_cli_benchmark_profile_and_fixture_isolation(tmp_path, monkeypatch):
    """Exercise provisioning, fixture seed, both verification CLIs and scoped cleanup on PG 17."""
    from psycopg import connect, sql
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL, make_url

    from backend.app import models as _models  # register the complete application schema
    from backend.app.database import Base
    from backend.scripts.cloud_ci_roles import (
        CLEANUP_DELETE,
        CLEANUP_INSERT,
        CLEANUP_POLICIES,
        CLEANUP_SELECT,
        CLEANUP_UPDATE,
        FACTORY,
        GATEWAY,
        MACHINES,
        PROJECT_REF,
        ROLE_POLICY_NAMES,
        RUNTIME_POLICIES,
        TENANT_A,
        expected_privileges,
    )
    import sys
    if str(Path(__file__).resolve().parents[1]) not in sys.path:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

    from backend.scripts.setup_cloud_ci import (
        postgres_scram_verifier,
        provision_role,
        psycopg_conninfo_from_url,
        secret_path,
        write_private,
    )

    del _models
    raw_test_url = os.environ["ERPSON_CI_ROLE_TEST_URL"]
    base_url = make_url(raw_test_url)
    assert base_url.drivername.startswith("postgresql")
    assert base_url.host in {"127.0.0.1", "localhost", "::1"}
    assert base_url.database == "erp_phase231"
    assert base_url.username == "postgres"

    runtime_role = "erp_cloud_ci_runtime"
    cleanup_role = "erp_cloud_ci_cleanup"
    fixture_role = "erp_fixture"
    test_db = f"ci_role_e2e_{uuid.uuid4().hex[:12]}"
    created_roles: list[str] = []
    admin_conninfo = psycopg_conninfo_from_url(base_url)
    with connect(admin_conninfo, autocommit=True) as server:
        fixed_roles = {row[0] for row in server.execute(
            "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)",
            ([runtime_role, cleanup_role, fixture_role],),
        ).fetchall()}
        assert not fixed_roles, "Disposable PostgreSQL service unexpectedly contains fixed CI roles."
        server.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(test_db)))

    try:
        db_url = base_url.set(database=test_db)
        admin_db_conninfo = psycopg_conninfo_from_url(db_url)
        schema_engine = create_engine(db_url)
        Base.metadata.create_all(schema_engine)
        with schema_engine.begin() as schema:
            schema.exec_driver_sql("CREATE TABLE public.alembic_version (version_num varchar(32) NOT NULL)")
            schema.exec_driver_sql("INSERT INTO public.alembic_version VALUES ('bc419ad67e21')")
            schema.exec_driver_sql("""
                INSERT INTO public.tenants (id,name,slug,is_active,created_at)
                VALUES ('phase22-int-tenant-a','Synthetic tenant A','phase22-int-tenant-a',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.factories (id,tenant_id,name,timezone,is_active,created_at)
                VALUES ('phase22-int-factory-a','phase22-int-tenant-a','Mac Phase 2.2 fixture','Europe/Istanbul',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.gateways (id,tenant_id,factory_id,name,credential_hash,created_at)
                VALUES ('phase22-sim-gateway-a','phase22-int-tenant-a','phase22-int-factory-a',
                        'Mac Phase 2.2 gateway',repeat('a',64),now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.machines
                    (id,tenant_id,factory_id,gateway_id,name,machine_type,is_active,created_at)
                VALUES ('furnace-melt-01','phase22-int-tenant-a','phase22-int-factory-a',
                        'phase22-sim-gateway-a','Mac Phase 2.2 furnace','aluminum_melting_furnace',TRUE,now())
            """)
            schema.exec_driver_sql("""
                INSERT INTO public.telemetry
                    (message_id,tenant_id,factory_id,gateway_id,machine_id,timestamp,received_at,
                     source,quality,values_json)
                VALUES ('mac-fixture-message','phase22-int-tenant-a','phase22-int-factory-a',
                        'phase22-sim-gateway-a','furnace-melt-01',now(),now(),'simulation','GOOD','{"fixture":"Mac Phase 2.2"}'::jsonb)
            """)
        schema_engine.dispose()

        runtime_targets = set(RUNTIME_POLICIES)
        cleanup_targets = set(CLEANUP_POLICIES)
        seed_targets = {"tenants", "factories", "gateways", "plc_devices", "machines", "tags", "tag_mappings"}
        policy_targets = runtime_targets | cleanup_targets | seed_targets
        fixture_password = secrets.token_urlsafe(36)
        runtime_password = secrets.token_urlsafe(48)
        cleanup_password = secrets.token_urlsafe(48)
        token = secrets.token_urlsafe(48)
        assert postgres_scram_verifier(runtime_password).startswith("SCRAM-SHA-256$4096:")
        assert postgres_scram_verifier(cleanup_password).startswith("SCRAM-SHA-256$4096:")

        with connect(admin_db_conninfo) as owner:
            for table in sorted(policy_targets):
                owner.execute(sql.SQL("ALTER TABLE public.{} ENABLE ROW LEVEL SECURITY").format(sql.Identifier(table)))
            owner.execute(sql.SQL("""
                CREATE ROLE erp_fixture LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE
                    NOINHERIT NOREPLICATION NOBYPASSRLS
            """).format(sql.Literal(fixture_password)))
            created_roles.append(fixture_role)
            owner.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO erp_fixture").format(sql.Identifier(test_db)))
            owner.execute("GRANT USAGE ON SCHEMA public TO erp_fixture")
            owner.execute("GRANT SELECT ON TABLE public.alembic_version TO erp_fixture")
            seed_privileges = ("tenants", "factories", "gateways", "plc_devices", "machines", "tags", "tag_mappings")
            for table in seed_privileges:
                owner.execute(sql.SQL("GRANT SELECT,INSERT,UPDATE ON TABLE public.{} TO erp_fixture").format(sql.Identifier(table)))
                predicate = ("id='phase22-int-tenant-a'" if table == "tenants"
                             else "tenant_id='phase22-int-tenant-a'")
                owner.execute(sql.SQL("CREATE POLICY erp_fixture_phase22_scope ON public.{} FOR ALL TO erp_fixture USING ({}) WITH CHECK ({})").format(
                    sql.Identifier(table), sql.SQL(predicate), sql.SQL(predicate)))
        # The role setup's existing provisioner builds the fixed allowlists/policies in separate transactions.
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, runtime_role, runtime_password)
        created_roles.append(runtime_role)
        with connect(admin_db_conninfo) as owner:
            assert owner.execute("SELECT rolconnlimit FROM pg_roles WHERE rolname=%s", (runtime_role,)).fetchone() == (4,)
        with connect(admin_db_conninfo) as owner:
            with owner.transaction():
                provision_role(owner, cleanup_role, cleanup_password)
        created_roles.append(cleanup_role)
        with connect(admin_db_conninfo) as owner:
            assert owner.execute("SELECT rolconnlimit FROM pg_roles WHERE rolname=%s", (cleanup_role,)).fetchone() == (2,)

        runtime_url = URL.create("postgresql+psycopg", username=runtime_role, password=runtime_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        cleanup_url = URL.create("postgresql+psycopg", username=cleanup_role, password=cleanup_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        fixture_login_url = URL.create("postgresql+psycopg", username=fixture_role, password=fixture_password,
            host=base_url.host, port=base_url.port, database=test_db, query={"sslmode": "disable"})
        ca_path = tmp_path / "test-root-ca.pem"
        ca_path.write_text("disposable local regression placeholder; TLS disabled only under guarded E2E override", encoding="utf-8")
        secret_dir = tmp_path / "ci-private"
        monkeypatch.setenv("ERPSON_CLOUD_CI_SECRET_DIR", str(secret_dir))
        write_private(secret_path("gateway_token"), token)
        write_private(secret_path("runtime_dsn"), runtime_url.render_as_string(hide_password=False))
        write_private(secret_path("cleanup_dsn"), cleanup_url.render_as_string(hide_password=False))

        # load_local_configuration needs a syntactically valid, CA-verified fixture DSN;
        # it is never connected to in this isolated workflow. Seed itself uses the guarded loopback DSN.
        fixture_config_url = URL.create("postgresql+psycopg", username=fixture_role, password=fixture_password,
            host=base_url.host, port=base_url.port, database=test_db,
            query={"sslmode": "verify-full", "sslrootcert": str(ca_path)})
        cli_env = os.environ.copy()
        cli_env.update({
            "ERPSON_CLOUD_CI_SECRET_DIR": str(secret_dir),
            "ERPSON_CI_ROLE_SETUP_E2E": "1",
            "ERPSON_CI_ROLE_TEST_URL": raw_test_url,
            "ERPSON_CLOUD_TEST_ENABLE": "1",
            "ERPSON_SUPABASE_PROJECT_REF": PROJECT_REF,
            "SUPABASE_URL": f"https://{PROJECT_REF}.supabase.co",
            "ERPSON_EXPECTED_DB_HOST": base_url.host,
            "ERPSON_FIXTURE_DB_ROLE": fixture_role,
            "ERPSON_FIXTURE_DATABASE_URL": fixture_config_url.render_as_string(hide_password=False),
        })
        repo = Path(__file__).resolve().parents[1]
        setup_cli = (["bash"] if os.name == "nt" else []) + [str(repo / "setup-cloud-ci.sh")]

        # The actual --seed-fixture setup CLI runs the additive fixture seeder against only this PG DB.
        seed_env = dict(cli_env)
        seed_env["ERPSON_FIXTURE_DATABASE_URL"] = fixture_login_url.render_as_string(hide_password=False)
        seeded = subprocess.run([*setup_cli, "--seed-fixture"], cwd=repo, env=seed_env,
                                input=f"{PROJECT_REF}\n", capture_output=True, text=True, check=False)
        assert seeded.returncode == 0, seeded.stderr
        assert token not in seeded.stdout + seeded.stderr
        assert "CI fixture seed completed" in seeded.stdout

        # Verify the runtime CLI and actual PostgreSQL login/serial sequence.
        verified_runtime = subprocess.run([*setup_cli, "--verify-runtime"], cwd=repo, env=cli_env,
                                          capture_output=True, text=True, check=False)
        assert verified_runtime.returncode == 0, verified_runtime.stderr
        assert "passed its read-only schema/RLS/grant/sequence preflight" in verified_runtime.stdout
        assert runtime_password not in verified_runtime.stdout + verified_runtime.stderr
        assert "postgresql+psycopg://" not in verified_runtime.stdout + verified_runtime.stderr
        # A concurrently retained runtime session consumes a real role slot; preflight must block
        # before any write when pool capacity + reserved slot + observed session exceeds four.
        with connect(psycopg_conninfo_from_url(runtime_url)):
            blocked_runtime = subprocess.run([*setup_cli, "--verify-runtime"], cwd=repo, env=cli_env,
                capture_output=True, text=True, check=False)
            assert blocked_runtime.returncode != 0
            blocked_report = json.loads(blocked_runtime.stderr)
            assert blocked_report["category"] == "connection_budget_exceeded"
            assert blocked_report["connection_budget"]["observed_other_runtime_connections"] == 1
            assert blocked_report["connection_budget"]["other_concurrent_runtime_connections"] == 1
            assert blocked_report["connection_budget"]["api_connections_included_in_pool_budget"] == 0
            assert blocked_report["connection_budget"]["planned_connection_budget"] == 5
            assert blocked_report["connection_budget"]["write_performed"] is False
            assert runtime_password not in blocked_runtime.stdout + blocked_runtime.stderr

        cleanup_cli = subprocess.run([*setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                     capture_output=True, text=True, check=False)
        assert cleanup_cli.returncode == 0, cleanup_cli.stderr
        cleanup_report = json.loads(cleanup_cli.stdout)
        assert cleanup_report == {
            "ok": True, "stage": "cleanup_readonly_verification", "category": "passed",
            "read_only_transaction": True, "writes_performed": False,
        }
        assert token not in cleanup_cli.stdout + cleanup_cli.stderr
        assert cleanup_password not in cleanup_cli.stdout + cleanup_cli.stderr
        assert "postgresql+psycopg://" not in cleanup_cli.stdout + cleanup_cli.stderr

        # Each failure class is produced by the real --verify-cleanup CLI and contains no secrets.
        cleanup_secret_path = secret_path("cleanup_dsn")
        cleanup_dsn_saved = cleanup_secret_path.read_text(encoding="utf-8")

        def expect_cleanup_category(category: str):
            result = subprocess.run([*setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                    capture_output=True, text=True, check=False)
            assert result.returncode != 0, result.stdout
            report = json.loads(result.stderr)
            assert report["category"] == category, report
            assert report["writes_performed"] is False
            for secret in (token, cleanup_password, runtime_password, fixture_password):
                assert secret not in result.stdout + result.stderr
            assert "postgresql+psycopg://" not in result.stdout + result.stderr
            assert "credential_hash" not in result.stdout + result.stderr
            return report

        # TLS/host mismatch.
        wrong_host_url = cleanup_url.set(host="wrong.invalid").render_as_string(hide_password=False)
        cleanup_secret_path.write_text(wrong_host_url, encoding="utf-8")
        cleanup_secret_path.chmod(0o600)
        assert expect_cleanup_category("tls_or_connection_error")["read_only_transaction"] is False
        cleanup_secret_path.write_text(cleanup_dsn_saved, encoding="utf-8")
        cleanup_secret_path.chmod(0o600)

        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER ROLE erp_cloud_ci_cleanup BYPASSRLS")
        assert expect_cleanup_category("role_attributes_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER ROLE erp_cloud_ci_cleanup NOBYPASSRLS")

        with connect(admin_db_conninfo) as owner:
            owner.execute("REVOKE SELECT ON TABLE public.tenants FROM erp_cloud_ci_cleanup")
        assert expect_cleanup_category("effective_grants_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("GRANT SELECT ON TABLE public.tenants TO erp_cloud_ci_cleanup")

        # Deployed legacy cleanup_scope remains accepted; only a deliberate test mutation fails.
        with connect(admin_db_conninfo) as owner:
            owner.execute("DROP POLICY cleanup_scope ON public.tenants")
            owner.execute("CREATE POLICY wrong_cleanup_scope ON public.tenants FOR ALL TO erp_cloud_ci_cleanup USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")
        assert expect_cleanup_category("rls_policy_name_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("DROP POLICY wrong_cleanup_scope ON public.tenants")
            owner.execute("CREATE POLICY cleanup_scope ON public.tenants FOR ALL TO erp_cloud_ci_cleanup USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")

        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER POLICY cleanup_scope ON public.tenants USING (id='phase22-int-tenant-b') WITH CHECK (id='phase22-int-tenant-b')")
        assert expect_cleanup_category("rls_predicate_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("ALTER POLICY cleanup_scope ON public.tenants USING (id='phase22-int-tenant-a') WITH CHECK (id='phase22-int-tenant-a')")

        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.factories SET is_active=FALSE WHERE id='phase231-ci-factory-a'")
        assert expect_cleanup_category("fixture_missing")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.factories SET is_active=TRUE WHERE id='phase231-ci-factory-a'")

        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.gateways SET credential_hash=%s WHERE id=%s", ("0"*64, GATEWAY))
        assert expect_cleanup_category("gateway_token_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.gateways SET credential_hash=%s WHERE id=%s",
                          (hashlib.sha256(token.encode()).hexdigest(), GATEWAY))

        ci_machine = MACHINES[0]
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.machines SET is_active=FALSE WHERE id=%s", (ci_machine,))
        assert expect_cleanup_category("machine_ownership_mismatch")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("UPDATE public.machines SET is_active=TRUE WHERE id=%s", (ci_machine,))

        with connect(admin_db_conninfo) as owner:
            owner.execute("""
                INSERT INTO public.gateway_health
                    (id,tenant_id,gateway_id,observed_at,online,pending_count,details_json)
                VALUES (%s,%s,%s,now(),TRUE,0,'{}'::jsonb)
            """, (str(uuid.uuid4()), TENANT_A, GATEWAY))
        assert expect_cleanup_category("recent_gateway_heartbeat")["read_only_transaction"] is True
        with connect(admin_db_conninfo) as owner:
            owner.execute("DELETE FROM public.gateway_health WHERE tenant_id=%s AND gateway_id=%s",
                          (TENANT_A, GATEWAY))

        # Successful read-only CLI again after restoring the isolated fixture state.
        verified_cleanup = subprocess.run([*setup_cli, "--verify-cleanup"], cwd=repo, env=cli_env,
                                          capture_output=True, text=True, check=False)
        assert verified_cleanup.returncode == 0, verified_cleanup.stderr
        assert json.loads(verified_cleanup.stdout)["read_only_transaction"] is True

        # The cleanup verifier's OPC UA config uses the same canonical fixture machine catalog.
        import importlib.util
        opcua_spec = importlib.util.spec_from_file_location(
            "cloud_opcua_e2e_cleanup_test", repo / "scripts/cloud_opcua_gateway_e2e.py")
        opcua_e2e = importlib.util.module_from_spec(opcua_spec)
        assert opcua_spec.loader is not None
        opcua_spec.loader.exec_module(opcua_e2e)
        opcua_config_path = tmp_path / "e2e-gateway.json"
        opcua_queue_path = tmp_path / "e2e-gateway.sqlite3"
        opcua_e2e.gateway_config("opc.tcp://127.0.0.1:4849/freeopcua/server/",
                                 opcua_queue_path, opcua_config_path)
        opcua_config = json.loads(opcua_config_path.read_text(encoding="utf-8"))
        assert {machine["machine_id"] for machine in opcua_config["machines"]} == set(MACHINES)
        assert ROLE_POLICY_NAMES[cleanup_role] == "cleanup_scope"
        assert len(CLEANUP_POLICIES) == 8

        benchmark_spec = importlib.util.spec_from_file_location(
            "phase231_benchmark_cleanup_test", repo / "scripts/phase231_mac_benchmark.py")
        benchmark = importlib.util.module_from_spec(benchmark_spec)
        assert benchmark_spec.loader is not None
        benchmark_spec.loader.exec_module(benchmark)
        FixtureCleanup = benchmark.FixtureCleanup
        generate_profile_rows = benchmark.generate_profile_rows
        benchmark_profile = {
            "tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
            "machines": [{"machine_id": machine, "tags": []} for machine in MACHINES],
        }
        normal_batch = generate_profile_rows(benchmark_profile, tuple(MACHINES), "ci-normal", datetime.now(timezone.utc), 0)
        burst_rows = generate_profile_rows(benchmark_profile, tuple(MACHINES), "ci-burst", datetime.now(timezone.utc), 3,
                                           count=600, interval_ms=1)
        assert {row["machine_id"] for row in normal_batch} == set(MACHINES)
        assert {row["machine_id"] for row in burst_rows} == set(MACHINES)
        assert all(not row["machine_id"].startswith("furnace-") for row in normal_batch + burst_rows)

        # Construct the read-checked cleanup guard before the synthetic runtime insert so it
        # can compensate only this run's IDs and restore the previously empty snapshots.
        monkeypatch.setenv("ERPSON_EXPECTED_DB_HOST", base_url.host)
        monkeypatch.setenv("ERPSON_FIXTURE_DATABASE_URL", cleanup_url.render_as_string(hide_password=False))
        monkeypatch.setenv("ERPSON_FIXTURE_DB_ROLE", cleanup_role)
        guard = FixtureCleanup(benchmark_profile, token, "phase231_ci")
        assert guard.preflight_result["read_only_transaction"] is True
        assert guard.machine_ids == sorted(MACHINES)
        legacy_failure, role_burst_reports = _assert_provisioned_role_cap_and_api_burst(
            runtime_url, admin_db_conninfo, runtime_role, TENANT_A, FACTORY, GATEWAY,
            tuple(MACHINES), token, FixtureCleanup, benchmark_profile, cli_env, tmp_path)
        assert legacy_failure["sqlstate"] == "53300" and legacy_failure["retryable"] is False
        assert [report["condition"] for report in role_burst_reports] == ["cold", "warm"]
        for report in role_burst_reports:
            assert report["generated"] == report["acknowledged"] == 600
            assert report["persisted_telemetry"] == report["persisted_receipts"] == 600
            assert report["http_errors"] == report["retries"] == report["unknown_ids"] == 0
            assert report["duplicate_db_records"] == 0 and report["cleanup_succeeded"] is True
        print("PG_ROLE_LIMIT_BURST " + json.dumps(role_burst_reports, sort_keys=True, separators=(",", ":")))
        test_message_id = "ci-owned-test-message"
        receipt_hash = hashlib.sha256(b"disposable synthetic payload").hexdigest()
        with connect(psycopg_conninfo_from_url(runtime_url)) as runtime:
            visible = runtime.execute("SELECT message_id FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchall()
            assert visible == []
            with pytest.raises(Exception) as denied_delete:
                runtime.execute("DELETE FROM public.telemetry WHERE message_id='mac-fixture-message'")
            assert "InsufficientPrivilege" in type(denied_delete.value).__name__
            runtime.rollback()
        with connect(psycopg_conninfo_from_url(runtime_url)) as runtime:
            runtime.execute("""
                INSERT INTO public.telemetry
                    (message_id,tenant_id,factory_id,gateway_id,machine_id,timestamp,gateway_received_at,
                     received_at,source,quality,values_json)
                VALUES (%s,%s,%s,%s,%s,now(),now(),now(),'simulation','GOOD',%s::jsonb)
            """, (test_message_id,TENANT_A,FACTORY,GATEWAY,MACHINES[0],'{"temperature_actual":701}'))
            runtime.execute("""
                INSERT INTO public.telemetry_ingestion_receipts
                    (message_id,tenant_id,factory_id,gateway_id,payload_hash,accepted_at,disposition)
                VALUES (%s,%s,%s,%s,%s,now(),'inserted')
            """, (test_message_id,TENANT_A,FACTORY,GATEWAY,receipt_hash))
            runtime.execute("""
                INSERT INTO public.machine_latest_values
                    (tenant_id,machine_id,factory_id,gateway_id,timestamp,message_id,quality,source,values_json)
                VALUES (%s,%s,%s,%s,now(),%s,'GOOD','simulation','{"temperature_actual":701}'::jsonb)
            """, (TENANT_A,MACHINES[0],FACTORY,GATEWAY,test_message_id))

        with connect(psycopg_conninfo_from_url(cleanup_url)) as cleanup:
            assert cleanup.execute("SELECT message_id FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchall() == []
            assert cleanup.execute("SELECT id FROM public.machines WHERE id='furnace-melt-01'").fetchall() == []
            assert cleanup.execute("DELETE FROM public.telemetry WHERE message_id='mac-fixture-message'").rowcount == 0
            with pytest.raises(Exception) as denied_update:
                cleanup.execute("UPDATE public.telemetry SET quality='BAD' WHERE message_id='mac-fixture-message'")
            assert "InsufficientPrivilege" in type(denied_update.value).__name__
            cleanup.rollback()

        guard.record([{"message_id": test_message_id}])
        assert guard.cleanup() is True
        with connect(admin_db_conninfo) as owner:
            assert owner.execute("SELECT 1 FROM public.telemetry WHERE message_id=%s", (test_message_id,)).fetchall() == []
            assert owner.execute("SELECT 1 FROM public.telemetry_ingestion_receipts WHERE message_id=%s", (test_message_id,)).fetchall() == []
            assert owner.execute("SELECT 1 FROM public.machine_latest_values WHERE tenant_id=%s AND machine_id=%s",
                                 (TENANT_A,MACHINES[0])).fetchall() == []
            mac_row = owner.execute("SELECT message_id,quality FROM public.telemetry WHERE message_id='mac-fixture-message'").fetchone()
            assert mac_row == ("mac-fixture-message", "GOOD")
            assert owner.execute("SELECT id FROM public.machines WHERE id='furnace-melt-01'").fetchone() == ("furnace-melt-01",)

    finally:
        with connect(admin_conninfo, autocommit=True) as server:
            server.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(test_db)))
            for role in reversed(created_roles):
                server.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))
