from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import stat

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, TimeoutError as SQLAlchemyTimeoutError

from backend.app import database_diagnostics as diagnostics
from backend.app.database import instrument_pool

_report_spec = importlib.util.spec_from_file_location("cloud_integration_report_pool_test",
    Path(__file__).resolve().parents[1] / "scripts/cloud_integration_report.py")
cloud_report = importlib.util.module_from_spec(_report_spec)
assert _report_spec.loader is not None
_report_spec.loader.exec_module(cloud_report)


def test_unknown_operational_error_is_not_assumed_to_be_transient():
    unknown = OperationalError("SELECT 1", {}, RuntimeError("private detail secret"))
    detail = diagnostics.classify_exception(unknown)
    assert detail["error_category"] == "database_operational_error"
    assert detail["failure_subtype"] == "database_operational_error"
    assert detail["retryable"] is False
    assert detail["sqlstate"] is None
    assert detail["exception_class"] == "OperationalError"
    assert "private detail" not in json.dumps(detail)

    refused = OperationalError("SELECT 1", {}, OSError("connection refused for private-host"))
    detail = diagnostics.classify_exception(refused)
    assert detail["error_category"] == "connection_failure"
    assert detail["failure_subtype"] == "connection_refused"
    assert detail["retryable"] is True
    assert "private-host" not in json.dumps(detail)


def test_postgres_connection_limit_is_classified_and_not_retried():
    class TooManyConnections(Exception):
        sqlstate = "53300"
    exhausted = OperationalError("CONNECT", {}, TooManyConnections("private server text"))
    result = diagnostics.classify_exception(exhausted)
    assert result["error_category"] == "postgres_connection_limit"
    assert result["failure_subtype"] == "postgres_connection_limit"
    assert result["sqlstate"] == "53300"
    assert result["retryable"] is False
    assert "private server text" not in json.dumps(result)

    # Startup failures can arrive from libpq as OperationalError without structured
    # SQLSTATE fields; normalize only the fixed PostgreSQL role-limit phrase.
    startup_limit = OperationalError("CONNECT", {}, Exception("FATAL: too many connections for role \\\"erp_cloud_ci_runtime\\\""))
    startup_result = diagnostics.classify_exception(startup_limit)
    assert startup_result["sqlstate"] == "53300"
    assert startup_result["error_category"] == "postgres_connection_limit"
    assert startup_result["retryable"] is False
    assert "erp_cloud_ci_runtime" not in json.dumps(startup_result)


def test_pool_timeout_tls_and_postgres_authentication_are_distinct():
    pool_timeout = SQLAlchemyTimeoutError("pool secret")
    assert diagnostics.classify_exception(pool_timeout)["failure_subtype"] == "pool_checkout_timeout"
    assert diagnostics.classify_exception(pool_timeout)["retryable"] is True

    tls = OperationalError("CONNECT", {}, OSError("certificate verify failed: secret-ca"))
    tls_result = diagnostics.classify_exception(tls)
    assert tls_result["failure_subtype"] == "tls_certificate_failure"
    assert tls_result["retryable"] is False

    class DriverError(Exception):
        sqlstate = "28P01"
    rejected = OperationalError("CONNECT", {}, DriverError("private database role"))
    rejected_result = diagnostics.classify_exception(rejected)
    assert rejected_result["error_category"] == "database_authentication_failure"
    assert rejected_result["failure_subtype"] == "postgres_authentication_rejected"
    assert rejected_result["retryable"] is False
    assert rejected_result["sqlstate"] == "28P01"
    assert "private database role" not in json.dumps(rejected_result)


def test_windows_socket_failure_codes():
    assert diagnostics.failure_subtype(Exception("(0x0000274D/10061)")) == "connection_refused"
    assert diagnostics.failure_subtype(Exception("(0x00002749/10057)")) == "connection_aborted"


def test_postgres_connection_establishment_refusal_is_classified_without_emitting_dsn(tmp_path, monkeypatch):
    diagnostics.reset_for_tests()
    monkeypatch.setenv("ERPSON_CLOUD_DIAGNOSTICS_FILE", str(tmp_path / "failure.jsonl"))
    engine = create_engine("postgresql+psycopg://synthetic:synthetic@127.0.0.1:1/synthetic",
        connect_args={"connect_timeout": 1}, pool_size=1, max_overflow=0, pool_timeout=.2, pool_pre_ping=True)
    instrument_pool(engine, pool_size=1, max_overflow=0, pool_timeout=.2, connect_timeout=1)
    started = __import__("time").perf_counter()
    try:
        with pytest.raises(OperationalError) as raised:
            with diagnostics.stage("auth_pool_checkout"):
                engine.connect()
        classification = diagnostics.classify_exception(raised.value)
        assert classification["error_category"] == "connection_failure"
        # Windows can retry a closed loopback port until the libpq deadline.
        expected = {"connection_refused"}
        if os.name == "nt":
            expected.update({"connection_timeout", "connection_aborted"})
        assert classification["failure_subtype"] in expected
        assert classification["sqlstate"] is None
        assert classification["retryable"] is True
        rendered = (tmp_path / "failure.jsonl").read_text()
        assert "synthetic:synthetic" not in rendered and "127.0.0.1" not in rendered
        assert "connection refused" not in rendered.lower()
        failure_events = [json.loads(line) for line in rendered.splitlines()
            if json.loads(line).get("event") == "database_connection_failure"]
        assert len(failure_events) == 1
        assert failure_events[0]["failure_stage"] == "auth_connection_open"
        assert failure_events[0]["failure_subtype"] == classification["failure_subtype"]
        snapshot = diagnostics.pool_snapshot(engine.pool, 1, 0, .2, 1)
        assert snapshot["failed_connection_count"] == 1
        assert snapshot["stage_failure_counts"] == {"auth_connection_open": 1}
    finally:
        engine.dispose()


def test_pool_hooks_measure_connect_checkout_checkin_and_invalidation(tmp_path, monkeypatch):
    diagnostics.reset_for_tests()
    monkeypatch.setenv("ERPSON_CLOUD_DIAGNOSTICS_FILE", str(tmp_path / "safe.jsonl"))
    engine = create_engine(f"sqlite:///{tmp_path / 'pool.sqlite3'}", pool_size=1, max_overflow=0,
        pool_timeout=.2, pool_pre_ping=True)
    before = diagnostics.counter_snapshot()
    instrument_pool(engine, pool_size=1, max_overflow=0, pool_timeout=.2, connect_timeout=10)
    try:
        with engine.connect() as conn:
            assert conn.execute(text("select 1")).scalar_one() == 1
        stale = engine.connect()
        stale.invalidate(OSError("closed connection internal detail"))
        stale.close()
        with engine.connect() as recovered:
            assert recovered.execute(text("select 1")).scalar_one() == 1
        assert engine.pool.checkedout() == 0
        summary = diagnostics.pool_snapshot(engine.pool, 1, 0, .2, 10)
        after = diagnostics.counter_snapshot()
        assert summary["configured_pool_size"] == 1
        assert summary["configured_max_overflow"] == 0
        assert summary["pool_capacity"] == 1
        assert summary["pool_checked_out"] == 0
        assert after["new_connection_count"] > before.get("new_connection_count", 0)
        assert after["invalidated_connection_count"] > before.get("invalidated_connection_count", 0)
        assert summary["connection_invalidated"] is True
        assert summary["failed_connection_count"] == sum(summary["stage_failure_counts"].values()) == 0
        assert summary["stage_timing_counts"].get("pool_connect", 0) >= 1
        encoded = (tmp_path / "safe.jsonl").read_text()
        assert "closed connection internal detail" not in encoded
        if os.name != "nt":
            assert stat.S_IMODE((tmp_path / "safe.jsonl").stat().st_mode) == 0o600
    finally:
        engine.dispose()


def test_connection_budget_report_sanitizes_numbers_and_postgres_limit_failure(tmp_path):
    path = tmp_path / "connection-budget.json"
    path.write_text(json.dumps({
        "runtime_role_connection_limit": 4, "configured_pool_size": 3,
        "configured_max_overflow": 0, "api_process_count": 1,
        "api_pool_connection_budget": 3, "other_runtime_pool_budget": 0,
        "other_concurrent_runtime_connections": 0, "reserved_connection_budget": 1,
        "planned_connection_budget": 4, "remaining_connection_budget": 0,
        "within_role_limit": True, "configured_pool_timeout_seconds": 30,
        "configured_connect_timeout_seconds": 10, "preflight_pool_wait_ms": 1.4,
        "api_labeled_runtime_connections": 1, "api_owned_runtime_connections": 1,
        "api_connections_included_in_pool_budget": 1, "unverified_api_label_connections": 0,
        "runtime_sessions_by_process_label": {"cloud_api": {"idle": 1}, "raw-private-label": {"active": 1}},
        "external_session_counts_over_window": [2, 1, 1], "initial_external_session_count": 2,
        "maximum_external_session_count_over_window": 2, "budget_observation_samples": 3,
        "budget_observation_window_ms": 510.2, "budget_wait_resolved": True,
        "preflight_connection_reused": True, "preflight_client_engine_disposed": False,
        "other_idle_session_age_buckets": {"5_to_30_seconds": 1, "private_bucket": 99},
        "protocol_pid": 12345, "backend_pid": 55321, "dsn": "postgresql://private:SECRET@host/db"})
        + "\n", encoding="utf-8")
    clean = cloud_report.sanitize_connection_budget(path)
    assert clean["runtime_role_connection_limit"] == 4
    assert clean["configured_pool_size"] == 3 and clean["configured_max_overflow"] == 0
    assert clean["planned_connection_budget"] == 4 and clean["within_role_limit"] is True
    assert clean["api_connections_included_in_pool_budget"] == 1
    assert clean["runtime_sessions_by_process_label"] == {"cloud_api": {"idle": 1}}
    assert clean["external_session_counts_over_window"] == [2, 1, 1]
    assert clean["other_idle_session_age_buckets"] == {"5_to_30_seconds": 1}
    assert clean["preflight_connection_reused"] is True and clean["budget_wait_resolved"] is True
    assert "SECRET" not in json.dumps(clean) and "dsn" not in clean
    assert "raw-private-label" not in json.dumps(clean) and "55321" not in json.dumps(clean)

    server_failure = cloud_report.sanitize_server_failure_diagnostics([{
        "error_category": "postgres_connection_limit", "failure_stage": "auth_connection_open",
        "sqlstate": "53300", "failure_subtype": "postgres_connection_limit",
        "exception_class": "OperationalError", "driver_exception_class": "TooManyConnections",
        "connection_invalidated": False, "retryable": False, "raw": "NEVER_KEEP"}])
    assert server_failure[0]["error_category"] == "postgres_connection_limit"
    assert server_failure[0]["sqlstate"] == "53300"
    assert server_failure[0]["retryable"] is False
    assert "NEVER_KEEP" not in json.dumps(server_failure)


def test_sanitized_api_diagnostics_are_included_in_failure_report_artifact(tmp_path):
    path = tmp_path / "bounded.jsonl"
    path.write_text(json.dumps({"event": "database_pool_summary", "configured_pool_size": 5,
        "configured_max_overflow": 10, "configured_pool_timeout_seconds": 30,
        "configured_connect_timeout_seconds": 10, "pool_capacity": 15,
        "peak_checked_out_connections": 6, "peak_overflow": 1,
        "connection_invalidated": True, "new_connection_count": 7,
        "invalidated_connection_count": 1, "failed_connection_count": 1,
        "connection_failures": [{"failure_stage": "auth_connection_open", "error_category": "connection_failure",
            "failure_subtype": "connection_refused", "exception_class": "OperationalError",
            "driver_exception_class": "OperationalError", "sqlstate": None,
            "connection_invalidated": False, "retryable": True, "count": 1}],
        "stage_failure_counts": {"auth_connection_open": 1},
        "stage_timing_counts": {"pool_connect": 1},
        "process_label": "cloud_api",
        "secret": "postgresql://private:DO_NOT_LEAK@db/private"}) + "\n")
    budget_path = tmp_path / "connection-budget.json"
    budget_path.write_text(json.dumps({"runtime_role_connection_limit": 4,
        "configured_pool_size": 3, "configured_max_overflow": 0, "api_process_count": 1,
        "api_pool_connection_budget": 3, "other_runtime_pool_budget": 0,
        "other_concurrent_runtime_connections": 0, "reserved_connection_budget": 1,
        "planned_connection_budget": 4, "remaining_connection_budget": 0,
        "within_role_limit": True, "preflight_pool_wait_ms": 1}), encoding="utf-8")
    output = tmp_path / "report"
    result = __import__("subprocess").run([
        __import__("sys").executable,
        str(Path(__file__).resolve().parents[1] / "scripts/cloud_integration_report.py"),
        "--workflow-status", "success", "--api-diagnostics", str(path), "--connection-budget", str(budget_path),
        "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    report = (output / "cloud-integration-report.json").read_text()
    markdown = (output / "cloud-integration-report.md").read_text()
    assert "DO_NOT_LEAK" not in report + markdown
    parsed = json.loads(report)
    safe = parsed["api_database_diagnostics"]
    assert safe["pool"]["pool_capacity"] == 15
    assert safe["pool"]["process_label"] == "cloud_api"
    assert safe["pool"]["stage_failure_counts"] == {"auth_connection_open": 1}
    assert safe["pool"]["stage_timing_counts"] == {"pool_connect": 1}
    assert safe["connection_failures"][0]["failure_subtype"] == "connection_refused"
    budget = parsed["runtime_connection_budget"]
    assert budget["runtime_role_connection_limit"] == 4
    assert budget["planned_connection_budget"] == 4
    assert "Runtime role connection budget" in markdown
    assert "API database connection diagnostics" in markdown
    assert "Pool size / max overflow / total bounded capacity" in markdown


def test_budget_blocked_before_workload_has_explicit_status_and_null_workload_metrics(tmp_path):
    budget_path = tmp_path / "blocked-budget.json"
    budget_path.write_text(json.dumps({
        "runtime_role_connection_limit": 4, "configured_pool_size": 3,
        "configured_max_overflow": 0, "api_process_count": 1,
        "api_pool_connection_budget": 3, "other_runtime_pool_budget": 0,
        "observed_other_runtime_connections": 1, "other_concurrent_runtime_connections": 1,
        "reserved_connection_budget": 1, "planned_connection_budget": 5,
        "remaining_connection_budget": -1, "within_role_limit": False,
        "write_performed": False,
    }), encoding="utf-8")
    output = tmp_path / "blocked-report"
    result = __import__("subprocess").run([
        __import__("sys").executable,
        str(Path(__file__).resolve().parents[1] / "scripts/cloud_integration_report.py"),
        "--workflow-status", "failure", "--burst-diagnostic-requested",
        "--connection-budget", str(budget_path), "--output-dir", str(output),
    ], capture_output=True, text=True, check=False)
    assert result.returncode == 1
    report = json.loads((output / "cloud-integration-report.json").read_text())
    blocked = report["http_burst_diagnostic"]
    assert blocked["status"] == "blocked_before_workload"
    assert blocked["block_reason"] == "connection_budget_exceeded"
    assert blocked["workload_started"] is False
    assert blocked["selected_test_duration_seconds"] == 0
    for key in ("generated_ids_count", "attempted_ids_count", "acknowledged_ids_count",
        "persisted_telemetry_ids_count", "persisted_receipt_ids_count", "confirmed_missing_ids_count",
        "unknown_unverified_ids_count", "lost_unaccounted_message_count", "http_errors", "retry"):
        assert blocked[key] is None
    metrics = report["metrics"]
    assert metrics["generated_message_count"] is None
    assert metrics["recorded_message_count"] is None
    assert metrics["acknowledged_message_count"] is None
    assert metrics["overall_loss_count"] is None
    assert "connection_budget_exceeded_blocked_before_workload" in metrics["failed_tests"]


def test_bounded_diagnostic_stream_reserves_final_pool_summary_slot(tmp_path, monkeypatch):
    path = tmp_path / "bounded-final.jsonl"
    monkeypatch.setenv("ERPSON_CLOUD_DIAGNOSTICS_FILE", str(path))
    diagnostics.reset_for_tests()
    for _ in range(diagnostics.MAX_DIAGNOSTIC_EVENTS + 10):
        diagnostics.emit_event("gateway_authorization", {"failure_stage": "gateway_authorization", "outcome": "authorized"})
    diagnostics.emit_event("database_pool_summary", {"configured_pool_size": 5,
        "configured_max_overflow": 10, "pool_capacity": 15})
    lines = path.read_text().splitlines()
    assert len(lines) == diagnostics.MAX_DIAGNOSTIC_EVENTS
    assert json.loads(lines[-1])["event"] == "database_pool_summary"
    assert diagnostics.counter_snapshot().get("new_connection_count", 0) == 0
    diagnostics.reset_for_tests()


def test_lifetime_connection_authorization_and_failure_counters_survive_event_truncation(tmp_path, monkeypatch):
    from sqlalchemy import create_engine
    from sqlalchemy.pool import QueuePool
    from backend.app import database_diagnostics as diagnostics
    import importlib.util
    report_path = Path(__file__).resolve().parents[1] / "scripts/cloud_integration_report.py"
    report_spec = importlib.util.spec_from_file_location("cloud_integration_report_cumulative_test", report_path)
    cloud_report = importlib.util.module_from_spec(report_spec)
    assert report_spec.loader is not None
    report_spec.loader.exec_module(cloud_report)

    path = tmp_path / "lifetime-counters.jsonl"
    monkeypatch.setenv("ERPSON_CLOUD_DIAGNOSTICS_FILE", str(path))
    diagnostics.reset_for_tests()
    for _ in range(diagnostics.MAX_DIAGNOSTIC_EVENTS + 25):
        diagnostics.emit_event("gateway_authorization", {
            "failure_stage": "gateway_authorization", "outcome": "authorized"})
    diagnostics.pool_event("do_connect", None)
    diagnostics.pool_event("connect", None, pool_size=3, max_overflow=0,
                           pool_timeout=30, connect_timeout=5)
    diagnostics.record_connection_identity(protocol_pid_matches_server=False,
        application_name_matches=False, supavisor_application_name=False)
    diagnostics.record_failure("pool_connect", RuntimeError(
        "postgresql://must-not-appear:secret@untrusted.invalid/database"))
    engine = create_engine(f"sqlite:///{tmp_path / 'diagnostic-pool.sqlite'}", poolclass=QueuePool)
    try:
        summary = diagnostics.write_pool_summary(engine, 3, 0, 30, 5)
    finally:
        engine.dispose()
    assert summary["connection_attempt_count"] == 1
    assert summary["new_connection_count"] == 1
    assert summary["failed_connection_count"] == 1
    assert summary["connection_identity_checks"] == 1
    assert summary["authorization_outcomes"]["authorized"] == diagnostics.MAX_DIAGNOSTIC_EVENTS + 25
    assert summary["event_dropped_count"] > 0
    lines = path.read_text().splitlines()
    assert len(lines) == diagnostics.MAX_DIAGNOSTIC_EVENTS
    assert json.loads(lines[-1])["event"] == "database_pool_summary"
    assert "must-not-appear" not in path.read_text()
    clean = cloud_report.sanitize_api_database_diagnostics(path)
    assert clean["truncated"] is True
    assert clean["dropped_event_count"] == summary["event_dropped_count"]
    assert clean["authorization_outcomes"]["authorized"] == diagnostics.MAX_DIAGNOSTIC_EVENTS + 25
    assert clean["pool"]["new_connection_count"] == 1
    assert clean["pool"]["failed_connection_count"] == 1
    diagnostics.reset_for_tests()


def test_api_diagnostics_report_allowlists_pool_and_failure_fields(tmp_path):
    path = tmp_path / "api.jsonl"
    events = [
        {"event": "database_connection_failure", "failure_stage": "auth_connection_open",
         "error_category": "connection_failure", "failure_subtype": "connection_refused",
         "exception_class": "OperationalError", "driver_exception_class": "OperationalError",
         "sqlstate": None, "connection_invalidated": False, "retryable": True,
         "message": "postgresql://user:private@host/db SHOULD_NOT_LEAK"},
        {"event": "gateway_authorization", "failure_stage": "gateway_authorization", "outcome": "invalid_credentials"},
        {"event": "database_pool_summary", "configured_pool_size": 5, "configured_max_overflow": 10,
         "configured_pool_timeout_seconds": 30.0, "configured_connect_timeout_seconds": 10,
         "pool_capacity": 15, "peak_checked_out_connections": 6, "peak_overflow": 1,
         "new_connection_count": 7, "invalidated_connection_count": 1, "failed_connection_count": 1,
         "connection_invalidated": True, "event_dropped_count": 0,
         "checkout_wait_ms": {"count": 6, "p50": 1, "p95": 4, "p99": 5, "max": 6},
         "connection_establishment_ms": {"count": 7, "p50": 1, "p95": 2, "p99": 3, "max": 4},
         "stage_timings": {"auth_query_ms": {"count": 6, "p50": 2, "p95": 4, "p99": 5, "max": 6}},
         "stage_failure_counts": {"auth_connection_open": 1},
         "connection_failures": [{"failure_stage": "auth_connection_open", "error_category": "connection_failure",
            "exception_class": "OperationalError", "driver_exception_class": "OperationalError",
            "failure_subtype": "connection_refused", "connection_invalidated": False, "count": 1}]},
    ]
    path.write_text("".join(json.dumps(event) + "\n" for event in events))
    sanitized = cloud_report.sanitize_api_database_diagnostics(path)
    assert sanitized["available"] is True
    assert sanitized["pool"]["configured_pool_size"] == 5
    assert sanitized["pool"]["configured_max_overflow"] == 10
    assert sanitized["pool"]["peak_checked_out_connections"] == 6
    assert sanitized["pool"]["connection_invalidated"] is True
    assert sanitized["connection_failures"][0]["failure_subtype"] == "connection_refused"
    assert sanitized["authorization_outcomes"] == {"invalid_credentials": 1}
    assert "SHOULD_NOT_LEAK" not in json.dumps(sanitized)
    assert "private@host" not in json.dumps(sanitized)
