from __future__ import annotations

import ast
import inspect
import json
import os
import subprocess
import sys
import textwrap

import pytest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from phase252_gateway_mqtt_acceptance import (  # noqa: E402
    PHASE252_BROKER_CONTAINER,
    MACHINES,
    _DisposablePostgresFixtureCleanup,
    _GATEWAY_ENV_KEYS_TO_STRIP,
    _gateway_config,
    _gateway_database_isolation_proven,
    _gateway_paho_failure_summary,
    _gateway_sender_health_summary,
    _startup_log_diagnostic,
    _steady_window_diagnostic,
    _safe_cleanup_failure_code,
    _api_lifespan_shutdown_completed,
    _api_shutdown_was_graceful,
    _mqtt_environment,
    _parse_time,
    _preflight_budget,
    _read_diagnostic_failures,
    _read_diagnostic_sqlstates,
    write_report,
)


def test_disposable_postgres_cleanup_imports_text_for_count_verification():
    method = ast.parse(textwrap.dedent(inspect.getsource(_DisposablePostgresFixtureCleanup.cleanup)))
    imported_names = {
        alias.name for node in ast.walk(method)
        if isinstance(node, ast.ImportFrom) and node.module == "sqlalchemy"
        for alias in node.names
    }
    text_calls = [node for node in ast.walk(method)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "text"]
    assert "text" in imported_names
    assert text_calls


def test_gateway_script_entrypoint_can_import_repository_package():
    result = subprocess.run([sys.executable, str(ROOT / "gateway" / "core.py"), "--help"],
        cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert "--config" in result.stdout
    assert "ModuleNotFoundError" not in result.stderr


def test_runner_startup_dependencies_import_in_clean_process_without_database_configuration(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    code = textwrap.dedent("""\
        import importlib.util, json, os, sys
        from pathlib import Path
        root = Path(sys.argv[1]).resolve()
        sys.path.insert(0, str(root / "scripts"))
        import phase252_gateway_mqtt_acceptance as runner
        from gateway.core import StoreAndForward
        from mqtt_protocol import topic_for
        from simulator.server import FactorySimulator
        from phase231_mac_benchmark import FixtureCleanup
        cleanup_path = root / "scripts" / "cloud_cleanup_preflight.py"
        spec = importlib.util.spec_from_file_location("phase231_cleanup_preflight", cleanup_path)
        assert spec is not None and spec.loader is not None
        cleanup = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cleanup)
        from backend.scripts.disposable_pg_preflight import disposable_pg_environment_is_valid
        print(json.dumps({
            "gateway_core": StoreAndForward.__name__,
            "mqtt_protocol": callable(topic_for),
            "simulator": FactorySimulator.__name__,
            "real_cloud_fixture_cleanup": FixtureCleanup.__name__,
            "cleanup_preflight": callable(cleanup.verify_cleanup_readonly),
            "disposable_preflight": callable(disposable_pg_environment_is_valid),
            "repository_root_added": str(root) in sys.path,
            "database_url_absent": "DATABASE_URL" not in os.environ,
            "protected_dsn_absent": "ERPSON_CLOUD_CLEANUP_DATABASE_URL" not in os.environ,
        }, sort_keys=True))
    """)
    clean_env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "RUNNER_TEMP": str(tmp_path),
        "PYTHONNOUSERSITE": "1",
    }
    result = subprocess.run([sys.executable, "-I", "-c", code, str(ROOT)],
        cwd=tmp_path, env=clean_env, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    imports = json.loads(result.stdout)
    assert imports == {
        "gateway_core": "StoreAndForward",
        "mqtt_protocol": True,
        "simulator": "FactorySimulator",
        "real_cloud_fixture_cleanup": "FixtureCleanup",
        "cleanup_preflight": True,
        "disposable_preflight": True,
        "repository_root_added": True,
        "database_url_absent": True,
        "protected_dsn_absent": True,
    }


def test_real_protected_cli_sanitizes_startup_import_failure_without_workload_or_database(tmp_path):
    runner_temp = tmp_path / "runner"
    hook_dir = tmp_path / "hook"
    home = tmp_path / "home"
    runner_temp.mkdir()
    hook_dir.mkdir()
    home.mkdir()
    probe_state = tmp_path / "activity.json"
    private_db_password = "SYNTHETIC_DB_PASSWORD_DO_NOT_LEAK"
    private_gateway_token = "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789"
    private_ack_key = "SYNTHETIC_ACK_KEY_DO_NOT_LEAK_0123456789"
    private_exception_message = "SYNTHETIC_EXCEPTION_MESSAGE_DO_NOT_LEAK"
    dsn = ("postgresql+psycopg://phase252_test:" + private_db_password
        + "@127.0.0.1:5432/phase252_synthetic?sslmode=disable")
    (hook_dir / "sitecustomize.py").write_text(textwrap.dedent("""\
        import builtins, json, os, socket, subprocess
        from pathlib import Path
        state_path = Path(os.environ["PHASE252_STARTUP_PROBE_STATE"])
        state = {"database_connection_attempts": 0, "database_engine_attempts": 0,
                 "child_process_starts": 0}
        def persist():
            state_path.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        persist()
        original_connect = socket.socket.connect
        def guarded_connect(sock, address):
            if isinstance(address, tuple) and len(address) > 1 and address[1] == 5432:
                state["database_connection_attempts"] += 1
                persist()
                raise OSError("synthetic database connection blocked")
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
            original_create_engine = sqlalchemy.create_engine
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
                    "SYNTHETIC_EXCEPTION_MESSAGE_DO_NOT_LEAK "
                    "SYNTHETIC_DB_PASSWORD_DO_NOT_LEAK "
                    "SYNTHETIC_GATEWAY_TOKEN_DO_NOT_LEAK_0123456789",
                    name="gateway")
            return original_import(name, globals, locals, fromlist, level)
        builtins.__import__ = fail_gateway_import
    """), encoding="utf-8")
    report_path = runner_temp / "protected-cli-report.json"
    workdir = runner_temp / "phase252-gateway-mqtt"
    tested_commit = "e1a86c1df4870461b0e0f9c162b6d7e48da52284"
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": str(home),
        "TMPDIR": str(tmp_path),
        "RUNNER_TEMP": str(runner_temp),
        "GITHUB_SHA": tested_commit,
        "GITHUB_RUN_ID": "99000123462",
        "GITHUB_RUN_ATTEMPT": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": str(hook_dir),
        "PHASE252_STARTUP_PROBE_STATE": str(probe_state),
        "DATABASE_URL": dsn,
        "GATEWAY_TOKEN": private_gateway_token,
        "MQTT_PASSWORD": "SYNTHETIC_MQTT_PASSWORD_DO_NOT_LEAK",
        "MQTT_ACK_SECRET": private_ack_key,
        "ERPSON_MQTT_ACK_SECRET": private_ack_key,
    }
    result = subprocess.run([sys.executable, str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
        "--workdir", str(workdir), "--report", str(report_path),
        "--tested-commit", tested_commit], cwd=tmp_path, env=env,
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    assert result.returncode == 1
    assert report_path.is_file()
    report_text = report_path.read_text(encoding="utf-8")
    report = json.loads(report_text)
    assert report["status"] == "failed" and report["passed"] is False
    assert report["failure_stage"] == "runner_imports"
    assert report["failure_category"] == "ModuleNotFoundError"
    assert report["failure_code"] == "runner_import_failed"
    assert report["workload_started"] is False
    assert report["cleanup_attempted"] is False and report["cleanup_succeeded"] is None
    assert report["tested_commit"] == tested_commit
    assert report["github_run_id"] == "99000123462"
    assert report["github_run_attempt"] == 1
    diagnostic = report["startup_diagnostic"]
    assert diagnostic == {
        "stage": "runner_imports",
        "exception_class": "ModuleNotFoundError",
        "missing_internal_module": "gateway",
        "source_function": "run",
        "source_line": diagnostic["source_line"],
        "workload_started": False,
        "cleanup_attempted": False,
        "cleanup_succeeded": None,
        "tested_commit": tested_commit,
        "github_run_id": "99000123462",
        "github_run_attempt": 1,
    }
    assert type(diagnostic["source_line"]) is int and diagnostic["source_line"] > 0
    source_line = (ROOT / "scripts/phase252_gateway_mqtt_acceptance.py").read_text(
        encoding="utf-8").splitlines()[diagnostic["source_line"] - 1]
    assert "from gateway.core import StoreAndForward" in source_line
    assert set(report["scenario_results"]) == {
        "normal_120s", "historical_3500_live", "broker_120s_recovery",
        "same_sqlite_gateway_restart", "commit_lost_ack_retry",
        "puback_before_persistence", "duplicate_out_of_order_latest",
        "tenant_and_transport_security",
    }
    activity = json.loads(probe_state.read_text(encoding="utf-8"))
    assert activity == {
        "database_connection_attempts": 0,
        "database_engine_attempts": 0,
        "child_process_starts": 0,
    }
    assert list(workdir.iterdir()) == []
    markdown = report_path.with_suffix(".md").read_text(encoding="utf-8")
    combined = report_text + markdown + result.stdout + result.stderr
    for private in (private_db_password, private_gateway_token, private_ack_key,
                    private_exception_message, "SYNTHETIC_MQTT_PASSWORD_DO_NOT_LEAK",
                    "postgresql+psycopg://"):
        assert private not in combined


def test_cli_cleanup_and_reporting_errors_do_not_mask_primary_startup_failure(tmp_path, monkeypatch):
    import phase252_gateway_mqtt_acceptance as runner

    sha = "e1a86c1df4870461b0e0f9c162b6d7e48da52284"
    report_path = tmp_path / "runner-cleanup-failure.json"
    monkeypatch.setenv("GITHUB_RUN_ID", "99000123464")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setattr(sys, "argv", [
        str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
        "--workdir", str(tmp_path / "work"),
        "--report", str(report_path),
        "--tested-commit", sha,
    ])

    def primary_then_secondary(_args, *, report):
        report.update({
            "status": "failed",
            "passed": False,
            "workload_started": False,
            "failure_category": "ModuleNotFoundError",
            "failure_code": "runner_import_failed",
            "failure_stage": "runner_imports",
            "cleanup_attempted": False,
            "cleanup_succeeded": None,
            "startup_diagnostic": {
                "stage": "runner_imports",
                "exception_class": "ModuleNotFoundError",
                "missing_internal_module": "gateway",
                "source_function": "run",
                "source_line": 1945,
                "workload_started": False,
                "cleanup_attempted": False,
                "cleanup_succeeded": None,
                "tested_commit": sha,
                "github_run_id": "99000123464",
                "github_run_attempt": 1,
            },
        })
        raise RuntimeError("SECONDARY_CLEANUP_MESSAGE_DO_NOT_LEAK")

    def report_failure(_raw, _path):
        raise OSError("SECONDARY_REPORT_MESSAGE_DO_NOT_LEAK")

    monkeypatch.setattr(runner, "run", primary_then_secondary)
    monkeypatch.setattr(runner, "write_report", report_failure)

    assert runner.main() == 1
    report_text = report_path.read_text(encoding="utf-8")
    report = json.loads(report_text)
    assert report["failure_category"] == "ModuleNotFoundError"
    assert report["failure_code"] == "runner_import_failed"
    assert report["failure_stage"] == "runner_imports"
    assert report["startup_diagnostic"]["missing_internal_module"] == "gateway"
    assert report["workload_started"] is False
    assert report["cleanup_attempted"] is False and report["cleanup_succeeded"] is None
    assert report["github_run_id"] == "99000123464"
    markdown = report_path.with_suffix(".md").read_text(encoding="utf-8")
    assert "SECONDARY_CLEANUP_MESSAGE_DO_NOT_LEAK" not in report_text + markdown
    assert "SECONDARY_REPORT_MESSAGE_DO_NOT_LEAK" not in report_text + markdown


def test_steady_window_diagnostic_reports_only_counted_source_overlap(tmp_path):
    manifest = tmp_path / "manifest.jsonl"
    history_start = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)
    window_start = history_start + timedelta(seconds=10)
    observed = window_start + timedelta(seconds=5)
    values_hash = "a" * 64
    rows = [
        {"message_id": "f9ca39f2-524e-42e8-93c3-f8c5a8e10a12", "machine_id": MACHINES[0],
         "source_timestamp": history_start.isoformat(),
         "source_read_at": (history_start + timedelta(seconds=1)).isoformat(),
         "values_sha256": values_hash},
        {"message_id": "8f671cd0-c262-4e1f-8bf9-1b1bd5ec1472", "machine_id": MACHINES[1],
         "source_timestamp": observed.isoformat(),
         "source_read_at": (observed - timedelta(seconds=2)).isoformat(),
         "values_sha256": values_hash},
    ]
    manifest.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    result = _steady_window_diagnostic(manifest, history_start, window_start, observed)

    assert result == {
        "manifest_read_succeeded": True,
        "manifest_row_count": 2,
        "timestamped_source_read_count": 2,
        "source_reads_since_history_enqueue": 2,
        "source_reads_during_steady_window": 1,
        "latest_source_read_age_seconds": 2.0,
    }


def test_api_sigterm_requires_completed_uvicorn_lifespan_for_graceful_acceptance(tmp_path):
    diagnostics = tmp_path / "api-diagnostics.jsonl"
    diagnostics.write_text("{malformed}\n", encoding="utf-8")
    assert not _api_lifespan_shutdown_completed(diagnostics)
    assert not _api_shutdown_was_graceful(-15, False)
    assert _api_shutdown_was_graceful(0, False)

    diagnostics.write_text(
        json.dumps({"event": "database_pool_summary", "pool_size": 3}) + "\n",
        encoding="utf-8")
    assert _api_lifespan_shutdown_completed(diagnostics)
    assert _api_shutdown_was_graceful(-15, True)
    assert not _api_shutdown_was_graceful(-9, True)


def test_cleanup_failure_code_only_preserves_safe_fixed_identifiers():
    assert _safe_cleanup_failure_code("disposable_cleanup_verification_failed") == (
        "disposable_cleanup_verification_failed")
    assert _safe_cleanup_failure_code("disposable_cleanup_failed_IntegrityError") == (
        "disposable_cleanup_failed_IntegrityError")
    assert _safe_cleanup_failure_code("postgresql://private-password@host/db") is None


def test_runner_accepts_flat_shared_preflight_budget_report(tmp_path, monkeypatch):
    path = tmp_path / "budget.json"
    budget = {
        "runtime_role_connection_limit": 4,
        "configured_pool_size": 3,
        "configured_max_overflow": 0,
        "api_process_count": 1,
        "reserved_connection_budget": 1,
        "other_runtime_pool_budget": 0,
        "planned_connection_budget": 4,
        "within_role_limit": True,
    }
    path.write_text(json.dumps(budget), encoding="utf-8")
    monkeypatch.setenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", str(path))
    assert _preflight_budget() == budget


def test_runner_aggregates_only_bounded_allowlisted_database_failure_evidence(tmp_path):
    path = tmp_path / "diagnostics.jsonl"
    path.write_text(
        json.dumps({"event": "database_connection_failure", "sqlstate": "53300",
            "error_category": "postgres_connection_limit", "failure_count": 2,
            "dsn": "postgresql://NEVER_REPORT"}) + "\n"
        + json.dumps({"event": "database_connection_failure", "sqlstate": "secret",
            "error_category": "private", "failure_count": 1}) + "\n"
        + json.dumps({"event": "database_pool_summary", "failure_count": 99}) + "\n",
        encoding="utf-8")
    assert _read_diagnostic_failures(path) == 3
    assert _read_diagnostic_sqlstates(path) == {
        "failure_event_count": 3,
        "sqlstate_counts": {"53300": 2},
        "error_category_counts": {"postgres_connection_limit": 2},
    }


def test_runner_extracts_safe_paho_and_sender_health_summaries(tmp_path):
    log = tmp_path / "gateway.log"
    log.write_text(
        'gateway_mqtt_failure {"exception_class":"MqttPublishFailure",'
        '"paho_return_code":4,"paho_return_symbol":"CONN_REFUSED",'
        '"recoverable":true,"password":"DO_NOT_REPORT"}\n'
        'gateway_mqtt_failure {"exception_class":"MqttPublishFailure",'
        '"paho_return_code":5,"paho_return_symbol":"DO_NOT_REPORT",'
        '"recoverable":true}\n'
        'gateway_metrics {"mqtt_delivery":{"network_loop_alive":true},'
        '"mqtt_scheduler":{"send_calls":8,"acknowledged_messages":4,'
        '"sender_lifecycle":{"healthy":true,"successful_send_calls":2,'
        '"last_exception_class":"MqttPublishFailure"},'
        '"sender_tasks":[{"name":"mqtt-sender","done":false,"cancelled":false}]}}\n',
        encoding="utf-8")
    paho = _gateway_paho_failure_summary(log)
    health = _gateway_sender_health_summary(log)
    assert paho["failure_event_count"] == 2
    assert paho["paho_return_codes"] == [
        {"code": 4, "symbol": "CONN_REFUSED", "count": 1},
        {"code": 5, "symbol": None, "count": 1},
    ]
    assert paho["exception_classes"] == ["MqttPublishFailure"]
    assert health["healthy"] is True
    assert health["send_calls"] == 8
    assert health["successful_send_calls"] == 2
    assert health["network_loop_alive"] is True
    assert health["sender_task_alive"] is True
    assert "DO_NOT_REPORT" not in json.dumps({"paho": paho, "health": health})


def test_api_startup_log_summary_exports_only_safe_failure_classes(tmp_path):
    log = tmp_path / "api.log"
    log.write_text(
        json.dumps({"ok": False, "stage": "postgresql_connection",
            "category": "disposable_database_preflight_failed", "error": "PRIVATE_DSN_VALUE"})
        + "\nTraceback (most recent call last):\n"
        + "  File '/private/worktree/file.py', line 10, in startup\n"
        + "    raise RuntimeError('PRIVATE_DATABASE_DETAIL')\n"
        + "RuntimeError: PRIVATE_DATABASE_DETAIL\n",
        encoding="utf-8")
    result = _startup_log_diagnostic(log)
    assert result == {
        "category": "disposable_database_preflight_failed",
        "stage": "postgresql_connection",
        "exception_class": "RuntimeError",
        "traceback_seen": True,
        "error_line_seen": True,
        "line_count": 5,
        "traceback_frames": [{"function": "startup", "line": 10}],
    }
    assert "PRIVATE" not in json.dumps(result)


def test_runner_rejects_timezone_naive_timestamps():
    assert _parse_time("2026-12-11T12:00:00") is None
    parsed = _parse_time("2026-12-11T12:00:00+03:00")
    assert parsed == datetime(2026, 12, 11, 9, 0, tzinfo=timezone.utc)


def test_mqtt_runner_requires_its_local_tls_fixture_and_container(tmp_path, monkeypatch):
    runner_temp = tmp_path / "runner-temp"
    runner_temp.mkdir()
    ca = runner_temp / "ca.crt"
    ca.write_text("synthetic test CA", encoding="utf-8")
    values = {
        "MQTT_HOST": "localhost", "MQTT_PORT": "18884", "MQTT_TLS_CA": str(ca),
        "MQTT_DATA_DIR": str(runner_temp / "broker-data"),
        "MQTT_USERNAME": "gateway-user", "MQTT_PASSWORD": "gateway-password",
        "ERPSON_MQTT_TEST_CONTAINER": PHASE252_BROKER_CONTAINER,
        "ERPSON_MQTT_GATEWAY_USERNAME": "gateway-user",
        "ERPSON_MQTT_GATEWAY_PASSWORD": "gateway-password",
        "ERPSON_MQTT_CONSUMER_USERNAME": "consumer-user",
        "ERPSON_MQTT_CONSUMER_PASSWORD": "consumer-password",
        "ERPSON_MQTT_OTHER_USERNAME": "other-user",
        "ERPSON_MQTT_OTHER_PASSWORD": "other-password",
        "ERPSON_MQTT_ACK_SECRET": "a" * 40,
        "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED": "true",
        "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR": str(runner_temp / "fault-control"),
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    assert _mqtt_environment(runner_temp)["ERPSON_MQTT_TEST_CONTAINER"] == PHASE252_BROKER_CONTAINER

    monkeypatch.setenv("ERPSON_MQTT_TEST_CONTAINER", "unrelated-container")
    with pytest.raises(RuntimeError, match="mqtt_runner_container_name_invalid"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("ERPSON_MQTT_TEST_CONTAINER", PHASE252_BROKER_CONTAINER)
    monkeypatch.setenv("MQTT_HOST", "mqtt.example.invalid")
    with pytest.raises(RuntimeError, match="mqtt_runner_requires_runner_local_broker"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("MQTT_HOST", "localhost")
    monkeypatch.setenv("MQTT_USERNAME", "other-user")
    with pytest.raises(RuntimeError, match="mqtt_runner_gateway_identity_mismatch"):
        _mqtt_environment(runner_temp)
    monkeypatch.setenv("MQTT_USERNAME", "gateway-user")
    outside_ca = tmp_path / "outside-ca.crt"
    outside_ca.write_text("not runner-local", encoding="utf-8")
    monkeypatch.setenv("MQTT_TLS_CA", str(outside_ca))
    with pytest.raises(RuntimeError, match="mqtt_runner_tls_ca_missing_or_outside_runner_temp"):
        _mqtt_environment(runner_temp)


def test_gateway_database_isolation_requires_supported_transport_and_no_database_credentials(tmp_path):
    config_path = tmp_path / "gateway.json"
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": False}}), encoding="utf-8")
    assert _gateway_database_isolation_proven(config_path, {"APP_ENV": "cloud_test"})
    for key in ("DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "PGPASSWORD"):
        assert not _gateway_database_isolation_proven(config_path, {key: "postgresql://secret"})
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": True}}), encoding="utf-8")
    assert not _gateway_database_isolation_proven(config_path, {})
    config_path.write_text(json.dumps({"transport": "mqtt", "database": {"enabled": False},
        "database_url": "postgresql://secret"}), encoding="utf-8")
    assert not _gateway_database_isolation_proven(config_path, {})


def test_actual_phase252_gateway_config_and_source_keep_database_access_local(tmp_path):
    from phase252_gateway_mqtt_acceptance import _GATEWAY_DATABASE_ENV_KEYS, MACHINES, _gateway_database_isolation_proven

    config_path = _gateway_config(
        tmp_path, tmp_path / "gateway.sqlite3", tmp_path / "live-manifest.jsonl",
        transport="mqtt", endpoint="opc.tcp://127.0.0.1:4840/freeopcua/server/",
        base_url="http://127.0.0.1:8000", mqtt={
            "MQTT_HOST": "127.0.0.1", "MQTT_PORT": "8883",
            "ERPSON_MQTT_GATEWAY_USERNAME": "synthetic-gateway",
            "ERPSON_MQTT_GATEWAY_PASSWORD": "runner-local-test-secret",
            "MQTT_TLS_CA": str(tmp_path / "ca.pem"),
            "ERPSON_MQTT_ACK_SECRET": "a" * 40,
        }, gateway_token="not-used-for-mqtt")
    config = json.loads(config_path.read_text(encoding="utf-8"))
    assert config["transport"] == "mqtt"
    assert config["database"] == {"enabled": False}
    assert len(config["machines"]) == 3
    assert {item["machine_id"] for item in config["machines"]} == set(MACHINES)
    assert _gateway_database_isolation_proven(config_path, {"APP_ENV": "cloud_test"})
    assert not _gateway_database_isolation_proven(config_path, {"PGPASSWORD": "inherited-secret"})
    assert not any(key in config for key in _GATEWAY_DATABASE_ENV_KEYS)
    assert {"MQTT_TLS_CERT", "MQTT_TLS_KEY"}.issubset(_GATEWAY_ENV_KEYS_TO_STRIP)

    forbidden_clients = {"sqlalchemy", "psycopg", "psycopg2", "asyncpg", "supabase"}
    imported = set()
    for source in (ROOT / "gateway").rglob("*.py"):
        tree = ast.parse(source.read_text(encoding="utf-8"), filename=str(source))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".", 1)[0])
    assert "sqlite3" in imported
    assert imported.isdisjoint(forbidden_clients)


def test_sanitized_report_writer_accepts_its_safe_secret_free_boolean(tmp_path):
    path = tmp_path / "mqtt-report.json"
    clean = write_report({
        "schema_version": 2,
        "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt",
        "status": "blocked",
        "passed": False,
        "workload_started": False,
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failed_conditions": ["preflight_blocked"],
    }, path)
    rendered = path.read_text(encoding="utf-8")
    assert clean["secret_free"] is True
    assert "secret_free" in rendered
    assert "preflight_blocked" in rendered
    assert "password" not in rendered.lower()
    assert path.with_suffix(".md").is_file()


def test_failure_diagnostics_are_exactly_allowlisted_and_secret_free(tmp_path):
    path = tmp_path / "mqtt-failure-report.json"
    clean = write_report({
        "schema_version": 2,
        "test": "phase252_gateway_mqtt",
        "profile": "phase252_gateway_mqtt",
        "status": "failed",
        "passed": False,
        "failure_category": "TimeoutError",
        "failure_code": "api_mqtt_readiness_timeout",
        "failure_stage": "api_startup",
        "api_process_alive_at_failure": False,
        "api_process_returncode_at_failure": 2,
        "gateway_process_present_at_failure": True,
        "gateway_process_alive_at_failure": False,
        "gateway_process_returncode_at_failure": 1,
        "gateway_startup_diagnostic": {
            "exception_class": "FileNotFoundError",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 4,
            "traceback_frames": [{"function": "configure_client", "line": 27}],
            "path": "SUPPRESSED_PRIVATE_GATEWAY_PATH",
        },
        "gateway_failure_diagnostic": {
            "exception_class": "PermissionError",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 9,
            "traceback_frames": [{"function": "poll_opcua", "line": 42}],
            "private_message": "SUPPRESSED_PRIVATE_GATEWAY_DETAIL",
        },
        "steady_window_diagnostic": {
            "manifest_read_succeeded": True,
            "manifest_row_count": 12,
            "timestamped_source_read_count": 12,
            "source_reads_since_history_enqueue": 9,
            "source_reads_during_steady_window": 6,
            "latest_source_read_age_seconds": 2.5,
            "private_message_id": "SUPPRESSED_PRIVATE_ID",
        },
        "cleanup_failure_category": "RuntimeError",
        "cleanup_failure_stage": "database_cleanup",
        "cleanup_failure_code": "disposable_cleanup_verification_failed",
        "shutdown_components": {
            "mqtt_gateways": [
                {"exit_code": 0, "graceful": True, "timed_out": False},
                {"exit_code": -15, "graceful": False, "timed_out": True},
            ],
            "http_gateway": {"exit_code": 0, "graceful": True, "timed_out": False},
            "api_exit_code": 0,
            "api_lifespan_shutdown_complete": True,
            "api_graceful": True,
            "simulator_stopped": False,
            "private_details": "SUPPRESSED_PRIVATE_SHUTDOWN_DETAIL",
        },
        "api_startup_diagnostic": {
            "category": "disposable_database_preflight_failed",
            "stage": "postgresql_connection",
            "exception_class": "UndefinedTable",
            "traceback_seen": True,
            "error_line_seen": True,
            "line_count": 7,
            "traceback_frames": [{"function": "startup", "line": 10,
                "path": "/private/worktree/file.py"}],
            "error": "SUPPRESSED_PRIVATE_DATABASE_DETAIL",
        },
        "api_readiness": {
            "health_http_status": None,
            "mqtt_health_http_status": None,
            "mqtt_enabled": None,
            "mqtt_connected": None,
            "worker_count": None,
            "workers_alive": None,
            "network_loop_alive": None,
            "shared_api_mqtt_engine": None,
            "runtime_sessions_available": None,
            "connect_reason_code": None,
            "subscribe_reason_codes": [],
            "last_exception_class": "ProcessExitWithPrivateData",
        },
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
        "failed_conditions": ["workload_or_evidence_incomplete"],
    }, path)
    rendered = path.read_text(encoding="utf-8")
    assert clean["failure_code"] == "api_mqtt_readiness_timeout"
    assert clean["failure_stage"] == "api_startup"
    assert clean["api_process_returncode_at_failure"] == 2
    assert clean["gateway_process_present_at_failure"] is True
    assert clean["gateway_process_alive_at_failure"] is False
    assert clean["gateway_process_returncode_at_failure"] == 1
    assert clean["gateway_failure_diagnostic"] == {
        "category": None, "stage": None, "exception_class": "PermissionError",
        "traceback_seen": True, "error_line_seen": True, "line_count": 9,
        "traceback_frames": [{"function": "poll_opcua", "line": 42}],
    }
    assert clean["steady_window_diagnostic"] == {
        "manifest_read_succeeded": True,
        "manifest_row_count": 12,
        "timestamped_source_read_count": 12,
        "source_reads_since_history_enqueue": 9,
        "source_reads_during_steady_window": 6,
        "latest_source_read_age_seconds": 2.5,
    }
    assert clean["cleanup_failure_category"] == "RuntimeError"
    assert clean["cleanup_failure_stage"] == "database_cleanup"
    assert clean["cleanup_failure_code"] == "disposable_cleanup_verification_failed"
    assert clean["shutdown_components"] == {
        "mqtt_gateways": [
            {"exit_code": 0, "graceful": True, "timed_out": False},
            {"exit_code": -15, "graceful": False, "timed_out": True},
        ],
        "http_gateway": {"exit_code": 0, "graceful": True, "timed_out": False},
        "api_exit_code": 0,
        "api_lifespan_shutdown_complete": True,
        "api_graceful": True,
        "simulator_stopped": False,
    }
    assert clean["gateway_startup_diagnostic"] == {
        "category": None, "stage": None, "exception_class": "FileNotFoundError",
        "traceback_seen": True, "error_line_seen": True, "line_count": 4,
        "traceback_frames": [{"function": "configure_client", "line": 27}],
    }
    assert clean["api_startup_diagnostic"] == {
        "category": "disposable_database_preflight_failed",
        "stage": "postgresql_connection",
        "exception_class": "UndefinedTable",
        "traceback_seen": True,
        "error_line_seen": True,
        "line_count": 7,
        "traceback_frames": [{"function": "startup", "line": 10}],
    }
    assert clean["api_readiness"]["last_exception_class"] is None
    assert "SUPPRESSED_PRIVATE_DATABASE_DETAIL" not in rendered
    assert "SUPPRESSED_PRIVATE_GATEWAY_PATH" not in rendered
    assert "SUPPRESSED_PRIVATE_GATEWAY_DETAIL" not in rendered
    assert "SUPPRESSED_PRIVATE_ID" not in rendered
    assert "SUPPRESSED_PRIVATE_SHUTDOWN_DETAIL" not in rendered
    assert "ProcessExitWithPrivateData" not in rendered

    blocked = write_report({
        "status": "failed", "passed": False,
        "failure_code": "postgresql://user:private-password@host/db",
        "failure_stage": "api_startup_private-value",
        "api_startup_diagnostic": {"category": "private-password", "stage": "private-path"},
        "gateway_process_present_at_failure": {"private": "value"},
        "gateway_process_alive_at_failure": "true",
        "steady_window_diagnostic": {"manifest_row_count": "private-count"},
        "cleanup_failure_category": ["private-class"],
        "cleanup_failure_stage": "private-stage",
        "cleanup_failure_code": "postgresql://private-password@host/db",
        "shutdown_components": {
            "mqtt_gateways": [{"exit_code": "private", "graceful": "yes", "timed_out": []}],
            "http_gateway": "private", "api_exit_code": 9999, "simulator_stopped": "yes",
        },
        "api_readiness": {"health_http_status": 9001, "subscribe_reason_codes": [0, "private"]},
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-failure-report-untrusted.json")
    assert blocked["failure_code"] is None
    assert blocked["failure_stage"] is None
    assert blocked["api_startup_diagnostic"] == {
        "category": None, "stage": None, "exception_class": None,
        "traceback_seen": None, "error_line_seen": None, "line_count": None,
        "traceback_frames": [],
    }
    assert blocked["gateway_startup_diagnostic"] is None
    assert blocked["gateway_failure_diagnostic"] is None
    assert blocked["gateway_process_present_at_failure"] is None
    assert blocked["gateway_process_alive_at_failure"] is None
    assert blocked["gateway_process_returncode_at_failure"] is None
    assert blocked["steady_window_diagnostic"]["manifest_row_count"] is None
    assert blocked["cleanup_failure_category"] is None
    assert blocked["cleanup_failure_stage"] is None
    assert blocked["cleanup_failure_code"] is None
    assert blocked["shutdown_components"] == {
        "mqtt_gateways": [
            {"exit_code": None, "graceful": None, "timed_out": None}],
        "http_gateway": None,
        "api_exit_code": None,
        "api_lifespan_shutdown_complete": None,
        "api_graceful": None,
        "simulator_stopped": None,
    }
    assert blocked["api_readiness"]["health_http_status"] is None
    assert blocked["api_readiness"]["subscribe_reason_codes"] == [0]

    gateway = write_report({
        "status": "failed", "passed": False,
        "failure_code": "gateway_exited_during_startup",
        "failure_stage": "mqtt_gateway_startup",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-gateway-startup-report.json")
    assert gateway["failure_code"] == "gateway_exited_during_startup"
    assert gateway["failure_stage"] == "mqtt_gateway_startup"

    overlap = write_report({
        "status": "failed", "passed": False,
        "failure_code": "mqtt_live_sampling_did_not_overlap_history",
        "failure_stage": "historical_backlog_drain",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-live-overlap-report.json")
    assert overlap["failure_code"] == "mqtt_live_sampling_did_not_overlap_history"
    assert overlap["failure_stage"] == "historical_backlog_drain"

    cleanup = write_report({
        "status": "failed", "passed": False,
        "cleanup_failure_category": "RuntimeError",
        "cleanup_failure_code": "disposable_cleanup_failed_ForeignKeyViolation",
        "secret_free": True,
        "real_supabase_validation_status": "unverified_pending_owner_run",
    }, tmp_path / "mqtt-cleanup-failure-report.json")
    assert cleanup["cleanup_failure_code"] == "disposable_cleanup_failed_ForeignKeyViolation"
