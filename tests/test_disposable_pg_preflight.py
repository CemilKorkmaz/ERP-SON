from __future__ import annotations

import json
import sys
import types
from pathlib import Path

from sqlalchemy.engine import URL

from backend.scripts import disposable_pg_preflight as preflight


ROLE = "phase232_012345abcdef"
DATABASE = "erp_phase252_focused"


def _runtime_url(*, host: str = "localhost", database: str = DATABASE,
                 username: str = ROLE, schema: str = ROLE,
                 sslmode: str = "disable") -> str:
    return URL.create(
        "postgresql+psycopg", username=username, password="fixture-password",
        host=host, port=5432, database=database,
        query={"sslmode": sslmode, "options": f"-csearch_path={schema}"},
    ).render_as_string(hide_password=False)


def _set_valid_environment(monkeypatch) -> None:
    for key, value in {
        "ERPSON_DISPOSABLE_PG_E2E": "1",
        "ERPSON_PG_TEST_ENABLE": "1",
        "ERPSON_CI_ROLE_SETUP_E2E": "1",
        "APP_ENV": "cloud_test",
        "ERPSON_PHASE252_TEST_ROLE": ROLE,
        "ERPSON_PHASE252_TEST_SCHEMA": ROLE,
        "DATABASE_URL": _runtime_url(),
    }.items():
        monkeypatch.setenv(key, value)


def test_disposable_profile_requires_loopback_pg17_fixture_and_scoped_role(monkeypatch):
    _set_valid_environment(monkeypatch)
    assert preflight.disposable_pg_environment_is_valid()

    for key, value in (
        ("ERPSON_DISPOSABLE_PG_E2E", "0"),
        ("ERPSON_PG_TEST_ENABLE", "0"),
        ("ERPSON_CI_ROLE_SETUP_E2E", "0"),
        ("APP_ENV", "production"),
        ("ERPSON_PHASE252_TEST_SCHEMA", "phase232_ffffffffffff"),
        ("ERPSON_PHASE252_TEST_ROLE", "invalid-role"),
        ("DATABASE_URL", _runtime_url(host="db.example.invalid")),
        ("DATABASE_URL", _runtime_url(database="postgres")),
        ("DATABASE_URL", _runtime_url(username="postgres")),
        ("DATABASE_URL", _runtime_url(sslmode="require")),
        ("DATABASE_URL", _runtime_url(schema="public")),
    ):
        _set_valid_environment(monkeypatch)
        monkeypatch.setenv(key, value)
        assert not preflight.disposable_pg_environment_is_valid(), key


def test_cloud_api_launcher_keeps_disposable_and_protected_preflights_separate(monkeypatch):
    from backend.scripts import cloud_api_preflight as launcher

    calls: list[str] = []
    def fake_module(name: str) -> types.ModuleType:
        module = types.ModuleType(name)
        def run_preflight(**kwargs):
            calls.append(name)
            assert kwargs == {"dispose_engine": False, "preserve_api_identity": True}
            return 0
        module.main = run_preflight
        return module

    monkeypatch.setitem(sys.modules, "backend.scripts.disposable_pg_preflight",
        fake_module("backend.scripts.disposable_pg_preflight"))
    monkeypatch.setitem(sys.modules, "backend.scripts.cloud_preflight",
        fake_module("backend.scripts.cloud_preflight"))
    fake_uvicorn = types.ModuleType("uvicorn")
    fake_uvicorn.run = lambda *_args, **_kwargs: None
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    monkeypatch.setenv("ERPSON_CLOUD_STARTUP_PREFLIGHT", "1")
    monkeypatch.setenv("ERPSON_API_HOST", "localhost")
    monkeypatch.setenv("ERPSON_API_PORT", "8123")

    monkeypatch.setenv("ERPSON_DISPOSABLE_PG_E2E", "1")
    assert launcher.main() == 0
    assert calls[-1] == "backend.scripts.disposable_pg_preflight"

    monkeypatch.delenv("ERPSON_DISPOSABLE_PG_E2E", raising=False)
    assert launcher.main() == 0
    assert calls[-1] == "backend.scripts.cloud_preflight"
    assert calls == ["backend.scripts.disposable_pg_preflight", "backend.scripts.cloud_preflight"]


def test_disposable_budget_writer_emits_only_fixed_numeric_evidence(tmp_path, monkeypatch):
    _set_valid_environment(monkeypatch)
    runner_temp = tmp_path / "runner-temp"
    runner_temp.mkdir()
    report_path = runner_temp / "connection-budget.json"
    monkeypatch.setenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", str(report_path))

    class _Result:
        def one(self):
            return (170005, True, 4, False, False, False, False, False, False, True, 0)

    class _Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, *_args, **_kwargs):
            return _Result()

    class _Engine:
        disposed = False

        def connect(self):
            return _Connection()

        def dispose(self):
            self.disposed = True

    fake_engine = _Engine()
    monkeypatch.setattr("sqlalchemy.create_engine", lambda *_args, **_kwargs: fake_engine)
    admin_url = URL.create("postgresql+psycopg", username="postgres",
        password="local-postgres-password", host="localhost", port=5432,
        database=DATABASE).render_as_string(hide_password=False)
    budget = preflight.write_disposable_budget_from_admin(
        runtime_url=_runtime_url(), admin_url=admin_url, role=ROLE, schema=ROLE,
        report_path=str(report_path), runner_temp=str(runner_temp))

    assert budget["postgresql_major_version"] == 17
    assert budget["runtime_role_connection_limit"] == 4
    assert budget["planned_connection_budget"] == 4
    assert budget["within_role_limit"] is True
    assert budget["observed_external_runtime_sessions"] == 0
    assert fake_engine.disposed is True
    rendered = report_path.read_text(encoding="utf-8")
    assert "connection_budget" not in json.loads(rendered)
    assert "local-postgres-password" not in rendered
    assert "fixture-password" not in rendered


def test_disposable_preflight_rejects_invalid_pool_budget_before_database_access(monkeypatch, capsys):
    _set_valid_environment(monkeypatch)
    monkeypatch.setenv("ERPSON_DB_PROCESS_LABEL", "cloud_api")
    monkeypatch.setenv("ERPSON_DB_POOL_SIZE", "4")
    monkeypatch.setenv("ERPSON_DB_MAX_OVERFLOW", "0")
    monkeypatch.setenv("ERPSON_DB_API_PROCESS_COUNT", "1")
    monkeypatch.setenv("ERPSON_DB_RESERVED_CONNECTIONS", "1")
    monkeypatch.setenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "0")

    assert preflight.main() == 2
    output = capsys.readouterr().err
    assert "connection_budget_invalid" in output
    assert "fixture-password" not in output
    assert "local-postgres-password" not in output
