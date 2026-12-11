"""Read-only startup checks for the secret-free Phase 2.5.2 disposable PostgreSQL profile.

This path is deliberately separate from the protected Supabase preflight. It accepts only a
loopback PostgreSQL 17 test service, a dynamically named phase232 test role/schema, and the
existing 3+0+1 connection budget. Diagnostics contain numeric budget evidence only.
"""
from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from sqlalchemy.engine import make_url

ROOT = Path(__file__).resolve().parents[2]
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
_LOCAL_DATABASES = {"erp_phase231", "erp_phase252_focused"}
_ROLE_SCHEMA_RE = re.compile(r"phase232_[0-9a-f]{12}\Z")


def _configuration() -> tuple[Any, str, str] | None:
    """Return the runtime URL and fixture identifiers only for an explicit local test run."""
    if (os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"
            or os.getenv("ERPSON_PG_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"
            or os.getenv("APP_ENV", "").lower() != "cloud_test"):
        return None
    role = os.getenv("ERPSON_PHASE252_TEST_ROLE", "")
    schema = os.getenv("ERPSON_PHASE252_TEST_SCHEMA", "")
    if not _ROLE_SCHEMA_RE.fullmatch(role) or not _ROLE_SCHEMA_RE.fullmatch(schema) or role != schema:
        return None
    try:
        runtime_url = make_url(os.getenv("DATABASE_URL", ""))
    except Exception:
        return None
    query = dict(runtime_url.query)
    if (not runtime_url.drivername.startswith("postgresql")
            or runtime_url.host not in _LOCAL_HOSTS
            or runtime_url.database not in _LOCAL_DATABASES
            or runtime_url.username != role
            or query.get("sslmode") != "disable"
            or query.get("options") != f"-csearch_path={schema}"):
        return None
    return runtime_url, role, schema


def disposable_pg_environment_is_valid() -> bool:
    """Pure, fail-closed mode check used before the E2E runner selects local cleanup."""
    return _configuration() is not None


def _write_budget(target_value: str, runner_temp_value: str, budget: dict[str, Any]) -> None:
    target = Path(target_value).resolve()
    root = Path(runner_temp_value).resolve()
    if target == root or not target.is_relative_to(root):
        raise ValueError("budget_report_outside_runner_temp")
    from backend.scripts.cloud_preflight import write_connection_budget_report
    write_connection_budget_report(budget)


def write_disposable_budget_from_admin(*, runtime_url: str, admin_url: str,
        role: str, schema: str, report_path: str, runner_temp: str) -> dict[str, Any]:
    """Verify the test fixture through its disposable admin URL and write aggregate budget evidence."""
    if (os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"
            or os.getenv("ERPSON_PG_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"
            or not _ROLE_SCHEMA_RE.fullmatch(role) or role != schema):
        raise RuntimeError("disposable_database_profile_invalid")
    try:
        db_url = make_url(runtime_url)
        admin = make_url(admin_url)
    except Exception as exc:
        raise RuntimeError("disposable_database_url_invalid") from None
    db_query = dict(db_url.query)
    if (not db_url.drivername.startswith("postgresql")
            or db_url.host not in _LOCAL_HOSTS
            or db_url.database not in _LOCAL_DATABASES
            or db_url.username != role
            or db_query.get("sslmode") != "disable"
            or db_query.get("options") != f"-csearch_path={schema}"
            or not admin.drivername.startswith("postgresql")
            or admin.host != db_url.host or admin.port != db_url.port
            or admin.database != db_url.database or admin.username != "postgres"):
        raise RuntimeError("disposable_database_scope_mismatch") from None
    if not Path(runner_temp).is_dir():
        raise RuntimeError("runner_temp_unavailable")

    from sqlalchemy import create_engine, text
    engine = create_engine(admin, connect_args={"connect_timeout": 5},
        pool_size=1, max_overflow=0, pool_timeout=5, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            version_num, role_exists, limit, superuser, bypass, create_db, create_role, replication, inherit, schema_exists, external_sessions = conn.execute(text("""
                SELECT current_setting('server_version_num')::integer,
                       r.rolname IS NOT NULL, r.rolconnlimit, r.rolsuper, r.rolbypassrls,
                       r.rolcreatedb, r.rolcreaterole, r.rolreplication, r.rolinherit,
                       EXISTS (SELECT 1 FROM information_schema.schemata s WHERE s.schema_name=:schema),
                       (SELECT count(*) FROM pg_stat_activity a WHERE a.usename=:role)
                FROM (SELECT 1) seed
                LEFT JOIN pg_roles r ON r.rolname=:role
            """), {"role": role, "schema": schema}).one()
            if (version_num // 10000 != 17 or not role_exists or limit != 4
                    or any((superuser, bypass, create_db, create_role, replication, inherit))
                    or not schema_exists or external_sessions != 0):
                raise RuntimeError("disposable_database_runtime_scope_invalid")
    except RuntimeError:
        raise
    except Exception:
        raise RuntimeError("disposable_database_preflight_failed") from None
    finally:
        engine.dispose()

    budget = {
        "runtime_role_connection_limit": 4,
        "configured_pool_size": 3,
        "configured_max_overflow": 0,
        "api_process_count": 1,
        "reserved_connection_budget": 1,
        "other_runtime_pool_budget": 0,
        "planned_connection_budget": 4,
        "within_role_limit": True,
        "observed_external_runtime_sessions": 0,
        "postgresql_major_version": 17,
        "write_performed": False,
    }
    _write_budget(report_path, runner_temp, budget)
    return budget


def main(*, dispose_engine: bool = True, preserve_api_identity: bool = False) -> int:
    """Read-only preflight for the explicitly isolated local Phase 2.5.2 test database."""
    if _configuration() is None:
        print(json.dumps({"ok": False, "stage": "configuration",
            "category": "disposable_profile_invalid",
            "error": "The disposable PostgreSQL test profile is not valid; no protected database was accessed."}),
            file=sys.stderr)
        return 2
    if (os.getenv("ERPSON_DB_PROCESS_LABEL") != "cloud_api"
            or os.getenv("ERPSON_DB_POOL_SIZE") != "3"
            or os.getenv("ERPSON_DB_MAX_OVERFLOW") != "0"
            or os.getenv("ERPSON_DB_API_PROCESS_COUNT") != "1"
            or os.getenv("ERPSON_DB_RESERVED_CONNECTIONS") != "1"
            or os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET") != "0"):
        print(json.dumps({"ok": False, "stage": "connection_budget_preflight",
            "category": "connection_budget_invalid",
            "error": "The disposable runtime must retain the existing API 3+0 pool and one reserved connection."}),
            file=sys.stderr)
        return 2

    from sqlalchemy import text
    from backend.app import models as _models  # noqa: F401 - register application tables
    from backend.app.database import Base, engine, POOL_SIZE, MAX_OVERFLOW
    runtime_url, role, schema = _configuration()
    try:
        with engine.connect() as conn:
            version_num, current_user, limit, superuser, bypass, create_db, create_role, replication, inherit, current_schema, external_sessions = conn.execute(text("""
                SELECT current_setting('server_version_num')::integer, current_user,
                       r.rolconnlimit, r.rolsuper, r.rolbypassrls, r.rolcreatedb,
                       r.rolcreaterole, r.rolreplication, r.rolinherit, current_schema(),
                       (SELECT count(*) FROM pg_stat_activity a
                        WHERE a.usename=current_user AND a.pid<>pg_backend_pid())
                FROM pg_roles r WHERE r.rolname=current_user
            """)).one()
            present = set(conn.execute(text("""
                SELECT tablename FROM pg_catalog.pg_tables
                WHERE schemaname=:schema AND tablename=ANY(:tables)
            """), {"schema": schema, "tables": list(Base.metadata.tables)}).scalars())
            expected_tables = set(Base.metadata.tables)
            if (version_num // 10000 != 17 or current_user != role or current_schema != schema
                    or limit != 4 or any((superuser, bypass, create_db, create_role, replication, inherit))
                    or external_sessions != 0 or POOL_SIZE != 3 or MAX_OVERFLOW != 0
                    or present != expected_tables):
                raise RuntimeError("disposable_database_runtime_scope_invalid")
    except Exception:
        print(json.dumps({"ok": False, "stage": "postgresql_connection",
            "category": "disposable_database_preflight_failed",
            "error": "The disposable PostgreSQL runtime scope check failed; database details were suppressed."}),
            file=sys.stderr)
        return 2

    budget = {
        "runtime_role_connection_limit": int(limit),
        "configured_pool_size": int(POOL_SIZE),
        "configured_max_overflow": int(MAX_OVERFLOW),
        "api_process_count": 1,
        "reserved_connection_budget": 1,
        "other_runtime_pool_budget": 0,
        "planned_connection_budget": int(POOL_SIZE) + 1,
        "within_role_limit": int(limit) >= int(POOL_SIZE) + 1,
        "observed_external_runtime_sessions": int(external_sessions),
        "postgresql_major_version": 17,
        "write_performed": False,
        "preflight_connection_reused": not dispose_engine,
        "preflight_connection_checkouts": 1,
    }
    if budget["within_role_limit"] is not True:
        print(json.dumps({"ok": False, "stage": "connection_budget_preflight",
            "category": "connection_budget_exceeded",
            "error": "The disposable runtime connection budget exceeds its actual role limit."}),
            file=sys.stderr)
        return 2
    try:
        _write_budget(os.getenv("ERPSON_CLOUD_CONNECTION_BUDGET_REPORT", ""),
            os.getenv("RUNNER_TEMP", ""), budget)
    except Exception:
        print(json.dumps({"ok": False, "stage": "connection_budget_preflight",
            "category": "budget_report_write_failed",
            "error": "A sanitized numeric connection budget report could not be written."}),
            file=sys.stderr)
        return 2
    return 0
