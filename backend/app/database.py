"""Database engine factory with explicit bounded PostgreSQL pooling."""
from __future__ import annotations
import os
from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from . import database_diagnostics as db_diagnostics
from .runtime_connection_registry import (
    application_name_matches, observe_postgres_identity, record_pool_connection,
    verified_server_backend_pid,
    validated_api_application_name, validated_opcua_application_name)

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./industrial_erp.db")
_is_sqlite = DATABASE_URL.startswith("sqlite")
_connect_args = {"check_same_thread": False} if _is_sqlite else {}


def _bounded_int(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{name} must be an integer in [{minimum}, {maximum}]") from exc
    if not minimum <= value <= maximum:
        raise RuntimeError(f"{name} must be an integer in [{minimum}, {maximum}]")
    return value


def _bounded_float(name: str, default: float, minimum: float, maximum: float) -> float:
    raw = os.getenv(name, str(default))
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{name} must be numeric in [{minimum}, {maximum}]") from exc
    if not minimum <= value <= maximum:
        raise RuntimeError(f"{name} must be numeric in [{minimum}, {maximum}]")
    return value


if _is_sqlite:
    # Keep SQLite's existing dialect-specific pool behavior and connection arguments.
    POOL_SIZE = 5
    MAX_OVERFLOW = 10
    POOL_TIMEOUT_SECONDS = 30.0
    CONNECT_TIMEOUT_SECONDS = 0
    engine = create_engine(DATABASE_URL, connect_args=_connect_args, pool_pre_ping=True, pool_recycle=1800)
else:
    # These match SQLAlchemy QueuePool's established defaults; they are explicit and finite,
    # not a connection-limit increase or an unlimited pool. Operators may tune within bounds.
    production = os.getenv("APP_ENV", "").lower() == "production"
    POOL_SIZE = _bounded_int("ERPSON_DB_POOL_SIZE", 3 if production else 5, 1, 64)
    MAX_OVERFLOW = _bounded_int("ERPSON_DB_MAX_OVERFLOW", 0 if production else 10, 0, 64)
    POOL_TIMEOUT_SECONDS = _bounded_float("ERPSON_DB_POOL_TIMEOUT_SECONDS", 2.0 if production else 30.0, 0.1, 120.0)
    CONNECT_TIMEOUT_SECONDS = _bounded_int("ERPSON_DB_CONNECT_TIMEOUT_SECONDS", 3 if production else 10, 1, 60)
    _connect_args["connect_timeout"] = CONNECT_TIMEOUT_SECONDS
    # Stable, per-run labels let read-only preflight distinguish a live API pool slot
    # from independent clients and retained sessions without exposing connection data.
    _application_name = os.getenv("ERPSON_DB_APPLICATION_NAME", "").strip()
    if _application_name:
        if (_application_name != "erp-son-cloud-preflight"
                and not (validated_api_application_name(_application_name)
                    or validated_opcua_application_name(_application_name))):
            raise RuntimeError("ERPSON_DB_APPLICATION_NAME is outside the fixed safe label format")
        _connect_args["application_name"] = _application_name
    engine = create_engine(DATABASE_URL, connect_args=_connect_args,
        pool_size=POOL_SIZE, max_overflow=MAX_OVERFLOW, pool_timeout=POOL_TIMEOUT_SECONDS,
        pool_use_lifo=production, pool_pre_ping=True, pool_recycle=1800, pool_reset_on_return="rollback",
        hide_parameters=os.getenv("APP_ENV", "").lower() == "production")


def instrument_pool(target_engine, *, pool_size: int, max_overflow: int,
                    pool_timeout: float, connect_timeout: int) -> None:
    """Attach safe pool lifecycle metrics once; safe to call for disposable test engines."""
    marker = "_erp_son_diagnostics_installed"
    if getattr(target_engine, marker, False):
        return
    setattr(target_engine, marker, True)

    def do_connect(dialect, connection_record, cargs, cparams):
        db_diagnostics.pool_event("do_connect", connection_record, pool_size=pool_size,
            max_overflow=max_overflow, pool_timeout=pool_timeout, connect_timeout=connect_timeout)
        return None

    def on_handle_error(exception_context):
        # A DBAPI connect failure has no SQLAlchemy Connection wrapper; pre-ping failures
        # are separately attributable even though a wrapper exists. Never relabel ordinary
        # statement errors as pool connection failures.
        if (db_diagnostics.current_stage() == "auth_pool_checkout"
                or getattr(exception_context, "engine_connection", None) is None
                or getattr(exception_context, "is_pre_ping", False)):
            db_diagnostics.pool_event("connect_error", None, exception_context.original_exception,
                pool_size=pool_size, max_overflow=max_overflow, pool_timeout=pool_timeout,
                connect_timeout=connect_timeout)

    def on_connect(dbapi_connection, connection_record):
        process_label = db_diagnostics.process_label()
        if getattr(target_engine.dialect, "name", "") == "postgresql" and process_label in {"cloud_api", "opcua_e2e"}:
            identity = observe_postgres_identity(dbapi_connection)
            protocol_pid = identity["protocol_pid"]
            server_pid = identity["server_pid"]
            actual_name = identity["application_name"]
            expected_name = (os.getenv("ERPSON_DB_API_APPLICATION_NAME", "") if process_label == "cloud_api"
                else os.getenv("ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME", ""))
            app_matches = application_name_matches(actual_name, expected_name)
            protocol_matches = protocol_pid is not None and protocol_pid == server_pid
            db_diagnostics.record_connection_identity(
                protocol_pid_matches_server=protocol_matches,
                application_name_matches=app_matches,
                supavisor_application_name=(isinstance(actual_name, str)
                    and actual_name == f"Supavisor - {expected_name}"))
            verified_pid = verified_server_backend_pid(identity, expected_name)
            if verified_pid is not None:
                connection_record.info["_erp_server_backend_pid"] = verified_pid
                record_pool_connection("open", verified_pid, process_label)
        db_diagnostics.pool_event("connect", connection_record, pool_size=pool_size,
            max_overflow=max_overflow, pool_timeout=pool_timeout, connect_timeout=connect_timeout)

    def on_checkout(dbapi_connection, connection_record, connection_proxy):
        db_diagnostics.pool_event("checkout", connection_record, pool_size=pool_size,
            max_overflow=max_overflow, pool_timeout=pool_timeout, connect_timeout=connect_timeout)

    def on_checkin(dbapi_connection, connection_record):
        db_diagnostics.pool_event("checkin", connection_record, pool_size=pool_size,
            max_overflow=max_overflow, pool_timeout=pool_timeout, connect_timeout=connect_timeout)

    def on_invalidate(dbapi_connection, connection_record, exception):
        db_diagnostics.pool_event("invalidate", connection_record, exception,
            pool_size=pool_size, max_overflow=max_overflow, pool_timeout=pool_timeout,
            connect_timeout=connect_timeout)

    def on_close(dbapi_connection, connection_record):
        backend_pid = connection_record.info.pop("_erp_server_backend_pid", None)
        if backend_pid is not None:
            record_pool_connection("close", backend_pid, db_diagnostics.process_label())
        db_diagnostics.pool_event("close", connection_record, pool_size=pool_size,
            max_overflow=max_overflow, pool_timeout=pool_timeout, connect_timeout=connect_timeout)

    event.listen(target_engine, "do_connect", do_connect)
    event.listen(target_engine, "handle_error", on_handle_error)
    event.listen(target_engine, "connect", on_connect)
    event.listen(target_engine, "checkout", on_checkout)
    event.listen(target_engine, "checkin", on_checkin)
    event.listen(target_engine, "invalidate", on_invalidate)
    event.listen(target_engine, "close", on_close)


instrument_pool(engine, pool_size=POOL_SIZE, max_overflow=MAX_OVERFLOW,
    pool_timeout=POOL_TIMEOUT_SECONDS, connect_timeout=CONNECT_TIMEOUT_SECONDS)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

class Base(DeclarativeBase):
    pass
