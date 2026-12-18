"""Bounded, allowlisted SQLAlchemy connection-pool diagnostics.

No SQL, connection URL, headers, payloads, credentials, or exception messages are
written. The optional JSONL sink is intended for an isolated CI runner artifact.
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
from contextlib import contextmanager
from contextvars import ContextVar
import json
import math
import os
from pathlib import Path
import re
import stat
import threading
import time
from typing import Any

MAX_DIAGNOSTIC_FILE_BYTES = 256 * 1024
MAX_DIAGNOSTIC_EVENTS = 1024
MAX_METRIC_SAMPLES = 4096

SAFE_STAGES = {
    "gateway_authorization", "auth_pool_checkout", "auth_connection_open", "auth_pre_ping", "auth_query",
    "auth_transaction_rollback", "auth_connection_return", "pool_connect", "pool_checkout",
    "pool_checkin", "pool_invalidate", "scope_validation", "machine_lookup", "receipt_lookup",
    "advisory_lock", "snapshot_lock", "telemetry_insert", "receipt_insert", "snapshot_upsert",
    "transaction_commit", "batch_persistence", "post_commit_fanout",
}
SAFE_EXCEPTION_CLASSES = {
    "OperationalError", "InterfaceError", "DatabaseError", "IntegrityError", "ProgrammingError",
    "PoolTimeout", "TimeoutError", "ConnectionError", "ConnectionResetError", "ConnectionAbortedError",
    "ConnectionRefusedError", "BrokenPipeError", "OSError", "SSLError", "EOFError",
    "SerializationFailure", "DeadlockDetected", "LockNotAvailable", "TooManyConnections", "Other",
}
SAFE_SUBTYPES = {
    "connection_refused", "connection_timeout", "connection_reset", "connection_aborted",
    "server_closed_connection", "dns_resolution_failure", "tls_certificate_failure",
    "tls_handshake_failure", "tls_transport_failure", "pool_checkout_timeout",
    "postgres_connection_limit", "postgres_authentication_rejected", "postgres_connection_sqlstate",
    "stale_connection_detected", "stale_connection_recovered",
    "connection_error_unclassified", "database_operational_error", "database_interface_error",
    "other_database_error",
}
SAFE_SQLSTATE = re.compile(r"^[0-9A-Z]{5}$")
SAFE_PROCESS_LABELS = {"cloud_api", "cloud_preflight", "phase231_benchmark", "opcua_e2e",
    "phase242_soak_api", "other"}

_stage_context: ContextVar[str | None] = ContextVar("erp_db_diagnostic_stage", default=None)
_lock = threading.RLock()
_counters: Counter[str] = Counter()
_metric_samples: dict[str, deque[float]] = defaultdict(lambda: deque(maxlen=MAX_METRIC_SAMPLES))
_failure_counts: Counter[tuple[str, str, str, str, str, bool]] = Counter()
_authorization_outcomes: Counter[str] = Counter()
_active_checked_out = 0
_peak_checked_out = 0
_peak_overflow = 0
_event_count = 0
_dropped_events = 0


def _number(value: Any) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
        return None
    return value


def _metric_summary(values) -> dict[str, float | int]:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
    def percentile(p):
        return round(ordered[min(len(ordered) - 1, int((len(ordered) - 1) * p))], 3)
    return {"count": len(ordered), "p50": percentile(.50), "p95": percentile(.95),
        "p99": percentile(.99), "max": round(ordered[-1], 3)}


def _safe_class(exc: BaseException | None) -> str:
    if exc is None:
        return "Other"
    name = type(exc).__name__
    return name if name in SAFE_EXCEPTION_CLASSES else "Other"


def _driver_exception(exc: BaseException | None) -> BaseException | None:
    current = exc
    seen = set()
    for _ in range(6):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        original = getattr(current, "orig", None)
        if isinstance(original, BaseException):
            current = original
            continue
        cause = current.__cause__ or current.__context__
        if isinstance(cause, BaseException):
            current = cause
            continue
        break
    return current


def safe_sqlstate(exc: BaseException | None) -> str | None:
    current = exc
    seen = set()
    for _ in range(6):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        # libpq can surface a connection-startup FATAL as OperationalError without
        # attaching its structured SQLSTATE. Inspect only in-process and normalize
        # the known PostgreSQL role-limit message to its fixed code; never serialize text.
        try:
            if "too many connections for role" in str(current).lower():
                return "53300"
        except Exception:
            pass
        original = getattr(current, "orig", None)
        for candidate in (current, original, getattr(original, "diag", None)):
            if candidate is None:
                continue
            value = getattr(candidate, "sqlstate", None) or getattr(candidate, "pgcode", None)
            if isinstance(value, str) and SAFE_SQLSTATE.fullmatch(value.upper()):
                return value.upper()
        current = original if isinstance(original, BaseException) else current.__cause__ or current.__context__
    return None


def failure_subtype(exc: BaseException | None, sqlstate: str | None = None) -> str:
    if sqlstate == "53300":
        return "postgres_connection_limit"
    if sqlstate == "28P01":
        return "postgres_authentication_rejected"
    name = type(exc).__name__ if exc is not None else "Other"
    if name in {"TimeoutError", "PoolTimeout"} and "sqlalchemy" in type(exc).__module__.lower():
        return "pool_checkout_timeout"
    # Text is inspected only in-process to map to a fixed enum; it is never serialized.
    try:
        message = str(exc).lower() if exc is not None else ""
    except Exception:
        message = ""
    rules = (
        (("connection refused", "actively refused", "0x0000274d/10061"), "connection_refused"),
        (("connection timed out", "connection timeout", "timeout expired", "operation timed out"), "connection_timeout"),
        (("connection reset", "reset by peer"), "connection_reset"),
        (("connection aborted", "socket is not connected", "0x00002749/10057"), "connection_aborted"),
        (("connection already closed", "connection is closed", "closed connection", "connection not open"), "stale_connection_detected"),
        (("server closed the connection", "server terminated abnormally", "connection was closed"), "server_closed_connection"),
        (("could not translate host", "name or service not known", "temporary failure in name resolution"), "dns_resolution_failure"),
        (("certificate verify failed", "certificate has expired", "unknown ca"), "tls_certificate_failure"),
        (("tls handshake", "ssl handshake"), "tls_handshake_failure"),
        (("ssl syscall", "tls connection", "ssl error"), "tls_transport_failure"),
    )
    for markers, subtype in rules:
        if any(marker in message for marker in markers):
            return subtype
    if name == "OperationalError":
        return "database_operational_error"
    if name == "InterfaceError":
        return "database_interface_error"
    return "other_database_error"


def classify_exception(exc: BaseException | None) -> dict[str, Any]:
    driver = _driver_exception(exc)
    state = safe_sqlstate(exc)
    subtype = failure_subtype(driver or exc, state)
    outer_name = type(exc).__name__ if exc is not None else "Other"
    if subtype == "other_database_error" and outer_name == "OperationalError":
        subtype = "database_operational_error"
    elif subtype == "other_database_error" and outer_name == "InterfaceError":
        subtype = "database_interface_error"
    if state and state.startswith("08"):
        subtype = "postgres_connection_sqlstate"
    if subtype not in SAFE_SUBTYPES:
        subtype = "other_database_error"
    driver_name = _safe_class(driver)
    class_name = _safe_class(exc)
    invalidated = bool(getattr(exc, "connection_invalidated", False)
        or getattr(driver, "connection_invalidated", False))
    retryable = bool(state and state.startswith("08")) or subtype in {
        "connection_refused", "connection_timeout", "connection_reset", "connection_aborted",
        "server_closed_connection", "dns_resolution_failure", "tls_transport_failure",
        "pool_checkout_timeout"}
    if subtype == "postgres_authentication_rejected" or subtype in {
            "tls_certificate_failure", "tls_handshake_failure", "database_operational_error",
            "database_interface_error", "other_database_error"}:
        retryable = False
    if state in {"40P01", "40001", "55P03"}:
        retryable = True
    if state == "53300":
        category = "postgres_connection_limit"
        retryable = False
    elif state == "28P01":
        category = "database_authentication_failure"
    elif state == "40P01":
        category = "deadlock"
    elif state == "40001":
        category = "serialization_failure"
    elif state == "55P03":
        category = "lock_timeout"
    elif state == "57014":
        category = "statement_timeout"
    elif state and state.startswith("23"):
        category = "integrity_violation"
    elif subtype == "pool_checkout_timeout":
        category = "pool_timeout"
    elif retryable:
        category = "connection_failure"
    else:
        category = "database_operational_error" if class_name in {"OperationalError", "InterfaceError"} else "unexpected_application_error"
    return {"error_category": category, "sqlstate": state, "failure_subtype": subtype,
        "exception_class": class_name, "driver_exception_class": driver_name,
        "connection_invalidated": invalidated, "retryable": retryable}


def diagnostic_path() -> Path | None:
    raw = os.environ.get("ERPSON_CLOUD_DIAGNOSTICS_FILE", "").strip()
    return Path(raw) if raw else None


def emit_event(event: str, fields: dict[str, Any] | None = None) -> None:
    """Append bounded detail while keeping lifetime aggregate counters independent."""
    global _event_count, _dropped_events
    path = diagnostic_path()
    if event == "gateway_authorization":
        outcome = (fields or {}).get("outcome")
        if outcome not in {"authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token", "recovered", "failed"}:
            outcome = "other"
        with _lock:
            _authorization_outcomes[outcome] += 1
    if path is None:
        return
    allowed = {
        "failure_stage", "duration_ms", "outcome", "error_category", "failure_subtype",
        "exception_class", "driver_exception_class", "sqlstate", "connection_invalidated",
        "configured_pool_size", "configured_max_overflow", "configured_pool_timeout_seconds",
        "configured_connect_timeout_seconds", "pool_capacity", "peak_checked_out_connections",
        "peak_overflow", "new_connection_count", "connection_attempt_count", "invalidated_connection_count",
        "failed_connection_count", "checkout_count", "checkin_count", "physical_close_count",
        "connection_identity_checks", "protocol_pid_matches_server_count",
        "application_name_matches_expected_count", "supavisor_prefixed_application_name_count",
        "checkout_wait_ms", "connection_establishment_ms", "failure_count",
        "event_dropped_count", "stage_timings", "connection_failures", "stage_failure_counts",
        "stage_timing_counts", "authorization_outcomes", "process_label", "retryable",
        "active_checked_out_connections", "pool_size", "pool_checked_out", "pool_overflow",
    }
    safe = {"event": event[:48] if isinstance(event, str) else "diagnostic"}
    for key, value in (fields or {}).items():
        if key not in allowed:
            continue
        if key in {"failure_stage"}:
            safe[key] = value if value in SAFE_STAGES else "other"
        elif key in {"error_category"}:
            safe[key] = value if value in {"connection_failure", "pool_timeout", "database_authentication_failure",
                "database_operational_error", "unexpected_application_error", "postgres_connection_limit", "deadlock", "serialization_failure",
                "lock_timeout", "integrity_violation", "statement_timeout"} else "other"
        elif key in {"failure_subtype"}:
            safe[key] = value if value in SAFE_SUBTYPES else "other_database_error"
        elif key in {"exception_class", "driver_exception_class"}:
            safe[key] = value if value in SAFE_EXCEPTION_CLASSES else "Other"
        elif key == "sqlstate":
            safe[key] = value if isinstance(value, str) and SAFE_SQLSTATE.fullmatch(value) else None
        elif key in {"connection_invalidated", "retryable"}:
            safe[key] = value is True
        elif key == "outcome":
            safe[key] = value if value in {"authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token", "recovered", "failed"} else "other"
        elif key == "process_label":
            safe[key] = value if value in SAFE_PROCESS_LABELS else "other"
        elif key == "authorization_outcomes":
            allowed_outcomes = {"authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token", "recovered", "failed", "other"}
            safe[key] = ({outcome: int(_number(count) or 0) for outcome, count in value.items()
                if outcome in allowed_outcomes and _number(count) is not None} if isinstance(value, dict) else {})
        elif key in {"stage_timings", "connection_failures", "stage_failure_counts", "stage_timing_counts"}:
            safe[key] = value if isinstance(value, (list, dict)) else {}
        else:
            number = _number(value)
            if number is not None:
                safe[key] = number
    line = (json.dumps(safe, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()
    if len(line) > 64 * 1024:
        with _lock:
            _dropped_events += 1
        return
    with _lock:
        event_limit = MAX_DIAGNOSTIC_EVENTS if event == "database_pool_summary" else MAX_DIAGNOSTIC_EVENTS - 1
        if _event_count >= event_limit:
            _dropped_events += 1
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT
            if hasattr(os, "O_NOFOLLOW"):
                flags |= os.O_NOFOLLOW
            fd = os.open(path, flags, stat.S_IRUSR | stat.S_IWUSR)
            try:
                os.fchmod(fd, stat.S_IRUSR | stat.S_IWUSR)
                if os.fstat(fd).st_size + len(line) > MAX_DIAGNOSTIC_FILE_BYTES:
                    _dropped_events += 1
                    return
                os.write(fd, line)
                _event_count += 1
            finally:
                os.close(fd)
        except OSError:
            # A failed append is an attempted but unrecorded detail event.
            _dropped_events += 1
            return


@contextmanager
def stage(name: str):
    safe = name if name in SAFE_STAGES else "other"
    token = _stage_context.set(safe)
    try:
        yield
    finally:
        _stage_context.reset(token)


def current_stage() -> str | None:
    return _stage_context.get()


def counter_snapshot() -> dict[str, int]:
    with _lock:
        result = {key: int(value) for key, value in _counters.items()}
        result.update({f"authorization_outcome:{key}": int(value)
            for key, value in _authorization_outcomes.items()})
        return result


def record_timing(name: str, stage_name: str, duration_ms: float) -> None:
    if stage_name not in SAFE_STAGES or name not in {"checkout_wait_ms", "connection_establishment_ms", "auth_query_ms", "auth_rollback_ms", "auth_return_ms"}:
        return
    value = max(0.0, float(duration_ms))
    with _lock:
        _metric_samples[name].append(value)
        _counters[f"timing_count:{stage_name}"] += 1
    emit_event("database_stage_timing", {"failure_stage": stage_name, "duration_ms": round(value, 3)})


def failure_already_recorded(exc: BaseException | None) -> bool:
    current = exc
    seen = set()
    for _ in range(6):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        if getattr(current, "_erp_db_diagnostic_recorded", False):
            return True
        original = getattr(current, "orig", None)
        current = original if isinstance(original, BaseException) else current.__cause__ or current.__context__
    return False


def record_failure(stage_name: str, exc: BaseException, duration_ms: float | None = None,
                   *, invalidated: bool | None = None) -> dict[str, Any]:
    safe_stage = stage_name if stage_name in SAFE_STAGES else "batch_persistence"
    classification = classify_exception(exc)
    if failure_already_recorded(exc):
        try:
            setattr(exc, "_erp_db_diagnostic_recorded", True)
        except Exception:
            pass
        return classification
    if invalidated is not None:
        classification["connection_invalidated"] = bool(invalidated)
    driver = _driver_exception(exc)
    key = (safe_stage, classification["error_category"], classification["exception_class"],
        classification["driver_exception_class"], classification["failure_subtype"],
        classification["connection_invalidated"])
    with _lock:
        _failure_counts[key] += 1
        _counters["failed_connection_count"] += int(
            safe_stage in {"pool_connect", "pool_checkout", "pool_invalidate", "auth_pool_checkout",
                "auth_connection_open", "auth_pre_ping"}
            or classification["error_category"] in {"connection_failure", "pool_timeout",
                "database_authentication_failure", "database_operational_error", "postgres_connection_limit"})
    fields = {"failure_stage": safe_stage, **classification, "failure_count": 1,
        "process_label": process_label()}
    if duration_ms is not None:
        fields["duration_ms"] = round(max(0.0, float(duration_ms)), 3)
    emit_event("database_connection_failure", fields)
    try:
        setattr(exc, "_erp_db_diagnostic_recorded", True)
    except Exception:
        pass
    return classification


def pool_event(kind: str, connection_record=None, exception: BaseException | None = None,
               *, pool_size: int = 0, max_overflow: int = 0, pool_timeout: float = 0.0,
               connect_timeout: int = 0) -> None:
    global _active_checked_out, _peak_checked_out, _peak_overflow
    now = time.perf_counter()
    stage_name = current_stage() or f"pool_{kind}"
    if stage_name not in SAFE_STAGES:
        stage_name = f"pool_{kind}" if f"pool_{kind}" in SAFE_STAGES else "pool_checkout"
    if kind == "do_connect":
        with _lock:
            _counters["connection_attempt_count"] += 1
        if connection_record is not None:
            connection_record.info["_erp_connect_started"] = now
        return
    if kind == "connect_error":
        failure_stage = "auth_connection_open" if current_stage() == "auth_pool_checkout" else "pool_connect"
        record_failure(failure_stage, exception)
        return
    if kind == "connect":
        started = connection_record.info.pop("_erp_connect_started", None) if connection_record is not None else None
        elapsed_ms = (now - started) * 1000 if isinstance(started, (int, float)) else 0.0
        with _lock:
            _counters["new_connection_count"] += 1
        connect_stage = "auth_connection_open" if current_stage() == "auth_pool_checkout" else "pool_connect"
        record_timing("connection_establishment_ms", connect_stage, elapsed_ms)
        emit_event("database_connection_opened", {"failure_stage": connect_stage,
            "duration_ms": round(elapsed_ms, 3), "process_label": process_label()})
        return
    if kind == "checkout":
        with _lock:
            _active_checked_out += 1
            _peak_checked_out = max(_peak_checked_out, _active_checked_out)
            _peak_overflow = max(_peak_overflow, max(0, _active_checked_out - pool_size))
            _counters["checkout_count"] += 1
        if connection_record is not None:
            connection_record.info["_erp_checked_out"] = True
        return
    if kind == "checkin":
        with _lock:
            if connection_record is None or connection_record.info.pop("_erp_checked_out", False):
                _active_checked_out = max(0, _active_checked_out - 1)
            _counters["checkin_count"] += 1
        return
    if kind == "invalidate":
        with _lock:
            _counters["invalidated_connection_count"] += 1
        classification = classify_exception(exception) if exception is not None else {}
        emit_event("database_connection_invalidated", {"failure_stage": "auth_pre_ping" if stage_name == "auth_pool_checkout" else stage_name,
            "connection_invalidated": True, "failure_subtype": classification.get("failure_subtype", "stale_connection_recovered"),
            "exception_class": classification.get("exception_class", "Other"),
            "driver_exception_class": classification.get("driver_exception_class", "Other"),
            "sqlstate": classification.get("sqlstate"), "process_label": process_label()})
        return
    if kind == "close":
        with _lock:
            _counters["physical_close_count"] += 1


def process_label() -> str:
    value = os.getenv("ERPSON_DB_PROCESS_LABEL", "other")
    return value if value in SAFE_PROCESS_LABELS else "other"


def record_connection_identity(*, protocol_pid_matches_server: bool,
                               application_name_matches: bool,
                               supavisor_application_name: bool) -> None:
    """Count verified identity facts only; never retain raw PIDs or app names."""
    with _lock:
        _counters["connection_identity_checks"] += 1
        _counters["protocol_pid_matches_server"] += int(protocol_pid_matches_server)
        _counters["application_name_matches_expected"] += int(application_name_matches)
        _counters["supavisor_prefixed_application_name"] += int(supavisor_application_name)


def pool_snapshot(pool, pool_size: int, max_overflow: int, pool_timeout: float,
                  connect_timeout: int) -> dict[str, Any]:
    try:
        checked_out = int(pool.checkedout())
        size_now = int(pool.size())
        overflow_now = max(0, int(pool.overflow()))
    except Exception:
        checked_out = size_now = overflow_now = 0
    with _lock:
        metrics = {name: _metric_summary(_metric_samples[name]) for name in (
            "checkout_wait_ms", "connection_establishment_ms", "auth_query_ms", "auth_rollback_ms", "auth_return_ms")}
        failures = [{"failure_stage": stage, "error_category": category,
            "exception_class": exc_class, "driver_exception_class": driver_class,
            "failure_subtype": subtype, "connection_invalidated": invalidated, "count": count}
            for (stage, category, exc_class, driver_class, subtype, invalidated), count in sorted(_failure_counts.items())]
        stage_counts: Counter[str] = Counter()
        for (stage, _category, _exception, _driver, _subtype, _invalidated), count in _failure_counts.items():
            stage_counts[stage] += int(count)
        stage_timing_counts = {stage.split(":", 1)[1]: int(count) for stage, count in _counters.items()
            if stage.startswith("timing_count:")}
        result = {
            "process_label": process_label(),
            "configured_pool_size": int(pool_size), "configured_max_overflow": int(max_overflow),
            "configured_pool_timeout_seconds": float(pool_timeout),
            "configured_connect_timeout_seconds": int(connect_timeout),
            "pool_capacity": int(pool_size + max_overflow),
            "active_checked_out_connections": checked_out, "pool_size": size_now,
            "pool_checked_out": checked_out, "pool_overflow": overflow_now,
            "peak_checked_out_connections": int(_peak_checked_out), "peak_overflow": int(_peak_overflow),
            "new_connection_count": int(_counters["new_connection_count"]),
            "connection_attempt_count": int(_counters["connection_attempt_count"]),
            "invalidated_connection_count": int(_counters["invalidated_connection_count"]),
            "failed_connection_count": int(_counters["failed_connection_count"]),
            "checkout_count": int(_counters["checkout_count"]),
            "checkin_count": int(_counters["checkin_count"]),
            "physical_close_count": int(_counters["physical_close_count"]),
            "connection_identity_checks": int(_counters["connection_identity_checks"]),
            "protocol_pid_matches_server_count": int(_counters["protocol_pid_matches_server"]),
            "application_name_matches_expected_count": int(_counters["application_name_matches_expected"]),
            "supavisor_prefixed_application_name_count": int(_counters["supavisor_prefixed_application_name"]),
            "connection_invalidated": bool(_counters["invalidated_connection_count"]),
            "checkout_wait_ms": metrics["checkout_wait_ms"],
            "connection_establishment_ms": metrics["connection_establishment_ms"],
            "auth_query_ms": metrics["auth_query_ms"], "auth_rollback_ms": metrics["auth_rollback_ms"],
            "auth_return_ms": metrics["auth_return_ms"], "stage_timings": metrics,
            "stage_failure_counts": dict(stage_counts), "stage_timing_counts": stage_timing_counts,
            "connection_failures": failures,
            "authorization_outcomes": {key: int(_authorization_outcomes[key]) for key in
                ("authorized", "invalid_credentials", "gateway_out_of_scope", "missing_token", "recovered", "failed", "other")},
            "event_dropped_count": int(_dropped_events),
        }
    return result


def write_pool_summary(engine, pool_size: int, max_overflow: int, pool_timeout: float,
                       connect_timeout: int) -> dict[str, Any]:
    summary = pool_snapshot(engine.pool, pool_size, max_overflow, pool_timeout, connect_timeout)
    emit_event("database_pool_summary", summary)
    return summary


def reset_for_tests() -> None:
    global _active_checked_out, _peak_checked_out, _peak_overflow, _event_count, _dropped_events
    with _lock:
        _counters.clear()
        _metric_samples.clear()
        _failure_counts.clear()
        _authorization_outcomes.clear()
        _active_checked_out = 0
        _peak_checked_out = 0
        _peak_overflow = 0
        _event_count = 0
        _dropped_events = 0
