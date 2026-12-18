"""Phase 2.3.2 secret-free full Gateway backlog regression on disposable PostgreSQL 17."""
from __future__ import annotations
from gateway_test_process import launch_gateway

import asyncio
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, select, text
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[2]
PHASE252_REMOTE_LATENCY_TEST_ENV = "ERPSON_PHASE252_REMOTE_TXN_LATENCY_TEST"
PHASE252_REMOTE_LATENCY_CONTROL_TABLE = "phase252_remote_latency_control"
PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE = "phase252_remote_latency_transaction_count"
PHASE252_REMOTE_LATENCY_AUDIT_TABLE = "phase252_remote_latency_audit"
PHASE252_REMOTE_LATENCY_TRIGGER_FUNCTION = "phase252_remote_latency_trigger"
PHASE252_REMOTE_LATENCY_MIN_MS = 1800
PHASE252_REMOTE_LATENCY_MAX_MS = 3000
PHASE252_REMOTE_LATENCY_FILES = {
    "readiness_start_request": "phase252-remote-latency-readiness-start-requested.json",
    "readiness_start_ack": "phase252-remote-latency-readiness-start-ack.json",
    "readiness_stop_request": "phase252-remote-latency-readiness-stop-requested.json",
    "readiness_stop_ack": "phase252-remote-latency-readiness-stop-ack.json",
    "start_request": "phase252-remote-latency-start-requested.json",
    "start_ack": "phase252-remote-latency-start-ack.json",
    "stop_request": "phase252-remote-latency-stop-requested.json",
    "stop_ack": "phase252-remote-latency-stop-ack.json",
}
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from api_fixture_lifecycle import (ApiFixtureLifecycleError, reset_fault_state, start_fixture_server,
    stop_fixture_server, stop_subprocess, verify_fixture_readiness)
from phase252_remote_latency_evidence import build_remote_latency_evidence, write_remote_latency_evidence


def _install_phase252_remote_latency_trigger(admin_engine, schema: str) -> None:
    """Install a disabled, per-transaction latency trigger in this disposable schema only."""
    table = f'"{schema}"."{PHASE252_REMOTE_LATENCY_CONTROL_TABLE}"'
    sequence = f'"{schema}"."{PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE}"'
    audit = f'"{schema}"."{PHASE252_REMOTE_LATENCY_AUDIT_TABLE}"'
    function = f'"{schema}"."{PHASE252_REMOTE_LATENCY_TRIGGER_FUNCTION}"'
    telemetry = f'"{schema}"."telemetry"'
    sequence_regclass = f"'{schema}.{PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE}'::regclass"
    with admin_engine.begin() as connection:
        connection.exec_driver_sql(f"""
            CREATE TABLE {table} (
                singleton boolean PRIMARY KEY CHECK (singleton),
                enabled boolean NOT NULL,
                active_phase text NOT NULL CHECK (active_phase IN ('idle', 'readiness', 'sustained')),
                min_delay_ms integer NOT NULL CHECK (min_delay_ms BETWEEN {PHASE252_REMOTE_LATENCY_MIN_MS} AND {PHASE252_REMOTE_LATENCY_MAX_MS}),
                max_delay_ms integer NOT NULL CHECK (max_delay_ms BETWEEN min_delay_ms AND {PHASE252_REMOTE_LATENCY_MAX_MS})
            )
        """)
        connection.exec_driver_sql(f"""
            INSERT INTO {table} (singleton, enabled, active_phase, min_delay_ms, max_delay_ms)
            VALUES (TRUE, FALSE, 'idle', {PHASE252_REMOTE_LATENCY_MIN_MS},
                {PHASE252_REMOTE_LATENCY_MAX_MS})
        """)
        connection.exec_driver_sql(f"CREATE SEQUENCE {sequence} START WITH 1")
        connection.exec_driver_sql(f"""
            CREATE TABLE {audit} (
                transaction_id bigint PRIMARY KEY,
                active_phase text NOT NULL CHECK (active_phase IN ('readiness', 'sustained')),
                requested_delay_ms integer NOT NULL CHECK (requested_delay_ms BETWEEN {PHASE252_REMOTE_LATENCY_MIN_MS} AND {PHASE252_REMOTE_LATENCY_MAX_MS}),
                delay_started_at timestamptz NOT NULL,
                delay_finished_at timestamptz NOT NULL,
                CHECK (delay_finished_at >= delay_started_at)
            )
        """)
        connection.exec_driver_sql(f"""
            CREATE FUNCTION {function}() RETURNS trigger
            LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog
            AS $phase252_latency$
            DECLARE
                latency_enabled boolean;
                latency_phase text;
                minimum_ms integer;
                maximum_ms integer;
                delay_ms integer;
                tx_id bigint;
                delay_started_at timestamptz;
                delay_finished_at timestamptz;
            BEGIN
                IF current_setting('erp_son.phase252_latency_applied', true) = 'yes' THEN
                    RETURN NEW;
                END IF;
                PERFORM set_config('erp_son.phase252_latency_applied', 'yes', true);
                SELECT enabled, active_phase, min_delay_ms, max_delay_ms
                  INTO latency_enabled, latency_phase, minimum_ms, maximum_ms
                  FROM {table} WHERE singleton = TRUE;
                IF latency_enabled AND latency_phase IN ('readiness', 'sustained') THEN
                    delay_ms := minimum_ms + floor(random() * (maximum_ms - minimum_ms + 1))::integer;
                    tx_id := txid_current();
                    delay_started_at := clock_timestamp();
                    PERFORM nextval({sequence_regclass});
                    PERFORM pg_sleep(delay_ms::double precision / 1000.0);
                    delay_finished_at := clock_timestamp();
                    INSERT INTO {audit} (transaction_id, active_phase, requested_delay_ms,
                        delay_started_at, delay_finished_at)
                    VALUES (tx_id, latency_phase, delay_ms, delay_started_at, delay_finished_at)
                    ON CONFLICT (transaction_id) DO NOTHING;
                END IF;
                RETURN NEW;
            END
            $phase252_latency$
        """)
        connection.exec_driver_sql(f"REVOKE ALL ON FUNCTION {function}() FROM PUBLIC")
        connection.exec_driver_sql(f"GRANT EXECUTE ON FUNCTION {function}() TO \"{schema}\"")
        connection.exec_driver_sql(f"""
            CREATE TRIGGER phase252_remote_transaction_latency
            BEFORE INSERT ON {telemetry}
            FOR EACH ROW EXECUTE FUNCTION {function}()
        """)


def _phase252_atomic_json(path: Path, value: dict) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)


def _phase252_read_sequence_count(admin_engine, schema: str) -> int:
    sequence = f'"{schema}"."{PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE}"'
    with admin_engine.connect() as connection:
        result = connection.exec_driver_sql(
            f"SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM {sequence}").scalar_one()
    return int(result)


def _phase252_read_latency_audit(admin_engine, schema: str) -> list[dict]:
    audit = f'"{schema}"."{PHASE252_REMOTE_LATENCY_AUDIT_TABLE}"'
    with admin_engine.connect() as connection:
        rows = connection.exec_driver_sql(f"""
            SELECT active_phase, requested_delay_ms,
                extract(epoch FROM (delay_finished_at - delay_started_at)) * 1000.0
            FROM {audit} ORDER BY transaction_id
        """).fetchall()
    return [{"phase": str(row[0]), "requested_delay_ms": int(row[1]),
        "observed_sleep_ms": float(row[2])} for row in rows]


def _run_phase252_cli_with_latency_controller(command, *, cwd: Path, env: dict[str, str],
        log_path: Path, admin_engine, schema: str, control_dir: Path,
        runtime_role: str, runtime_application_name: str) -> subprocess.CompletedProcess:
    """Toggle the disposable PostgreSQL trigger for readiness and sustained-flow windows."""
    log_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    log_path.chmod(0o600) if log_path.exists() else None
    paths = {key: control_dir / name for key, name in PHASE252_REMOTE_LATENCY_FILES.items()}
    controller = {"active": False, "active_phase": "idle", "update_count": 0,
        "clock_samples": [], "boundary_acks": {}, "phase_durations_seconds": {},
        "phase_delay_ranges_ms": {},
        "database_activity_samples": [], "database_activity_sample_failures": 0}

    def set_enabled(enabled: bool, action: str, phase: str) -> dict:
        table = f'"{schema}"."{PHASE252_REMOTE_LATENCY_CONTROL_TABLE}"'
        sequence = f'"{schema}"."{PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE}"'
        local_before_unix = time.time()
        local_before_ns = time.monotonic_ns()
        requested_delay_range = None
        if enabled:
            minimum_ms = PHASE252_REMOTE_LATENCY_MIN_MS
            maximum_ms = (minimum_ms if phase == "readiness"
                else PHASE252_REMOTE_LATENCY_MAX_MS)
            requested_delay_range = {"minimum": minimum_ms, "maximum": maximum_ms}
        with admin_engine.begin() as connection:
            sequence_state = connection.exec_driver_sql(
                f"SELECT is_called, last_value FROM {sequence}").one()
            sequence_count = int(sequence_state[1]) if sequence_state[0] else 0
            if requested_delay_range is None:
                updated = connection.execute(text(
                    f"UPDATE {table} SET enabled = FALSE, active_phase = 'idle' WHERE singleton = TRUE"))
            else:
                updated = connection.execute(text(f"""UPDATE {table}
                    SET enabled = TRUE, active_phase = :active_phase,
                        min_delay_ms = :minimum_ms, max_delay_ms = :maximum_ms
                    WHERE singleton = TRUE"""),
                    {"active_phase": phase, "minimum_ms": requested_delay_range["minimum"],
                     "maximum_ms": requested_delay_range["maximum"]})
            if updated.rowcount != 1:
                raise RuntimeError("phase252_latency_control_row_missing")
            database_unix = float(connection.exec_driver_sql(
                "SELECT extract(epoch FROM clock_timestamp())::double precision").scalar_one())
            local_after_ns = time.monotonic_ns()
            local_after_unix = time.time()
        controller["update_count"] += 1
        controller["active"] = enabled
        controller["active_phase"] = phase if enabled else "idle"
        if requested_delay_range is not None:
            controller["phase_delay_ranges_ms"][phase] = dict(requested_delay_range)
        stamp_ns = time.monotonic_ns()
        clock_sample = {"phase": action, "database_unix_seconds": database_unix,
            "local_before_unix_seconds": local_before_unix,
            "local_after_unix_seconds": local_after_unix,
            "round_trip_ms": max(0.0, (local_after_ns - local_before_ns) / 1_000_000),
            "offset_lower_bound_ms": (database_unix - local_after_unix) * 1000,
            "offset_upper_bound_ms": (database_unix - local_before_unix) * 1000}
        controller["clock_samples"].append(clock_sample)
        result = {"schema_version": 1, "action": action, "phase": phase,
            "enabled": enabled, "controller_monotonic_ns": stamp_ns,
            "controller_unix_seconds": time.time(), "sequence_count": sequence_count,
            "database_clock_sample": clock_sample}
        if requested_delay_range is not None:
            result["requested_delay_range_ms"] = dict(requested_delay_range)
        if enabled:
            result["sequence_count_before"] = sequence_count
            controller[f"{phase}_start_monotonic_ns"] = stamp_ns
            controller[f"{phase}_sequence_before"] = sequence_count
        elif phase in {"readiness", "sustained"}:
            result["sequence_count_after"] = sequence_count
            controller[f"{phase}_stop_monotonic_ns"] = stamp_ns
            controller[f"{phase}_sequence_after"] = sequence_count
            start_ns = controller.get(f"{phase}_start_monotonic_ns")
            controller["phase_durations_seconds"][phase] = (
                round((stamp_ns - start_ns) / 1_000_000_000, 3)
                if type(start_ns) is int and stamp_ns >= start_ns else None)
        return result

    def sample_database_activity() -> None:
        query = text("""
            SELECT count(*) AS runtime_connection_count,
                count(*) FILTER (WHERE state = 'active') AS active_query_count,
                count(*) FILTER (WHERE xact_start IS NOT NULL) AS open_transaction_count,
                count(*) FILTER (WHERE wait_event = 'PgSleep') AS pg_sleep_waiter_count,
                count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiter_count,
                max(extract(epoch FROM (clock_timestamp() - xact_start)))
                    FILTER (WHERE xact_start IS NOT NULL) AS max_transaction_age_seconds,
                (SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database() AND a.usename = :role
                        AND a.application_name = :application_name AND l.granted) AS granted_lock_count,
                (SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database() AND a.usename = :role
                        AND a.application_name = :application_name AND NOT l.granted) AS waiting_lock_count
            FROM pg_stat_activity
            WHERE datname = current_database() AND usename = :role
                AND application_name = :application_name
        """)
        with admin_engine.connect() as connection:
            row = connection.execute(query, {"role": runtime_role,
                "application_name": runtime_application_name}).mappings().one()
        sample = {key: (int(row[key]) if type(row[key]) is int or isinstance(row[key], int) else
                float(row[key]) if isinstance(row[key], (int, float)) and row[key] is not None else None)
            for key in ("runtime_connection_count", "active_query_count", "open_transaction_count",
                "pg_sleep_waiter_count", "lock_waiter_count", "max_transaction_age_seconds",
                "granted_lock_count", "waiting_lock_count")}
        sample.update({"phase": controller.get("active_phase", "idle"),
            "sampled_monotonic_ns": time.monotonic_ns()})
        controller["database_activity_samples"].append(sample)

    def handle_request(action: str, enabled: bool, phase: str) -> bool:
        request_path = paths[f"{action}_request"]
        ack_path = paths[f"{action}_ack"]
        if not request_path.is_file() or ack_path.exists():
            return False
        request = json.loads(request_path.read_text(encoding="utf-8"))
        if request.get("action") != action or request.get("schema_version") != 1:
            raise RuntimeError("phase252_latency_controller_request_invalid")
        ack = set_enabled(enabled, action, phase)
        ack["request_monotonic_ns"] = request.get("requested_monotonic_ns")
        ack["request_unix_seconds"] = request.get("requested_unix_seconds")
        controller["boundary_acks"][action] = ack
        controller[f"{action}_ack"] = ack
        if action == "start":
            controller["start_ack"] = ack
        elif action == "stop":
            controller["stop_ack"] = ack
        _phase252_atomic_json(ack_path, ack)
        return True

    with log_path.open("wb") as log_stream:
        os.chmod(log_path, 0o600)
        process = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
            stdout=log_stream, stderr=subprocess.STDOUT)
        try:
            next_database_sample = 0.0
            while process.poll() is None:
                handle_request("readiness_start", True, "readiness")
                handle_request("readiness_stop", False, "readiness")
                handle_request("start", True, "sustained")
                handle_request("stop", False, "sustained")
                now = time.monotonic()
                if controller["active"] and now >= next_database_sample:
                    try:
                        sample_database_activity()
                    except Exception:
                        controller["database_activity_sample_failures"] += 1
                    next_database_sample = time.monotonic() + 1.0
                time.sleep(0.025)
            return_code = process.wait()
        except BaseException:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            raise
        finally:
            if controller["active"]:
                controller["emergency_stop_ack"] = set_enabled(
                    False, "emergency_stop", controller.get("active_phase", "idle"))
    output = log_path.read_text(encoding="utf-8", errors="replace")
    result = subprocess.CompletedProcess(command, return_code, stdout=output, stderr="")
    result.remote_latency_controller = controller
    result.remote_latency_final_sequence_count = _phase252_read_sequence_count(admin_engine, schema)
    result.remote_latency_transaction_rows = _phase252_read_latency_audit(admin_engine, schema)
    start_ns = controller.get("sustained_start_monotonic_ns")
    stop_ns = controller.get("sustained_stop_monotonic_ns")
    result.remote_latency_active_duration_seconds = (
        round((stop_ns - start_ns) / 1_000_000_000, 3)
        if type(start_ns) is int and type(stop_ns) is int and stop_ns >= start_ns else None)
    readiness_start_ns = controller.get("readiness_start_monotonic_ns")
    readiness_stop_ns = controller.get("readiness_stop_monotonic_ns")
    result.remote_latency_readiness_duration_seconds = (
        round((readiness_stop_ns - readiness_start_ns) / 1_000_000_000, 3)
        if type(readiness_start_ns) is int and type(readiness_stop_ns) is int
            and readiness_stop_ns >= readiness_start_ns else None)
    return result


class ApiFaultAndDelayASGI:
    """Fault injection wrapping the real FastAPI app; no replacement ingest route."""
    def __init__(self, app):
        self.app = app
        self.fail_next_batch = 0
        self.partial_ack_message_id = None
        self.drop_next_batch_response = False
        self.dropped_committed_responses = 0
        self.response_delays: list[float] = []
        self.response_delay_cycle: tuple[float, ...] = ()
        self.response_delay_index = 0
        self.observed_delays: list[float] = []
        self.response_summaries: list[dict] = []
        self.request_starts: list[tuple[str, float]] = []
        self.api_request_records: list[dict] = []
        self.response_delay_records: list[dict] = []

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        headers = {key.lower(): value for key, value in scope.get("headers", [])}
        batch_fingerprint = headers.get(b"x-gateway-diagnostic-batch", b"").decode("ascii", "ignore")
        request_fingerprint = headers.get(b"x-gateway-diagnostic-request", b"").decode("ascii", "ignore")
        if not re.fullmatch(r"[0-9a-f]{20}", batch_fingerprint): batch_fingerprint = ""
        if not re.fullmatch(r"[0-9a-f]{20}", request_fingerprint): request_fingerprint = ""
        api_receive_ns = time.monotonic_ns()
        if path == "/api/telemetry/ingest/batch":
            self.request_starts.append((path, time.monotonic()))
        if path == "/api/telemetry/ingest/batch" and self.fail_next_batch:
            self.fail_next_batch -= 1
            body = b'{"detail":"temporary test transport failure"}'
            await send({"type": "http.response.start", "status": 503,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
            self.response_summaries.append({"status": 503, "result_statuses": []})
            response_sent_ns = time.monotonic_ns()
            if request_fingerprint:
                self.api_request_records.append({"request_fingerprint": request_fingerprint,
                    "batch_fingerprint": batch_fingerprint or None, "api_received_monotonic_ns": api_receive_ns,
                    "app_complete_monotonic_ns": None, "response_sent_monotonic_ns": response_sent_ns,
                    "status": 503, "delay_seconds_requested": 0.0,
                    "delay_started_monotonic_ns": None, "delay_completed_monotonic_ns": None})
            return
        messages = []
        async def capture(message):
            messages.append(message)
        await self.app(scope, receive, capture)
        app_complete_ns = time.monotonic_ns()
        response_start = next((item for item in messages if item.get("type") == "http.response.start"), {})
        summary = {"status": int(response_start.get("status", 0)), "result_statuses": [], "error_categories": []}
        for response_body in (item.get("body", b"") for item in messages if item.get("type") == "http.response.body"):
            try:
                response_json = json.loads(response_body)
                allowed_statuses = {"inserted", "duplicate", "rejected", "retry"}
                summary["result_statuses"] = [item.get("status") if item.get("status") in allowed_statuses else "other"
                    for item in response_json.get("results", []) if isinstance(item, dict)]
                allowed_categories = {"database_retry", "deadlock", "serialization_failure", "lock_timeout",
                    "integrity_violation", "connection_failure", "postgres_connection_limit", "statement_timeout",
                    "pool_timeout", "database_authentication_failure", "database_operational_error",
                    "unexpected_application_error", "identity_mismatch", "source_not_allowed", "invalid_payload",
                    "validation_rejected", "idempotency_conflict"}
                detail = response_json.get("detail")
                categories = [item.get("error_category") for item in response_json.get("results", [])
                    if isinstance(item, dict) and item.get("error_category")]
                if isinstance(detail, dict) and detail.get("error_category"):
                    categories.append(detail.get("error_category"))
                summary["error_categories"] = [value if value in allowed_categories else "other" for value in categories]
                break
            except (ValueError, TypeError):
                continue
        self.response_summaries.append(summary)
        if path == "/api/telemetry/ingest/batch" and self.drop_next_batch_response:
            # The real FastAPI app has completed its request and DB transaction above;
            # suppress only the committed response so the production sender sees transport loss.
            self.drop_next_batch_response = False
            self.dropped_committed_responses += 1
            # Hold the completed response past the sender's five-second read timeout.
            # The real API transaction has committed; the sender never receives its ACK.
            delay_start_ns = time.monotonic_ns()
            await asyncio.sleep(6.0)
            delay_end_ns = time.monotonic_ns()
            response_sent_ns = time.monotonic_ns()
            if request_fingerprint:
                self.api_request_records.append({"request_fingerprint": request_fingerprint,
                    "batch_fingerprint": batch_fingerprint or None, "api_received_monotonic_ns": api_receive_ns,
                    "app_complete_monotonic_ns": app_complete_ns, "response_sent_monotonic_ns": response_sent_ns,
                    "status": summary["status"], "delay_seconds_requested": 6.0,
                    "delay_started_monotonic_ns": delay_start_ns, "delay_completed_monotonic_ns": delay_end_ns})
                self.response_delay_records.append({"request_fingerprint": request_fingerprint,
                    "batch_fingerprint": batch_fingerprint or None, "delay_seconds_requested": 6.0,
                    "delay_started_monotonic_ns": delay_start_ns, "delay_completed_monotonic_ns": delay_end_ns})
            return
        delay = 0.0
        if path == "/api/telemetry/ingest/batch" and self.response_delays:
            delay = self.response_delays.pop(0)
        elif path == "/api/telemetry/ingest/batch" and self.response_delay_cycle:
            delay = self.response_delay_cycle[self.response_delay_index % len(self.response_delay_cycle)]
            self.response_delay_index += 1
        if path == "/api/telemetry/ingest/batch" and self.partial_ack_message_id:
            for message in messages:
                if message.get("type") != "http.response.body" or not message.get("body"):
                    continue
                try:
                    response = json.loads(message["body"])
                    for item in response.get("results", []):
                        if item.get("message_id") == self.partial_ack_message_id:
                            item.update({"accepted": False, "duplicate": False, "status": "retry",
                                         "error_category": "temporary_test_ack_omission"})
                            self.partial_ack_message_id = None
                            message["body"] = json.dumps(response, separators=(",", ":")).encode()
                            break
                except (ValueError, TypeError):
                    pass
        delay_start_ns = delay_end_ns = None
        if delay:
            delay_start_ns = time.monotonic_ns()
            await asyncio.sleep(delay)
            delay_end_ns = time.monotonic_ns()
            self.observed_delays.append(delay)
        for message in messages:
            if message.get("type") == "http.response.start":
                headers = [(key, value) for key, value in message.get("headers", [])
                           if key.lower() != b"content-length"]
                body = next((item.get("body", b"") for item in messages
                             if item.get("type") == "http.response.body"), b"")
                headers.append((b"content-length", str(len(body)).encode()))
                message["headers"] = headers
            await send(message)
        response_sent_ns = time.monotonic_ns()
        if request_fingerprint:
            record = {"request_fingerprint": request_fingerprint,
                "batch_fingerprint": batch_fingerprint or None,
                "api_received_monotonic_ns": api_receive_ns,
                "app_complete_monotonic_ns": app_complete_ns,
                "response_sent_monotonic_ns": response_sent_ns,
                "status": summary["status"], "delay_seconds_requested": float(delay),
                "delay_started_monotonic_ns": delay_start_ns,
                "delay_completed_monotonic_ns": delay_end_ns}
            self.api_request_records.append(record)
            if delay:
                self.response_delay_records.append({key: record[key] for key in (
                    "request_fingerprint", "batch_fingerprint", "delay_seconds_requested",
                    "delay_started_monotonic_ns", "delay_completed_monotonic_ns")})


@pytest.fixture(scope="module")
def real_api_postgres(tmp_path_factory):
    remote_latency_mode = os.getenv(PHASE252_REMOTE_LATENCY_TEST_ENV, "0")
    if remote_latency_mode not in {"0", "1"}:
        raise RuntimeError("phase252_remote_latency_profile_invalid")
    if os.getenv("ERPSON_PG_TEST_ENABLE") != "1" or not os.getenv("ERPSON_PG_TEST_URL"):
        pytest.skip("requires disposable PostgreSQL 17 and ERPSON_PG_TEST_ENABLE=1")
    if remote_latency_mode == "1" and (
            os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"):
        raise RuntimeError("phase252_remote_latency_requires_disposable_postgres")
    from sqlalchemy.engine import make_url
    from backend.app.database import Base, instrument_pool
    from backend.app import main
    from backend.app.models import Factory, Gateway, Machine, PlcDevice, Tenant
    from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, PLC, TENANT_A

    admin_url = make_url(os.environ["ERPSON_PG_TEST_URL"])
    if remote_latency_mode == "1" and (
            not admin_url.drivername.startswith("postgresql")
            or admin_url.host not in {"localhost", "127.0.0.1", "::1"}
            or admin_url.port not in {None, 5432}
            or admin_url.database not in {"erp_phase231", "erp_phase252_focused"}
            or admin_url.username != "postgres"):
        raise RuntimeError("phase252_remote_latency_database_scope_invalid")
    admin = create_engine(admin_url, connect_args={"connect_timeout": 5}, pool_pre_ping=True)
    if remote_latency_mode == "1":
        try:
            with admin.connect() as connection:
                version_num = int(connection.exec_driver_sql(
                    "SELECT current_setting('server_version_num')::integer").scalar_one())
            if version_num // 10000 != 17:
                raise RuntimeError("phase252_remote_latency_postgres_version_invalid")
        except Exception:
            admin.dispose()
            raise RuntimeError("phase252_remote_latency_disposable_postgres_preflight_failed") from None
    suffix = uuid4().hex[:12]
    schema, role = f"phase232_{suffix}", f"phase232_{suffix}"
    password, app_name = uuid4().hex + uuid4().hex, "erp-son-ci-api-" + suffix
    token = "phase232-disposable-gateway-token-" + uuid4().hex
    tmp = tmp_path_factory.mktemp("gateway-backlog-postgres")
    registry = tmp / "runtime-connections.jsonl"
    diagnostics_file = Path(os.getenv("RUNNER_TEMP", "/tmp")) / "phase251-runtime-db-diagnostics.jsonl"
    try:
        diagnostics_file.unlink()
    except FileNotFoundError:
        pass
    with admin.begin() as connection:
        connection.exec_driver_sql(f'CREATE ROLE "{role}" LOGIN PASSWORD \'{password}\' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 4')
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    admin_schema = create_engine(admin_url, connect_args={"options": f"-csearch_path={schema}"})
    Base.metadata.create_all(admin_schema)
    with admin.begin() as connection:
        connection.exec_driver_sql(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"')
        connection.exec_driver_sql(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema}" TO "{role}"')
        connection.exec_driver_sql(f'GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA "{schema}" TO "{role}"')
    AdminSession = sessionmaker(bind=admin_schema, expire_on_commit=False)
    with AdminSession.begin() as db:
        db.add(Tenant(id=TENANT_A, name="Phase 2.3.2 disposable tenant", slug="phase232-disposable"))
        db.flush()
        db.add(Factory(id=FACTORY, tenant_id=TENANT_A,
                       name="Phase 2.3.2 disposable factory", timezone="UTC"))
        db.flush()
        db.add(Gateway(id=GATEWAY, tenant_id=TENANT_A, factory_id=FACTORY,
                       name="Phase 2.3.2 disposable gateway",
                       credential_hash=hashlib.sha256(token.encode()).hexdigest(),
                       software_version="secret-free-ci"))
        db.add(PlcDevice(id=PLC, tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
                         name="Disposable OPC UA simulator", protocol="opcua",
                         endpoint="opc.tcp://127.0.0.1:4840/freeopcua/server/", is_read_only=True))
        db.flush()
        for index, machine_id in enumerate(MACHINES):
            db.add(Machine(id=machine_id, tenant_id=TENANT_A, factory_id=FACTORY,
                           gateway_id=GATEWAY, plc_device_id=PLC,
                           name=f"Disposable CI machine {index + 1}",
                           machine_type="test_machine", is_active=True))

    runtime_url = admin_url.set(username=role, password=password)
    runtime_engine = create_engine(runtime_url, connect_args={"options": f"-csearch_path={schema}",
        "application_name": app_name, "connect_timeout": 5}, pool_size=3, max_overflow=0,
        pool_timeout=20, pool_pre_ping=True, pool_reset_on_return="rollback")
    # The API's default engine has these SQL timing listeners at import time; the disposable
    # runtime engine replaces it, so attach the same measurement hooks or db_execute_ms would
    # misleadingly remain at its initialized zero value throughout this reproduction.
    event.listen(runtime_engine, "before_cursor_execute", main._measure_ingest_sql_start)
    event.listen(runtime_engine, "after_cursor_execute", main._measure_ingest_sql_end)
    RuntimeSession = sessionmaker(bind=runtime_engine, expire_on_commit=False)
    old_values = (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN,
                  main._test_db_rtt_ms, os.environ.get("ERPSON_DB_PROCESS_LABEL"),
                  os.environ.get("ERPSON_DB_API_APPLICATION_NAME"),
                  os.environ.get("ERPSON_DB_APPLICATION_NAME"),
                  os.environ.get("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"),
                  os.environ.get("ERPSON_CLOUD_DIAGNOSTICS_FILE"))
    os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_api"
    os.environ["ERPSON_DB_API_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_DB_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = str(registry)
    os.environ["ERPSON_CLOUD_DIAGNOSTICS_FILE"] = str(diagnostics_file)
    main.engine, main.SessionLocal = runtime_engine, RuntimeSession
    main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms = "cloud_test", token, 0
    instrument_pool(runtime_engine, pool_size=3, max_overflow=0, pool_timeout=20, connect_timeout=5)
    pool_observation = {"lock": threading.Lock(), "events": {}, "backend_pids": {},
        "active_records": {}, "peak_checked_out": 0}
    def observe_pool_event(name, connection_record):
        key = id(connection_record)
        with pool_observation["lock"]:
            pool_observation["events"][name] = pool_observation["events"].get(name, 0) + 1
            pid = connection_record.info.get("_erp_server_backend_pid")
            if name == "connect" and isinstance(pid, int):
                pool_observation["backend_pids"][key] = pid
            if name == "checkout":
                pool_observation["active_records"][key] = pool_observation["backend_pids"].get(key)
                pool_observation["peak_checked_out"] = max(pool_observation["peak_checked_out"],
                    len(pool_observation["active_records"]))
            elif name == "checkin":
                pool_observation["active_records"].pop(key, None)
            elif name == "close":
                pool_observation["backend_pids"].pop(key, None)
                pool_observation["active_records"].pop(key, None)
    for event_name in ("connect", "checkout", "checkin", "close", "invalidate"):
        event.listen(runtime_engine, event_name,
            lambda *args, name=event_name: observe_pool_event(name, args[1]))

    state = ApiFaultAndDelayASGI(main.app)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    api_url = f"http://127.0.0.1:{port}"
    fixture_context = {"admin": admin, "admin_engine": admin_schema, "AdminSession": AdminSession,
        "runtime_engine": runtime_engine, "RuntimeSession": RuntimeSession,
        "runtime_pool_observation": pool_observation,
        "runtime_pool_budget": {"pool_size": 3, "max_overflow": 0,
            "role_connection_limit": 4, "reserved_connections": 1},
        "role": role, "schema": schema, "token": token, "app_name": app_name,
        "api_url": api_url, "api_host": "127.0.0.1", "api_port": port,
        "state": state, "server": None, "server_thread": None,
        "registry": registry, "diagnostics_file": diagnostics_file,
        "main": main, "runtime_url": runtime_url,
        "remote_latency_mode": remote_latency_mode == "1",
        "remote_latency_control_table": PHASE252_REMOTE_LATENCY_CONTROL_TABLE,
        "remote_latency_counter_sequence": PHASE252_REMOTE_LATENCY_COUNTER_SEQUENCE,
        "machine_ids": tuple(MACHINES), "tenant_id": TENANT_A,
        "factory_id": FACTORY, "gateway_id": GATEWAY}
    try:
        if fixture_context["remote_latency_mode"]:
            _install_phase252_remote_latency_trigger(admin_schema, schema)
        assert start_fixture_server(fixture_context, timeout=15) == 200
        yield fixture_context
    finally:
        soak_api = fixture_context.get("phase242_api_process")
        subprocess_cleanup = stop_subprocess(soak_api, terminate_timeout=10, kill_timeout=5)
        fixture_context["phase242_api_process"] = None
        fixture_stop_error = None
        for _attempt in range(3):
            try:
                stop_fixture_server(fixture_context, timeout=10)
                fixture_stop_error = None
                break
            except Exception as stop_exc:
                fixture_stop_error = type(stop_exc).__name__
                time.sleep(.1)
        if fixture_stop_error is None:
            runtime_engine.dispose()
        admin_schema.dispose()
        lingering_phase242_sessions = None
        phase242_app_name = fixture_context.get("phase242_app_name")
        if phase242_app_name and subprocess_cleanup["process_stopped"]:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                try:
                    lingering_phase242_sessions = _phase242_role_sessions(fixture_context, phase242_app_name)
                    if lingering_phase242_sessions.get("session_count") == 0:
                        break
                except Exception:
                    lingering_phase242_sessions = {"query_error_class": "session_check_failed"}
                    break
                time.sleep(.1)
        subprocess_released = subprocess_cleanup["process_stopped"] and (
            not phase242_app_name or (lingering_phase242_sessions or {}).get("session_count") == 0)
        if subprocess_released and fixture_stop_error is None:
            with admin.begin() as connection:
                connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
                connection.exec_driver_sql(f'DROP ROLE "{role}"')
        admin.dispose()
        (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms,
         old_label, old_expected, old_application, old_registry, old_diagnostics) = old_values
        for key, value in (("ERPSON_DB_PROCESS_LABEL", old_label),
                           ("ERPSON_DB_API_APPLICATION_NAME", old_expected),
                           ("ERPSON_DB_APPLICATION_NAME", old_application),
                           ("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", old_registry),
                           ("ERPSON_CLOUD_DIAGNOSTICS_FILE", old_diagnostics)):
            if value is None: os.environ.pop(key, None)
            else: os.environ[key] = value
        if fixture_stop_error:
            raise ApiFixtureLifecycleError("fixture_teardown", fixture_stop_error)
        if not subprocess_released:
            raise AssertionError("Phase 2.4.2 subprocess/session cleanup incomplete; schema retained: "
                f"process_stopped={subprocess_cleanup['process_stopped']}, "
                f"session_count={(lingering_phase242_sessions or {}).get('session_count')}")


def _payload(message_id: str, machine_id: str, ctx, *, stamp=None) -> dict:
    now = datetime.now(timezone.utc)
    return {"schema_version": 1, "message_id": message_id,
            "tenant_id": ctx["tenant_id"], "factory_id": ctx["factory_id"],
            "gateway_id": ctx["gateway_id"], "machine_id": machine_id,
            "timestamp": (stamp or now).isoformat(), "gateway_received_at": now.isoformat(),
            "source": "opcua", "quality": "GOOD",
            "values": {"temperature_actual": 710.0, "temperature_target": 750.0,
                       "machine_state": "running"}}


def _emit_phase232_slow_success_diagnostics(sqlite_snapshot, ctx, runner_resource_samples, *,
                                           artifact_dir: Path, run_completed: bool,
                                           capture_error_class: str | None = None):
    from phase232_slow_success_diagnostics import (build_slow_success_diagnostics,
        write_slow_success_diagnostics)
    target = Path(os.getenv("ERPSON_PHASE232_DIAGNOSTICS_PATH",
        str(artifact_dir / "phase232-slow-success-diagnostics.json")))
    try:
        diagnostic = build_slow_success_diagnostics(sqlite_snapshot=sqlite_snapshot,
            api_request_records=ctx["state"].api_request_records,
            response_delay_records=ctx["state"].response_delay_records,
            runner_resource_samples=runner_resource_samples)
        diagnostic["run_completed"] = bool(run_completed)
        if capture_error_class:
            diagnostic["diagnostic_capture_error_class"] = capture_error_class
    except Exception as exc:
        diagnostic = {"schema_version": 1, "profile": "phase232_slow_success_stage_diagnostics",
            "threshold_ms": 10_000, "run_completed": bool(run_completed),
            "diagnostic_capture_error_class": type(exc).__name__,
            "slow_ack_records": [], "omitted_slow_ack_records_due_to_bound": 0,
            "all_slow_ack_records_captured": False}
    try:
        write_slow_success_diagnostics(target, diagnostic)
    except Exception as exc:
        print("PHASE232_SLOW_SUCCESS_DIAGNOSTIC_WRITE_FAILED " + type(exc).__name__)
        return diagnostic
    summary = {"profile": diagnostic.get("profile"),
        "threshold_ms": diagnostic.get("threshold_ms", 10_000),
        "source_witnessed_ack_count": diagnostic.get("acknowledged_live_message_count_with_source_witness"),
        "slow_ack_count": diagnostic.get("slow_ack_count_over_existing_gate"),
        "slow_records_written": len(diagnostic.get("slow_ack_records", [])),
        "omitted_slow_records": diagnostic.get("omitted_slow_ack_records_due_to_bound", 0),
        "all_slow_records_captured": diagnostic.get("all_slow_ack_records_captured"),
        "run_completed": bool(run_completed),
        "diagnostic_capture_error_class": diagnostic.get("diagnostic_capture_error_class"),
        "live_ack_stage_summaries": diagnostic.get("live_ack_stage_summaries"),
        "http_pool_wait_observation_counts": diagnostic.get("http_pool_wait_observation_counts"),
        "ordered_ack_wait_comparison_count": len(diagnostic.get("highest_ordered_ack_wait_comparisons", [])),
        "http_pool_wait_comparison_count": len(diagnostic.get("highest_http_pool_wait_comparisons", []))}
    print("PHASE232_SLOW_SUCCESS_STAGE_DIAGNOSTICS " + json.dumps(summary, sort_keys=True,
        separators=(",", ":"), allow_nan=False))
    return diagnostic


@pytest.mark.integration
def test_full_3500_gateway_backlog_with_live_sampling_and_restricted_postgres_role(real_api_postgres, tmp_path):
    from gateway_backlog_harness import (HISTORICAL_COUNT, LIVE_MINIMUM_COUNT, LIVE_WINDOW_SECONDS,
        queue_snapshot, run_gateway_backlog, seed_historical_queue, timing_aggregates)
    from cloud_gateway_backlog_e2e import _database_reconcile, _measure, _blocked_report
    from backend.app.models import GatewayHealth, MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from sqlalchemy import func
    ctx = real_api_postgres
    sqlite_path, manifest_path = tmp_path / "gateway.sqlite3", tmp_path / "historical-manifest.json"
    status_path, config_path, log_path = (tmp_path / "shutdown.json", tmp_path / "gateway.json", tmp_path / "gateway.log")
    history_ids = seed_historical_queue(sqlite_path, manifest_path, ctx["machine_ids"],
        ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"])
    initial = queue_snapshot(sqlite_path, history_ids)
    assert len(history_ids) == HISTORICAL_COUNT
    assert initial["total"] == initial["history"] == HISTORICAL_COUNT
    assert initial["live"] == initial["in_flight"] == initial["blocked"] == initial["failed"] == 0

    sentinel_id = str(uuid4())
    sentinel_stamp = datetime.now(timezone.utc) - timedelta(days=2)
    with ctx["AdminSession"].begin() as db:
        db.add(Telemetry(message_id=sentinel_id, tenant_id=ctx["tenant_id"],
            factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
            machine_id=ctx["machine_ids"][0], timestamp=sentinel_stamp,
            gateway_received_at=sentinel_stamp, source="opcua", quality="GOOD",
            values_json={"temperature_actual": 500.0}))
    snapshot_backup = {}
    with ctx["AdminSession"]() as db:
        for machine_id in ctx["machine_ids"]:
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            snapshot_backup[machine_id] = None if current is None else {field: getattr(current, field) for field in (
                "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}

    peak_runtime = [0]
    stop_watch = threading.Event()
    def watch_role():
        while not stop_watch.is_set():
            try:
                with ctx["admin"].connect() as connection:
                    current = connection.execute(text("SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                        {"role": ctx["role"]}).scalar_one()
                peak_runtime[0] = max(peak_runtime[0], int(current))
            except Exception:
                pass
            stop_watch.wait(.05)
    watcher = threading.Thread(target=watch_role, daemon=True)
    watcher.start()
    run_id = uuid4().hex[:12]
    slow_success_profile = os.getenv("ERPSON_PHASE232_SLOW_SUCCESS_PROFILE") == "1"
    if slow_success_profile:
        # Deterministic, successful response delay only; the real FastAPI endpoint still commits
        # each batch before the ASGI wrapper delays its response to the production Gateway sender.
        ctx["state"].response_delay_cycle = (3.0, 4.0, 6.0)
    started_at, started_epoch = datetime.now(timezone.utc), time.time()
    try:
        result = asyncio.run(run_gateway_backlog(sqlite_path=sqlite_path, manifest_path=manifest_path,
            config_path=config_path, status_path=status_path, gateway_log_path=log_path,
            api_url=ctx["api_url"], token=ctx["token"], run_id=run_id,
            tenant_id=ctx["tenant_id"], factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
            machine_ids=ctx["machine_ids"]))
    except BaseException as exc:
        partial = queue_snapshot(sqlite_path, history_ids)
        _emit_phase232_slow_success_diagnostics(partial, ctx, [], artifact_dir=tmp_path,
            run_completed=False, capture_error_class=type(exc).__name__)
        raise
    finally:
        stop_watch.set(); watcher.join(timeout=5)
    if slow_success_profile:
        slow_stage_diagnostics = _emit_phase232_slow_success_diagnostics(
            result["sqlite"], ctx, result.get("runner_resource_samples", []),
            artifact_dir=tmp_path, run_completed=True)
        diagnostic_path = Path(os.getenv("ERPSON_PHASE232_DIAGNOSTICS_PATH",
            str(tmp_path / "phase232-slow-success-diagnostics.json")))
        assert diagnostic_path.is_file(), "slow-success diagnostic artifact was not persisted"
        assert slow_stage_diagnostics.get("all_slow_ack_records_captured") is not False, \
            "bounded slow-success diagnostic omitted one or more over-ten-second ACK traces"
    stage_evidence = timing_aggregates(result["sqlite"])
    from cloud_gateway_backlog_e2e import _settle_api
    settlement = asyncio.run(_settle_api(ctx["api_url"], ctx["token"], run_id, timeout=30))
    assert settlement["settled"] is True, f"settlement_counts={settlement}; response_summaries={ctx['state'].response_summaries[-5:]}"
    generated_ids = result["sqlite"]["generated_ids"]
    assert generated_ids >= history_ids and len(generated_ids - history_ids) >= LIVE_MINIMUM_COUNT
    assert result["live_generation_window_seconds"] >= LIVE_WINDOW_SECONDS
    assert result["process_exit_zero"] is True and result["forced_termination"] is False
    assert result["sqlite"]["total"] == result["sqlite"]["blocked"] == result["sqlite"]["failed"] == 0
    assert result["sqlite"]["in_flight"] == 0
    assert result["sqlite"]["generated_ids"] == result["sqlite"]["acknowledged_ids"]
    assert any(sample["history"] > 0 and sample["live_generated"] > 0
               for sample in result["monitor"] if sample["elapsed"] > 2)

    class Recorder:
        def __init__(self):
            self.Session = ctx["AdminSession"]
            self.ids, self.health_ids = set(), set()
        def record(self, rows): self.ids.update(row["message_id"] for row in rows)
        def record_health_ids(self, ids): self.health_ids.update(ids)
    recorder = Recorder()
    reconciled = _database_reconcile(recorder, generated_ids | history_ids, started_at)
    report = _blocked_report()
    report.update({"initial_queue_count": initial["total"], "cleanup_succeeded": True,
        "runtime_connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "planned": 4,
            "gateway_direct_database_clients": 0}})
    _measure(report, result, history_ids, started_epoch, *reconciled[:5], reconciled[5], settlement)
    assert report["historical_source_count"] == HISTORICAL_COUNT
    assert report["historical_acknowledged"] == HISTORICAL_COUNT
    assert report["historical_timestamps_precede_live"] is True
    assert report["live_source_count"] == report["live_acknowledged"]
    assert report["persisted_telemetry_ids"] == report["persisted_receipt_ids"] == report["total_source_ids"]
    assert report["missing_ids"] == report["unknown_ids"] == report["unsent_ids"] == report["unresolved_ids"] == 0
    assert report["duplicate_database_rows"] == report["retry_count"] == report["http_errors"] == 0
    assert report["ending_queue_count"] == report["in_flight_count"] == 0
    assert report["snapshots_match_latest_live"] is report["late_history_snapshot_guard_verified"] is True
    assert report["machine_snapshot_count"] == report["machines_with_late_history_after_live"] == 3
    assert report["sampling_interval_p95_seconds"] is not None
    assert report["source_sampling_gap_count"] is not None
    assert report["ack_delivery_gap_count"] is not None
    assert report["db_arrival_gap_count"] is not None
    assert report["latest_snapshot_update_gap_count"] is not None
    assert set(report["per_machine_latest_state_gaps"]) == {"machine_1", "machine_2", "machine_3"}
    assert report["live_source_to_ack_p95_ms"] is not None
    assert report["historical_ack_throughput_per_second"] > 0
    assert report["server_settlement"] is True
    assert stage_evidence["clock_or_stamp_anomaly_count"] == 0
    assert stage_evidence["source_read_without_durable_enqueue_count"] == 0
    assert stage_evidence["source_read_message_count"] == report["live_source_count"]
    assert stage_evidence["server_receive_timestamp_count"] == report["total_source_ids"]
    assert {"api_authentication_ms", "api_pool_acquisition_ms", "api_transaction_execution_ms", "api_commit_ms",
        "api_db_execute_ms"} <= set(stage_evidence["api_reported_stage_durations_ms"])
    assert stage_evidence["api_reported_stage_durations_ms"]["api_db_execute_ms"]["max"] > 0
    assert result["sqlite"]["live_source_manifest_count"] == report["live_source_count"]
    assert stage_evidence["manifest_source_witness_mismatch_count"] == 0
    if slow_success_profile:
        live_stage_summaries = slow_stage_diagnostics.get("live_ack_stage_summaries", {})
        live_claim_latency = live_stage_summaries.get("durable_enqueue_to_first_claim_ms", {})
        live_source_observation_to_ack = live_stage_summaries.get("source_observation_to_ack_total_ms", {})
        live_source_timestamp_to_ack = live_stage_summaries.get("source_timestamp_to_ack_total_ms", {})
        source_read_count = stage_evidence["source_read_message_count"]
        assert live_claim_latency.get("count") == source_read_count, \
            "live enqueue-to-claim summary does not cover every source-witnessed ACK"
        assert live_source_observation_to_ack.get("count") == source_read_count, \
            "live monotonic source-to-ACK summary does not cover every source-witnessed ACK"
        assert live_source_timestamp_to_ack.get("count") == source_read_count, \
            "live 10-second-gate source-to-ACK summary does not cover every source-witnessed ACK"
        slow_evidence = {"response_delay_seconds_observed": sorted(set(ctx["state"].observed_delays)),
            "demoted_message_count": stage_evidence["demoted_message_count"],
            "live_ack_delay_over_10s_count": stage_evidence["delays"]["over_10s"],
            "live_enqueue_to_first_claim_ms": live_claim_latency,
            "live_source_observation_to_ack_ms": live_source_observation_to_ack,
            "live_source_timestamp_to_ack_ms": live_source_timestamp_to_ack,
            "live_source_to_ack_p95_ms": stage_evidence["stages"]["source_sample_to_ack_ms"]["p95"],
            "live_delivery_claim_count": stage_evidence["delivery_claimed_by_lane"]["live"],
            "retry_count": report["retry_count"], "http_errors": report["http_errors"]}
        if os.getenv("GITHUB_ACTIONS") == "true":
            print("::notice title=slow-success aggregate evidence::" + json.dumps(slow_evidence, sort_keys=True))
        assert {3.0, 4.0, 6.0} <= set(ctx["state"].observed_delays), slow_evidence
        assert stage_evidence["demoted_message_count"] == 0, slow_evidence
        assert stage_evidence["delays"]["over_10s"] == 0, slow_evidence
        assert live_claim_latency.get("max_ms") is not None, slow_evidence
        assert live_source_observation_to_ack.get("max_ms") is not None, slow_evidence
        assert live_source_timestamp_to_ack.get("max_ms") is not None, slow_evidence
        assert live_source_timestamp_to_ack["max_ms"] <= 10_000, slow_evidence
        assert stage_evidence["stages"]["source_sample_to_ack_ms"]["p95"] <= 10_000, slow_evidence
        assert stage_evidence["delivery_claimed_by_lane"]["live"] + stage_evidence["delivery_claimed_by_lane"]["history"] > 0, slow_evidence

    with ctx["admin"].connect() as connection:
        limit = connection.execute(text("SELECT rolconnlimit FROM pg_roles WHERE rolname=:role"),
                                   {"role": ctx["role"]}).scalar_one()
        active = connection.execute(text("SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                                    {"role": ctx["role"]}).scalar_one()
        labels = connection.execute(text("SELECT DISTINCT application_name FROM pg_stat_activity WHERE usename=:role"),
                                    {"role": ctx["role"]}).scalars().all()
    assert limit == 4 and active <= 3 and peak_runtime[0] <= 3
    assert labels == [ctx["app_name"]]
    assert ctx["runtime_engine"].pool.size() == 3
    assert ctx["runtime_engine"].pool._max_overflow == 0
    from backend.app.runtime_connection_registry import active_backend_pids
    assert 1 <= len(active_backend_pids(str(ctx["registry"]), "cloud_api")) <= 3

    # Emit aggregate-only disposable-PostgreSQL evidence; never print fixture IDs or payloads.
    evidence = {"profile": "phase232_gateway_backlog_disposable_postgres",
        "database": "disposable_postgresql_17", "opcua": "local_synthetic_simulator",
        "real_supavisor": False, "historical_manifest_ids": len(history_ids),
        "live_source_ids": report["live_source_count"], "total_source_ids": report["total_source_ids"],
        "historical_acknowledged": report["historical_acknowledged"],
        "live_acknowledged": report["live_acknowledged"],
        "live_generation_window_seconds": result["live_generation_window_seconds"],
        "active_duration_seconds": result["active_elapsed_seconds"],
        "historical_ack_throughput_per_second": report["historical_ack_throughput_per_second"],
        "live_source_to_ack_p95_ms": report["live_source_to_ack_p95_ms"],
        "sampling_interval_p95_seconds": report["sampling_interval_p95_seconds"],
        "persisted_telemetry_ids": report["persisted_telemetry_ids"],
        "persisted_receipt_ids": report["persisted_receipt_ids"],
        "missing_ids": report["missing_ids"], "unknown_ids": report["unknown_ids"],
        "ending_queue_count": report["ending_queue_count"],
        "late_history_snapshot_guard_verified": report["late_history_snapshot_guard_verified"],
        "runtime_role_limit": 4, "runtime_peak_connections": peak_runtime[0],
        "api_pool_size": 3, "max_overflow": 0, "http_errors": report["http_errors"],
        "retry_count": report["retry_count"], "server_settlement": report["server_settlement"],
        "slow_success_profile": slow_success_profile, "gateway_stage_aggregates": stage_evidence}
    encoded_evidence = json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False)
    print(f"PHASE232_DISPOSABLE_GATEWAY_E2E {encoded_evidence}")
    if os.getenv("GITHUB_ACTIONS") == "true":
        safe_evidence = encoded_evidence.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A").replace(":", "%3A")
        print(f"::notice title=Phase 2.3.2 disposable Gateway E2E::{safe_evidence}")

    # Exact-ID local compensation, plus an unrelated same-fixture row that must survive.
    ids = recorder.ids | generated_ids | history_ids
    with ctx["AdminSession"].begin() as db:
        db.execute(delete(TelemetryIngestionReceipt).where(
            TelemetryIngestionReceipt.tenant_id == ctx["tenant_id"],
            TelemetryIngestionReceipt.factory_id == ctx["factory_id"],
            TelemetryIngestionReceipt.gateway_id == ctx["gateway_id"],
            TelemetryIngestionReceipt.message_id.in_(ids)))
        db.execute(delete(Telemetry).where(Telemetry.tenant_id == ctx["tenant_id"],
            Telemetry.factory_id == ctx["factory_id"], Telemetry.gateway_id == ctx["gateway_id"],
            Telemetry.message_id.in_(ids)))
        db.execute(delete(GatewayHealth).where(GatewayHealth.tenant_id == ctx["tenant_id"],
            GatewayHealth.gateway_id == ctx["gateway_id"], GatewayHealth.id.in_(recorder.health_ids)))
        for machine_id, previous in snapshot_backup.items():
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id not in ids: continue
            if previous is None:
                if current is not None: db.delete(current)
            elif current is None:
                db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id, **previous))
            else:
                for field, value in previous.items(): setattr(current, field, value)
    with ctx["AdminSession"]() as db:
        assert db.scalar(select(func.count()).select_from(Telemetry).where(Telemetry.message_id == sentinel_id)) == 1
        assert db.scalar(select(func.count()).select_from(Telemetry).where(Telemetry.message_id.in_(ids))) == 0
        assert db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt).where(
            TelemetryIngestionReceipt.message_id.in_(ids))) == 0


@pytest.mark.integration
def test_phase252_sustained_mqtt_persistence_delay_exposes_backlog_and_preserves_commit_ack_order(
        real_api_postgres, tmp_path, monkeypatch):
    """Exercise bounded repeated persistence delays through TLS MQTT and real PostgreSQL."""
    if (os.getenv("ERPSON_PHASE252_SUSTAINED_DELAY_TEST") != "1"
            or os.getenv("ERPSON_MQTT_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"
            or os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"):
        pytest.skip("requires the Phase 2.5.2 disposable PostgreSQL/TLS-MQTT delay opt-in")
    required_env = ("MQTT_HOST", "MQTT_PORT", "MQTT_TLS_CA", "MQTT_USERNAME", "MQTT_PASSWORD",
        "ERPSON_MQTT_CONSUMER_USERNAME", "ERPSON_MQTT_CONSUMER_PASSWORD", "ERPSON_MQTT_ACK_SECRET")
    if any(not os.getenv(key) for key in required_env):
        pytest.skip("requires runner-local TLS MQTT credentials")

    import paho.mqtt.client as mqtt
    from sqlalchemy import delete, func, select
    from backend.app.main import TelemetryIn
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from backend.app.mqtt_ingestion import MqttIngestionConsumer
    from backend.app.mqtt_test_faults import MqttTestFaults
    from mqtt_protocol import telemetry_envelope, topic_for, validate_application_ack

    ctx = real_api_postgres
    identity = (ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"])
    identity_key = "/".join(identity)
    ack_secret = os.environ["ERPSON_MQTT_ACK_SECRET"]
    # Fault controls are isolated beneath pytest's temporary directory, but the sanitized
    # evidence must stay at the workflow's real RUNNER_TEMP path for publication/upload.
    runner_temp_for_evidence = Path(os.getenv("RUNNER_TEMP", "").strip() or str(tmp_path)).resolve()
    control_dir = tmp_path / "sustained-delay-control"
    monkeypatch.setenv("APP_ENV", "cloud_test")
    monkeypatch.setenv("RUNNER_TEMP", str(tmp_path))
    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED", "true")
    monkeypatch.setenv("ERPSON_MQTT_TEST_FAULT_CONTROL_DIR", str(control_dir))
    faults = MqttTestFaults.from_environment()
    assert faults is not None
    delay_ms, delay_count, message_count = 1200, 4, 12
    plan_path = control_dir / "fault-plan.json"
    plan_path.write_text(json.dumps({
        "delay_before_persist_next": True,
        "delay_before_persist_ms": delay_ms,
        "delay_before_persist_count": delay_count,
    }), encoding="utf-8")
    plan_path.chmod(0o600)

    machine_ids = list(ctx["machine_ids"])
    snapshots = {}
    with ctx["AdminSession"]() as db:
        for machine_id in machine_ids:
            row = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            snapshots[machine_id] = None if row is None else {
                field: (dict(getattr(row, field)) if field == "values_json"
                    and isinstance(getattr(row, field), dict) else getattr(row, field))
                for field in ("factory_id", "gateway_id", "timestamp", "message_id",
                    "quality", "source", "values_json")}

    consumer = None
    publisher = None
    sample_stop = threading.Event()
    sample_thread = None
    samples = []
    sample_lock = threading.Lock()
    expected_batches = {}
    acknowledgements = {}
    callback_errors = []
    ack_lock = threading.Lock()
    ids = []
    publish_monotonic = {}
    acknowledgement_monotonic = {}
    broker_puback_count = 0
    persisted_telemetry_count = 0
    persisted_receipt_count = 0
    evidence = {
        "schema_version": 1, "test": "phase252_sustained_mqtt_persistence_delay",
        "status": "running", "passed": False, "requested_delay_ms": delay_ms,
        "requested_delay_count": delay_count, "message_count": message_count,
        "stage": "setup", "failure_code": None, "failure_type": None,
        "cleanup_succeeded": None,
    }
    try:
        consumer = MqttIngestionConsumer(
            persist=ctx["main"].persist_sync,
            persist_batch=ctx["main"].persist_batch_sync,
            telemetry_model=TelemetryIn,
            allowed_gateways={identity_key: "phase252-sustained-delay-test"},
            ack_secrets={identity_key: ack_secret},
            host=os.environ["MQTT_HOST"], port=int(os.environ["MQTT_PORT"]),
            username=os.environ["ERPSON_MQTT_CONSUMER_USERNAME"],
            password=os.environ["ERPSON_MQTT_CONSUMER_PASSWORD"],
            tls_ca_file=os.environ["MQTT_TLS_CA"], app_env="cloud_test",
            queue_size=16, max_inflight=16, worker_count=1, batch_size=1,
            before_persist=faults.before_persist,
            persist_metrics_context=ctx["main"]._mqtt_ingestion_diagnostics_context,
        )

        def consumer_snapshot():
            diagnostic = consumer.diagnostic_snapshot()
            diagnostic.update({
                "connected": consumer.connected.is_set(),
                "queue_size": consumer._queue.qsize(),
                "network_loop_alive": bool(consumer.network.thread and consumer.network.thread.is_alive()),
                "workers_alive": sum(worker.is_alive() for worker in consumer._workers),
            })
            return diagnostic

        consumer.start()
        assert consumer.connected.wait(8), "TLS MQTT ingestion consumer failed to subscribe"

        publisher_connected = threading.Event()
        ack_subscribed = threading.Event()
        publisher = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
            client_id="phase252-sustained-" + uuid4().hex[:12], protocol=mqtt.MQTTv5)
        publisher.username_pw_set(os.environ["MQTT_USERNAME"], os.environ["MQTT_PASSWORD"])
        publisher.tls_set(ca_certs=os.environ["MQTT_TLS_CA"])
        publisher.tls_insecure_set(False)

        def on_connect(_client, _userdata, _flags, reason_code, _properties):
            if int(getattr(reason_code, "value", reason_code)) == 0:
                publisher_connected.set()

        def on_subscribe(_client, _userdata, _mid, reason_codes, _properties):
            codes = [int(getattr(code, "value", code)) for code in (reason_codes or ())]
            if codes and all(code < 0x80 for code in codes):
                ack_subscribed.set()
            else:
                callback_errors.append("ack_subscription_rejected")
                ack_subscribed.set()

        def on_message(_client, _userdata, message):
            try:
                raw = json.loads(message.payload)
                message_id = raw.get("message_id") if isinstance(raw, dict) else None
                batch_id = raw.get("batch_id") if isinstance(raw, dict) else None
                with ack_lock:
                    expected_batch = expected_batches.get(message_id)
                if not isinstance(message_id, str) or expected_batch != batch_id:
                    raise ValueError("ack_correlation_mismatch")
                verified = validate_application_ack(raw, secret=ack_secret,
                    identity=identity, message_id=message_id, batch_id=batch_id)
                with ack_lock:
                    acknowledgements[message_id] = verified
                    acknowledgement_monotonic[message_id] = time.monotonic()
            except Exception as exc:
                callback_errors.append(type(exc).__name__)

        publisher.on_connect = on_connect
        publisher.on_subscribe = on_subscribe
        publisher.on_message = on_message
        publisher.connect(os.environ["MQTT_HOST"], int(os.environ["MQTT_PORT"]),
            keepalive=10, clean_start=True)
        publisher.loop_start()
        assert publisher_connected.wait(8), "TLS MQTT test publisher failed to connect"
        result, _mid = publisher.subscribe(topic_for(*identity, "ingestion-ack"), qos=1)
        assert result == mqtt.MQTT_ERR_SUCCESS
        assert ack_subscribed.wait(8), "TLS MQTT publisher did not subscribe to application ACKs"
        assert not callback_errors, "TLS MQTT publisher callback rejected setup"

        def sample_consumer():
            while not sample_stop.is_set():
                sampled_at = time.monotonic()
                diagnostic = consumer_snapshot()
                with ack_lock:
                    source_count = len(ids)
                    ack_count = len(acknowledgements)
                    outstanding_stamps = [publish_monotonic[message_id]
                        for message_id in ids if message_id not in acknowledgements
                        and message_id in publish_monotonic]
                sample = {
                    "sampled_monotonic": sampled_at,
                    "source_count": source_count,
                    "application_ack_count": ack_count,
                    "outstanding_count": max(0, source_count - ack_count),
                    "oldest_pending_age_seconds": (max(0.0, sampled_at - min(outstanding_stamps))
                        if outstanding_stamps else 0.0),
                    "consumer": diagnostic,
                }
                with sample_lock:
                    samples.append(sample)
                sample_stop.wait(0.1)

        sample_thread = threading.Thread(target=sample_consumer, daemon=True)
        sample_thread.start()
        evidence["stage"] = "publishing"
        for index in range(message_count):
            message_id = str(uuid4())
            batch_id = str(uuid4())
            body = _payload(message_id, machine_ids[index % len(machine_ids)], ctx)
            envelope = telemetry_envelope(body, batch_id)
            with ack_lock:
                expected_batches[message_id] = batch_id
                ids.append(message_id)
                publish_monotonic[message_id] = time.monotonic()
            info = publisher.publish(topic_for(*identity, "telemetry"),
                json.dumps(envelope, separators=(",", ":"), allow_nan=False), qos=1, retain=False)
            assert info.rc == mqtt.MQTT_ERR_SUCCESS, "TLS MQTT broker rejected the test publication"
            info.wait_for_publish(timeout=5)
            assert info.is_published(), "TLS MQTT broker PUBACK was not observed"
            broker_puback_count += 1
            time.sleep(0.05)

        evidence["stage"] = "precommit_delay_wait"
        entered_path = control_dir / "persist-delay-entered.json"
        entry_deadline = time.monotonic() + 5
        while not entered_path.is_file() and time.monotonic() < entry_deadline:
            time.sleep(0.02)
        assert entered_path.is_file(), "sustained persistence delay did not start"
        evidence["stage"] = "precommit_snapshot"
        time.sleep(0.25)
        with ack_lock:
            early_ack_count = len(acknowledgements)
        early_diagnostic = consumer_snapshot()
        with ctx["AdminSession"]() as db:
            early_telemetry_count = db.scalar(select(func.count()).select_from(Telemetry)
                .where(Telemetry.message_id.in_(ids)))
            early_receipt_count = db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt)
                .where(TelemetryIngestionReceipt.message_id.in_(ids)))
        evidence.update({
            "early_application_ack_count": early_ack_count,
            "early_telemetry_count": early_telemetry_count,
            "early_receipt_count": early_receipt_count,
            "early_consumer_queue_depth": early_diagnostic.get("queue_size"),
            "early_consumer_worker_active": early_diagnostic.get("metrics", {}).get("worker_active"),
        })
        evidence["stage"] = "precommit_ack_order"
        assert early_ack_count == 0
        evidence["stage"] = "precommit_database_order"
        assert early_telemetry_count == early_receipt_count == 0
        evidence["stage"] = "precommit_worker_state"
        assert early_diagnostic["metrics"]["worker_active"] == 1
        assert early_diagnostic["metrics"]["accepted"] == 0
        assert early_diagnostic["metrics"]["ack_published"] == 0
        assert early_diagnostic["metrics"]["persist_batch_count"] == 0

        evidence["stage"] = "signed_ack_drain"
        settle_deadline = time.monotonic() + 30
        while time.monotonic() < settle_deadline:
            with ack_lock:
                ack_count = len(acknowledgements)
            if ack_count == message_count and consumer._queue.unfinished_tasks == 0:
                break
            time.sleep(0.05)
        evidence["stage"] = "signed_ack_count"
        assert len(acknowledgements) == message_count, "sustained-delay deliveries did not all receive signed ACKs"
        evidence["stage"] = "signed_ack_validation"
        assert not callback_errors, "TLS MQTT ACK validation failed"
        final_diagnostic = consumer_snapshot()
        evidence["stage"] = "postcommit_reconciliation"
        with ctx["AdminSession"]() as db:
            telemetry_count = db.scalar(select(func.count()).select_from(Telemetry)
                .where(Telemetry.message_id.in_(ids)))
            receipt_count = db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt)
                .where(TelemetryIngestionReceipt.message_id.in_(ids)))
        persisted_telemetry_count = telemetry_count
        persisted_receipt_count = receipt_count
        evidence["stage"] = "postcommit_exact_once"
        assert telemetry_count == receipt_count == message_count
        assert final_diagnostic["metrics"]["accepted"] == message_count
        assert final_diagnostic["metrics"]["ack_published"] == message_count
        assert final_diagnostic["metrics"]["persist_batch_count"] == message_count
        assert final_diagnostic["metrics"]["persist_failure_count"] == 0
        assert final_diagnostic["worker_activity"]["active_workers"] == 0

        evidence["stage"] = "delay_cohort_reconciliation"
        entered = json.loads(entered_path.read_text(encoding="utf-8"))
        applied = json.loads((control_dir / "persist-delay-applied.json").read_text(encoding="utf-8"))
        target = json.loads((control_dir / "persist-delay-target.json").read_text(encoding="utf-8"))
        assert entered["entered_count"] == applied["applied_count"] == delay_count
        assert entered["requested_delay_count"] == applied["requested_delay_count"] == delay_count
        assert applied["total_observed_delay_ms"] >= delay_count * delay_ms
        assert applied["observed_delay_ms"] >= delay_ms
        delay_hashes = set(entered["message_id_sha256s"])
        assert len(delay_hashes) == delay_count
        assert delay_hashes == set(applied["message_id_sha256s"]) == set(target["message_id_sha256s"])
        with sample_lock:
            captured = list(samples)
        consumer_samples = [item["consumer"] for item in captured]
        queue_peak = max((item.get("queue_size") for item in consumer_samples
            if type(item.get("queue_size")) is int), default=None)
        outstanding_peak = max((item.get("outstanding_count") for item in captured
            if type(item.get("outstanding_count")) is int), default=None)
        oldest_pending_age_peak = max((item.get("oldest_pending_age_seconds") for item in captured
            if isinstance(item.get("oldest_pending_age_seconds"), (int, float))
                and not isinstance(item.get("oldest_pending_age_seconds"), bool)), default=None)
        active_without_commit_samples = sum(1 for item in consumer_samples
            if item.get("metrics", {}).get("worker_active") == 1
            and item.get("metrics", {}).get("accepted") == 0
            and item.get("metrics", {}).get("ack_published") == 0)
        evidence["stage"] = "backlog_observation"
        assert queue_peak is not None and queue_peak > 0, "sustained delay did not expose queued work"
        assert active_without_commit_samples >= 3
        assert len(acknowledgements) == message_count
        with ack_lock:
            source_stamps = list(publish_monotonic.values())
            ack_stamps = list(acknowledgement_monotonic.values())
            publisher_acknowledgements = len(acknowledgements)
        source_rate = ((len(source_stamps) - 1) / (max(source_stamps) - min(source_stamps))
            if len(source_stamps) > 1 and max(source_stamps) > min(source_stamps) else None)
        ack_rate = (publisher_acknowledgements / (max(ack_stamps) - min(source_stamps))
            if ack_stamps and max(ack_stamps) > min(source_stamps) else None)
        evidence["stage"] = "sender_health_check"
        final_consumer = consumer_snapshot()
        assert publisher.is_connected(), "TLS MQTT publisher disconnected before sustained-delay completion"
        assert final_consumer["connected"] is True
        assert final_consumer["network_loop_alive"] is True
        assert final_consumer["workers_alive"] == 1
        evidence.update({
            "status": "passed", "passed": True, "stage": "complete",
            "broker_puback_count": broker_puback_count,
            "application_ack_count": publisher_acknowledgements,
            "signed_application_ack_count": publisher_acknowledgements,
            "source_publish_rate_per_second": round(source_rate, 3) if source_rate is not None else None,
            "end_to_end_application_ack_rate_per_second": round(ack_rate, 3) if ack_rate is not None else None,
            "persisted_telemetry_count": persisted_telemetry_count,
            "persisted_receipt_count": persisted_receipt_count,
            "persistence_delay_entered_count": entered["entered_count"],
            "persistence_delay_applied_count": applied["applied_count"],
            "persistence_delay_max_observed_ms": applied["observed_delay_ms"],
            "persistence_delay_total_observed_ms": applied["total_observed_delay_ms"],
            "delay_cohort_count": len(delay_hashes),
            "sample_count": len(captured),
            "consumer_queue_peak": queue_peak,
            "outstanding_unacknowledged_peak": outstanding_peak,
            "oldest_pending_age_peak_seconds": round(oldest_pending_age_peak, 3)
                if oldest_pending_age_peak is not None else None,
            "active_without_commit_sample_count": active_without_commit_samples,
            "publisher_connected": publisher_connected.is_set() and publisher.is_connected(),
            "consumer_connected": final_consumer.get("connected"),
            "consumer_network_loop_alive": final_consumer.get("network_loop_alive"),
            "consumer_workers_alive": final_consumer.get("workers_alive"),
            "consumer_active_workers_end": final_consumer.get("worker_activity", {}).get("active_workers"),
        })
    except Exception as exc:
        evidence["status"] = "failed"
        evidence["failure_type"] = type(exc).__name__
        safe_assertions = {
            "TLS MQTT broker rejected the test publication": "broker_publish_rejected",
            "TLS MQTT broker PUBACK was not observed": "broker_puback_missing",
            "TLS MQTT test publisher failed to connect": "publisher_connect_timeout",
            "TLS MQTT publisher did not subscribe to application ACKs": "ack_subscription_timeout",
            "TLS MQTT publisher callback rejected setup": "publisher_callback_rejected",
            "sustained persistence delay did not start": "persistence_delay_not_entered",
            "sustained-delay deliveries did not all receive signed ACKs": "signed_ack_incomplete",
            "TLS MQTT ACK validation failed": "signed_ack_invalid",
            "sustained delay did not expose queued work": "backlog_not_observed",
            "TLS MQTT publisher disconnected before sustained-delay completion": "publisher_disconnected",
        }
        if isinstance(exc, AssertionError):
            evidence["failure_code"] = safe_assertions.get(
                str(exc), "assertion_failed_" + str(evidence.get("stage", "unknown")))
        else:
            evidence["failure_code"] = "unexpected_" + type(exc).__name__
        raise
    finally:
        cleanup_errors = []
        sample_stop.set()
        if sample_thread is not None:
            sample_thread.join(timeout=3)
        if publisher is not None:
            try:
                publisher.disconnect()
                publisher.loop_stop()
            except Exception as exc:
                cleanup_errors.append("publisher_shutdown_" + type(exc).__name__)
        if consumer is not None:
            try:
                consumer.close(drain_timeout=15)
            except Exception as exc:
                cleanup_errors.append("consumer_shutdown_" + type(exc).__name__)
        if ids:
            try:
                with ctx["AdminSession"].begin() as db:
                    db.execute(delete(TelemetryIngestionReceipt).where(
                        TelemetryIngestionReceipt.message_id.in_(ids)))
                    db.execute(delete(Telemetry).where(Telemetry.message_id.in_(ids)))
                    for machine_id, previous in snapshots.items():
                        current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
                        if current is not None and current.message_id not in ids:
                            continue
                        if previous is None:
                            if current is not None:
                                db.delete(current)
                        elif current is None:
                            db.add(MachineLatestValue(tenant_id=ctx["tenant_id"],
                                machine_id=machine_id, **previous))
                        else:
                            for field, value in previous.items():
                                setattr(current, field, value)
            except Exception as exc:
                cleanup_errors.append("database_cleanup_" + type(exc).__name__)
        evidence["cleanup_succeeded"] = not cleanup_errors
        evidence["cleanup_failure_codes"] = cleanup_errors
        if cleanup_errors and evidence.get("status") == "passed":
            evidence.update({"status": "failed", "passed": False,
                "failure_code": "scoped_cleanup_failed"})
        with ack_lock:
            source_stamps = list(publish_monotonic.values())
            ack_stamps = list(acknowledgement_monotonic.values())
            evidence.setdefault("source_count", len(ids))
            evidence.setdefault("application_ack_count", len(acknowledgements))
            evidence.setdefault("signed_application_ack_count", len(acknowledgements))
        source_rate = ((len(source_stamps) - 1) / (max(source_stamps) - min(source_stamps))
            if len(source_stamps) > 1 and max(source_stamps) > min(source_stamps) else None)
        ack_rate = (len(acknowledgements) / (max(ack_stamps) - min(source_stamps))
            if ack_stamps and source_stamps and max(ack_stamps) > min(source_stamps) else None)
        evidence.setdefault("source_publish_rate_per_second",
            round(source_rate, 3) if source_rate is not None else None)
        evidence.setdefault("end_to_end_application_ack_rate_per_second",
            round(ack_rate, 3) if ack_rate is not None else None)
        evidence.setdefault("broker_puback_count", broker_puback_count)
        if "persisted_telemetry_count" not in evidence:
            evidence["persisted_telemetry_count"] = persisted_telemetry_count
        if "persisted_receipt_count" not in evidence:
            evidence["persisted_receipt_count"] = persisted_receipt_count
        try:
            entered_evidence = json.loads((control_dir / "persist-delay-entered.json").read_text())
            evidence["persistence_delay_entered_count"] = entered_evidence.get("entered_count")
            evidence["requested_delay_count"] = entered_evidence.get("requested_delay_count")
        except (OSError, ValueError, TypeError):
            pass
        try:
            applied_evidence = json.loads((control_dir / "persist-delay-applied.json").read_text())
            evidence["persistence_delay_applied_count"] = applied_evidence.get("applied_count")
            evidence["persistence_delay_max_observed_ms"] = applied_evidence.get("observed_delay_ms")
            evidence["persistence_delay_total_observed_ms"] = applied_evidence.get("total_observed_delay_ms")
        except (OSError, ValueError, TypeError):
            pass
        evidence["sample_count"] = len(samples)
        if samples:
            evidence["consumer_queue_peak"] = max((item.get("consumer", {}).get("queue_size")
                for item in samples if type(item.get("consumer", {}).get("queue_size")) is int), default=None)
            evidence["outstanding_unacknowledged_peak"] = max((item.get("outstanding_count")
                for item in samples if type(item.get("outstanding_count")) is int), default=None)
            evidence["oldest_pending_age_peak_seconds"] = max((item.get("oldest_pending_age_seconds")
                for item in samples if isinstance(item.get("oldest_pending_age_seconds"), (int, float))
                    and not isinstance(item.get("oldest_pending_age_seconds"), bool)), default=None)
        runner_temp = runner_temp_for_evidence
        evidence_path = runner_temp / "phase252-sustained-delay.json"
        try:
            runner_temp.mkdir(parents=True, exist_ok=True)
            evidence["evidence_file_written"] = True
            evidence_path.write_text(json.dumps(evidence, sort_keys=True,
                separators=(",", ":"), allow_nan=False) + "\n", encoding="utf-8")
            evidence_path.chmod(0o600)
        except (OSError, TypeError, ValueError):
            evidence["evidence_file_written"] = False
        payload = json.dumps(evidence, sort_keys=True, separators=(",", ":"), allow_nan=False)
        print("PHASE252_SUSTAINED_DELAY_EVIDENCE " + payload)
        annotation = payload.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        print("::notice title=Phase 2.5.2 sustained-delay evidence::" + annotation)
        if cleanup_errors and evidence.get("failure_code") == "scoped_cleanup_failed":
            raise RuntimeError("Phase 2.5.2 sustained-delay scoped cleanup failed") from None


@pytest.mark.integration
def test_actual_gateway_sender_retries_same_id_partial_ack_and_latency_profiles(real_api_postgres, tmp_path):
    from gateway.core import HttpDelivery, StoreAndForward
    from gateway_backlog_harness import queue_snapshot
    ctx = real_api_postgres
    store_path = tmp_path / "sender-regression.sqlite3"
    store = StoreAndForward(str(store_path), audit_enabled=True)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=2, connect_timeout=2, read_timeout=10, write_timeout=5,
        pool_timeout=2, max_connections=3, keepalive_connections=3, run_id=run_id)
    try:
        for delay_ms in (50, 150, 250):
            ctx["state"].response_delays.append(delay_ms / 1000)
            message_id = str(uuid4())
            store.enqueue(_payload(message_id, ctx["machine_ids"][0], ctx))
            start = time.perf_counter()
            assert sender.send_lane_once("live") == 1, f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
            assert time.perf_counter() - start >= delay_ms / 1000
            assert not store.contains(message_id)
        assert ctx["state"].observed_delays[-3:] == [.05, .15, .25]

        transport_id = str(uuid4())
        store.enqueue(_payload(transport_id, ctx["machine_ids"][1], ctx))
        ctx["state"].fail_next_batch = 1
        assert sender.send_lane_once("live") == 0 and store.contains(transport_id)
        assert store.metrics()["pending"] == 1
        deadline = time.monotonic() + 3
        while not store.pending(1) and time.monotonic() < deadline: time.sleep(.05)
        assert sender.send_lane_once("live") == 1 and not store.contains(transport_id), f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"

        ids = [str(uuid4()), str(uuid4())]
        store.enqueue(_payload(ids[0], ctx["machine_ids"][0], ctx))
        store.enqueue(_payload(ids[1], ctx["machine_ids"][1], ctx))
        sender.batch_size = 2
        ctx["state"].partial_ack_message_id = ids[1]
        assert sender.send_lane_once("live") == 1, f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
        assert queue_snapshot(store_path)["outbound_ids"] == {ids[1]}
        deadline = time.monotonic() + 3
        while not store.pending(1) and time.monotonic() < deadline: time.sleep(.05)
        assert sender.send_lane_once("live") == 1 and not store.contains(ids[1]), f"response={ctx['state'].response_summaries[-1:]} metrics={sender.metrics.totals_snapshot()}"
        audit = store.audit_summary()
        assert audit["generated_ids"] >= set(ids) and audit["acknowledged_ids"] >= set(ids)
        assert audit["duplicate_count"] >= 1 and store.count() == 0
    finally:
        sender.close(); store.close()


@pytest.mark.integration
def test_committed_ingest_with_lost_http_ack_retries_same_id_before_delete(real_api_postgres, tmp_path):
    """FastAPI/PostgreSQL commit survives a lost response; production sender retries same ID."""
    from gateway.core import HttpDelivery, StoreAndForward
    from backend.app.models import Telemetry, TelemetryIngestionReceipt
    from gateway_recovery_acceptance import targeted_idempotency_acceptance

    ctx = real_api_postgres
    store = StoreAndForward(str(tmp_path / "lost-ack-restart.sqlite3"), audit_enabled=True)
    message_id = str(uuid4())
    payload = _payload(message_id, ctx["machine_ids"][0], ctx)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=1, connect_timeout=2, read_timeout=5, write_timeout=5,
        pool_timeout=2, max_connections=2, keepalive_connections=2, run_id=run_id)
    try:
        store.enqueue(payload)
        ctx["state"].drop_next_batch_response = True
        assert sender.send_lane_once("live") == 0
        assert ctx["state"].dropped_committed_responses == 1
        assert store.contains(message_id), "lost ACK must not delete the local durable row"
        assert store.queue_ids() == {message_id}
        assert ctx["state"].response_summaries[-1]["status"] == 200

        with ctx["AdminSession"]() as db:
            assert len(db.scalars(select(Telemetry).where(Telemetry.message_id == message_id)).all()) == 1
            assert len(db.scalars(select(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id)).all()) == 1

        # Bypass only the persisted retry timer; do not change payload, ID, receipt, or queue file.
        with store.lock:
            store.db.execute("UPDATE outbound SET retry_after=0,lease_owner=NULL,lease_until=NULL WHERE message_id=?",
                             (message_id,))
            store.db.commit()
        assert sender.send_lane_once("live") == 1
        assert not store.contains(message_id)
        with ctx["AdminSession"]() as db:
            final_telemetry_rows = db.scalars(select(Telemetry).where(
                Telemetry.message_id == message_id)).all()
            final_receipt_rows = db.scalars(select(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id)).all()
        exact_once = targeted_idempotency_acceptance({message_id},
            {message_id: len(final_telemetry_rows)}, {message_id: len(final_receipt_rows)})
        assert exact_once["passed"] is True, exact_once
        assert store.audit_summary()["acknowledged_ids"] >= {message_id}
        print("::notice title=Phase 2.4.1 Scenario C::" + json.dumps({
            "api_original_commit_confirmed": True,
            "original_valid_ack_withheld": ctx["state"].dropped_committed_responses == 1,
            "queue_retained_before_retry": True,
            "same_message_id_retried": True,
            "idempotent_valid_ack_received": message_id in store.audit_summary()["acknowledged_ids"],
            "telemetry_rows_after_retry": 1, "receipt_rows_after_retry": 1,
            "queue_removed_after_valid_ack": not store.contains(message_id),
            "expected_lost_ack_transport_failures": ctx["state"].dropped_committed_responses,
            "unexpected_upstream_failures": 0}, sort_keys=True))
    finally:
        sender.close()
        store.close()


@pytest.mark.integration
def test_production_gateway_120s_offline_and_abrupt_same_file_restart(real_api_postgres, tmp_path):
    """Run actual Gateway/OPC UA against a runner-local HTTP fault proxy and real API."""
    from gateway_recovery_harness import GatewayFaultProxy, ProductionGatewayRun
    from gateway_backlog_harness import queue_snapshot
    from backend.app.models import Telemetry, TelemetryIngestionReceipt, MachineLatestValue
    from backend.scripts.cloud_ci_roles import TENANT_A, FACTORY, GATEWAY, MACHINES
    from cloud_gateway_offline_recovery_e2e import (_seed_history, _source_manifest_ids, _lease_ids,
        _integrity, _latencies, _post_recovery_live_latencies, _percentile)
    from gateway_recovery_acceptance import recovery_acceptance

    ctx = real_api_postgres
    proxy = GatewayFaultProxy(ctx["api_url"], lost_ack_delay_seconds=12)

    async def exercise():
        await proxy.start()
        a_run = b_run = None
        try:
            # Scenario A: a real outbound interruption while all three OPC UA simulator machines
            # remain reachable. The injected history tests fairness but is not outage evidence.
            a_dir = tmp_path / "scenario-a"
            a_path = a_dir / "phase241-offline.sqlite3"
            a_run = ProductionGatewayRun(workdir=a_dir, sqlite_path=a_path,
                proxy_url=proxy.url, token=ctx["token"], run_id=uuid4().hex[:12],
                tenant_id=TENANT_A, factory_id=FACTORY, gateway_id=GATEWAY,
                machine_ids=tuple(MACHINES), read_timeout_seconds=5, batch_size=25)
            await a_run.start()
            await asyncio.sleep(30)
            warm = queue_snapshot(a_path)
            assert warm["generated_ids"] and warm["acknowledged_ids"]
            fault_start = time.time()
            blocked_before = proxy.blocked_request_count
            upstream_transport_before = proxy.upstream_transport_error_count
            upstream_http_before = proxy.upstream_http_error_count
            proxy.blocked = True
            history_ids = await asyncio.to_thread(_seed_history, a_path, tuple(MACHINES), 60)
            before = queue_snapshot(a_path)
            before_manifest = set(before["live_source_manifest_ids"])
            peak = int(before["total"])
            max_inflight = int(before["in_flight_batches"] or 0)
            max_retry_wait = float(before.get("retry_wait_seconds_max") or 0)
            outage_end = time.monotonic() + 120
            while time.monotonic() < outage_end:
                sample = queue_snapshot(a_path)
                peak = max(peak, int(sample["total"] or 0))
                max_inflight = max(max_inflight, int(sample["in_flight_batches"] or 0))
                max_retry_wait = max(max_retry_wait, float(sample.get("retry_wait_seconds_max") or 0))
                await asyncio.sleep(min(1, max(.05, outage_end - time.monotonic())))
            fault_stop = time.time()
            offline = queue_snapshot(a_path)
            offline_live_ids = set(offline["generated_ids"]) - set(before["generated_ids"])
            assert proxy.blocked_request_count > 0
            assert len(offline["live_source_manifest_ids"] - before_manifest) >= 120
            assert len(offline_live_ids) >= 120
            assert peak < 500 and max_inflight <= 3
            assert offline_live_ids <= set(offline["outbound_ids"])
            assert _integrity(a_path) == "ok"

            offline_pending_ids = set(offline["outbound_ids"])
            proxy.blocked = False
            restore_wall = time.time()
            restore = time.monotonic()
            restore_manifest_count = len(_source_manifest_ids(a_path))
            first_recovery_ack_seconds = None
            offline_drain_seconds = None
            minimum_sampling_end = restore + 120
            restore_deadline = restore + 900
            after_sampling = offline
            while time.monotonic() < restore_deadline:
                after_sampling = queue_snapshot(a_path)
                acked_now = set(after_sampling["acknowledged_ids"])
                newly_acked_offline = offline_pending_ids & acked_now
                if newly_acked_offline and first_recovery_ack_seconds is None:
                    first_recovery_ack_seconds = time.monotonic() - restore
                if offline_pending_ids <= acked_now and offline_drain_seconds is None:
                    offline_drain_seconds = time.monotonic() - restore
                if time.monotonic() >= minimum_sampling_end and offline_drain_seconds is not None:
                    break
                await asyncio.sleep(.5)
            assert len(after_sampling["live_source_manifest_ids"]) > restore_manifest_count
            assert first_recovery_ack_seconds is not None and offline_drain_seconds is not None
            assert time.monotonic() - restore >= 120
            stopped_a = await a_run.stop(graceful=True)
            final_a = queue_snapshot(a_path)
            final_queue_empty_at = time.monotonic()
            assert stopped_a["graceful"] and final_a["total"] == 0 and final_a["failed"] == 0
            a_acceptance = recovery_acceptance(final_a, sqlite_integrity=_integrity(a_path),
                graceful_shutdown=stopped_a["graceful"], generated_ids=set(final_a["generated_ids"]),
                acknowledged_ids=set(final_a["acknowledged_ids"]))
            assert a_acceptance["passed"] is True, a_acceptance
            assert a_acceptance["final_queue_measurements"] == {
                "total": 0, "history": 0, "live": 0, "blocked": 0, "in_flight": 0, "failed": 0}
            a_source_ids = _source_manifest_ids(a_path)
            a_generated = set(final_a["generated_ids"]) | history_ids
            a_acked = set(final_a["acknowledged_ids"])
            assert a_source_ids <= set(final_a["generated_ids"])
            assert a_generated <= a_acked
            events = [event for event, _, _ in final_a["audit"]]
            assert events.count("lane_claimed_live") > 0 and events.count("lane_claimed_history") > 0
            assert time.monotonic() - restore >= 120
            healthy_latency, offline_latency = _latencies(final_a, fault_start, fault_stop)
            post_recovery_latency = _post_recovery_live_latencies(final_a, restore_wall)
            retry_count_a = sum(1 for event, _, _ in final_a["audit"] if event == "retry")
            unexpected_transport_a = ((proxy.upstream_transport_error_count - upstream_transport_before)
                                      + (proxy.upstream_http_error_count - upstream_http_before))
            expected_transport_a = proxy.blocked_request_count - blocked_before
            assert healthy_latency and offline_latency and post_recovery_latency
            assert expected_transport_a > 0 and retry_count_a > 0
            assert unexpected_transport_a == 0

            # Compare live snapshot message IDs to the newest persisted source timestamp per machine.
            with ctx["AdminSession"]() as db:
                a_rows = db.scalars(select(Telemetry).where(Telemetry.message_id.in_(list(a_generated)))).all()
                a_receipt_rows = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(a_generated)))).all()
                a_receipts = set(a_receipt_rows)
                snapshots = {row.machine_id: row for row in db.scalars(select(MachineLatestValue).where(
                    MachineLatestValue.machine_id.in_(tuple(MACHINES)))).all()}
            assert {row.message_id for row in a_rows} == a_generated and len(a_rows) == len(a_generated)
            assert a_receipts == a_generated and len(a_receipt_rows) == len(a_generated)
            assert set(snapshots) == set(MACHINES)
            for machine_id in MACHINES:
                rows = [row for row in a_rows if row.machine_id == machine_id]
                newest = max(rows, key=lambda row: row.timestamp)
                assert snapshots[machine_id].message_id == newest.message_id
            print("::notice title=Phase 2.4.1 Scenario A::" + json.dumps({
                "outage_seconds": round(fault_stop - fault_start, 3),
                "source_read_ids": len(a_source_ids),
                "source_witness_mismatch": len(a_source_ids - set(final_a["generated_ids"])),
                "outage_generated_ids": len(offline_live_ids),
                "durable_generated_ids": len(a_generated), "acknowledged_ids": len(a_acked),
                "live_claimed": events.count("lane_claimed_live"),
                "history_claimed": events.count("lane_claimed_history"),
                "telemetry_rows": len(a_rows), "receipt_rows": len(a_receipt_rows),
                "queue_initial": int(before["total"]), "queue_peak": peak,
                "queue_growth": max(0, peak - int(before["total"])),
                "recovery_to_first_offline_ack_seconds": round(first_recovery_ack_seconds, 3),
                "offline_backlog_drain_seconds": round(offline_drain_seconds, 3),
                "restore_to_final_empty_queue_seconds": round(final_queue_empty_at - restore, 3),
                "retry_count": retry_count_a, "retry_backoff_observed_max_seconds": round(max_retry_wait, 3),
                "post_recovery_live_ack_latency_ms": {
                    "count": len(post_recovery_latency), "p50": _percentile(post_recovery_latency, .5),
                    "p95": _percentile(post_recovery_latency, .95), "max": max(post_recovery_latency)},
                "expected_transport_failures": expected_transport_a,
                "unexpected_transport_failures": unexpected_transport_a,
                "final_queue": int(final_a["total"]), "error_queue": int(final_a["failed"]),
                "sqlite_integrity": _integrity(a_path)}, sort_keys=True))

            # Scenario B: hold a response after actual API commit, kill the Gateway abruptly with
            # committed leased rows, leave the simulator running, then restart the exact file/config.
            b_dir = tmp_path / "scenario-b"
            b_path = b_dir / "phase241-abrupt.sqlite3"
            assert a_path.with_name("live-source-manifest.jsonl") != b_path.with_name("live-source-manifest.jsonl")
            b_run = ProductionGatewayRun(workdir=b_dir, sqlite_path=b_path, proxy_url=proxy.url,
                token=ctx["token"], run_id=uuid4().hex[:12], tenant_id=TENANT_A,
                factory_id=FACTORY, gateway_id=GATEWAY, machine_ids=tuple(MACHINES),
                read_timeout_seconds=5, batch_size=5)
            blocked_before_b = proxy.blocked_request_count
            dropped_before_b = proxy.dropped_ack_count
            upstream_transport_before_b = proxy.upstream_transport_error_count
            upstream_http_before_b = proxy.upstream_http_error_count
            proxy.drop_next_ack = True
            await b_run.start()
            deadline = time.monotonic() + 25
            dropped_ids = set()
            active_leases, lease_rows = set(), {}
            while time.monotonic() < deadline:
                if proxy.dropped_ack_ids:
                    dropped_ids = set(proxy.dropped_ack_ids)
                    active_leases, lease_rows = _lease_ids(b_path)
                    if active_leases & dropped_ids:
                        break
                await asyncio.sleep(.1)
            assert dropped_ids and active_leases & dropped_ids
            config_before = b_run.config_path.read_bytes()
            file_identity = (b_path.resolve(), b_path.stat().st_ino)
            committed_pending = set(queue_snapshot(b_path)["outbound_ids"])
            assert committed_pending and set(dropped_ids) <= committed_pending
            assert ctx["state"].response_summaries[-1]["status"] == 200
            with ctx["AdminSession"]() as db:
                committed_rows = db.scalars(select(Telemetry).where(
                    Telemetry.message_id.in_(list(dropped_ids)))).all()
                committed_receipts = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(dropped_ids)))).all()
            assert {row.message_id for row in committed_rows} == dropped_ids and len(committed_rows) == len(dropped_ids)
            assert set(committed_receipts) == dropped_ids and len(committed_receipts) == len(dropped_ids)
            assert set(queue_snapshot(b_path)["outbound_ids"]) >= set(dropped_ids)
            await b_run.terminate_abruptly()
            kill_finished = time.monotonic()
            proxy.blocked = True
            down_manifest = _source_manifest_ids(b_path)
            await asyncio.sleep(5)
            assert _source_manifest_ids(b_path) == down_manifest
            restart_process_started = time.monotonic()
            await b_run.start()
            restart_started = time.monotonic()
            assert b_run.startup_duration_seconds is not None
            assert b_run.config_path.read_bytes() == config_before
            assert (b_path.resolve(), b_path.stat().st_ino) == file_identity
            after_restart = queue_snapshot(b_path)
            survived_after_restart = set(after_restart["outbound_ids"])
            assert survived_after_restart >= committed_pending
            leases_after_restart, _ = _lease_ids(b_path)
            assert leases_after_restart & dropped_ids, "restart must not prematurely reclaim a live lease"
            restart_epoch = time.monotonic()
            latest_lease = max(lease_rows.values(), default=time.time())
            expected_lease_wait = max(0.0, latest_lease + 1 - time.time())
            while time.time() < latest_lease + 1:
                await asyncio.sleep(min(1, max(.05, latest_lease + 1 - time.time())))
            lease_recovered_at = time.monotonic()
            proxy.blocked = False
            acked_originals = set()
            restart_to_first_ack_seconds = None
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                restarted = queue_snapshot(b_path)
                acked_originals = committed_pending & set(restarted["acknowledged_ids"])
                if acked_originals and restart_to_first_ack_seconds is None:
                    restart_to_first_ack_seconds = time.monotonic() - restart_started
                if acked_originals == committed_pending:
                    break
                await asyncio.sleep(.5)
            assert acked_originals == committed_pending
            await asyncio.sleep(10)
            stopped_b = await b_run.stop(graceful=True)
            final_b = queue_snapshot(b_path)
            assert stopped_b["graceful"] and final_b["total"] == 0 and final_b["failed"] == 0
            b_acceptance = recovery_acceptance(final_b, sqlite_integrity=_integrity(b_path),
                graceful_shutdown=stopped_b["graceful"], generated_ids=set(final_b["generated_ids"]),
                acknowledged_ids=set(final_b["acknowledged_ids"]))
            assert b_acceptance["passed"] is True, b_acceptance
            assert b_acceptance["final_queue_measurements"]["total"] == 0
            assert _integrity(b_path) == "ok"
            b_source_ids = _source_manifest_ids(b_path)
            b_generated = set(final_b["generated_ids"])
            b_acked = set(final_b["acknowledged_ids"])
            assert b_generated <= b_acked and b_source_ids >= b_generated
            with ctx["AdminSession"]() as db:
                b_rows = db.scalars(select(Telemetry).where(Telemetry.message_id.in_(list(b_generated)))).all()
                b_receipt_rows = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                    TelemetryIngestionReceipt.message_id.in_(list(b_generated)))).all()
            assert {row.message_id for row in b_rows} == b_generated and len(b_rows) == len(b_generated)
            assert set(b_receipt_rows) == b_generated and len(b_receipt_rows) == len(b_generated)
            assert len(_source_manifest_ids(b_path)) > len(down_manifest)
            assert time.time() >= latest_lease + 1
            assert lease_recovered_at - restart_epoch >= expected_lease_wait - .25
            unexpected_transport_b = ((proxy.upstream_transport_error_count - upstream_transport_before_b)
                                      + (proxy.upstream_http_error_count - upstream_http_before_b))
            expected_transport_b = (proxy.blocked_request_count - blocked_before_b
                                    + proxy.dropped_ack_count - dropped_before_b)
            assert unexpected_transport_b == 0 and expected_transport_b > 0
            print("::notice title=Phase 2.4.1 Scenario B::" + json.dumps({
                "committed_pending_before_kill": len(committed_pending),
                "committed_inflight_at_kill": len(active_leases & set(dropped_ids)),
                "committed_ids_survived_after_restart": len(committed_pending & survived_after_restart),
                "gateway_process_downtime_seconds": round(restart_process_started - kill_finished, 3),
                "restart_initialization_seconds": round(b_run.startup_duration_seconds or 0, 3),
                "restart_ready_seconds": round(restart_started - restart_process_started, 3),
                "restart_to_first_ack_seconds": (None if restart_to_first_ack_seconds is None
                                                   else round(restart_to_first_ack_seconds, 3)),
                "lease_recovery_seconds": round(lease_recovered_at - restart_epoch, 3),
                "expected_lease_wait_seconds": round(expected_lease_wait, 3),
                "recovered_lease_count": len((active_leases & set(dropped_ids)) & b_acked),
                "source_read_ids": len(b_source_ids), "durable_generated_ids": len(b_generated),
                "acknowledged_ids": len(b_acked), "telemetry_rows": len(b_rows),
                "receipt_rows": len(b_receipt_rows), "read_to_enqueue_gap": len(b_source_ids - b_generated),
                "sqlite_integrity": _integrity(b_path), "final_queue": int(final_b["total"]),
                "error_queue": int(final_b["failed"]), "expected_transport_failures": expected_transport_b,
                "unexpected_transport_failures": unexpected_transport_b}, sort_keys=True))
        finally:
            for gateway_run in (a_run, b_run):
                if gateway_run is not None and gateway_run.process is not None and gateway_run.process.poll() is None:
                    await gateway_run.stop(graceful=False)
            await proxy.close()

    asyncio.run(exercise())


@pytest.mark.integration
def test_shared_recovery_acceptance_all_a_b_c_on_disposable_postgres17(
        real_api_postgres, tmp_path, monkeypatch):
    """Exercise the actual cloud A/B/C harness and report writer on disposable PostgreSQL 17."""
    from cloud_gateway_offline_recovery_e2e import (
        _scenario_a, _scenario_b, _scenario_c, _write_report,
    )
    from gateway_recovery_harness import GatewayFaultProxy
    from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, TENANT_A

    ctx = real_api_postgres
    proxy = GatewayFaultProxy(ctx["api_url"], lost_ack_delay_seconds=35)

    class RunEvidence:
        Session = ctx["RuntimeSession"]

        def __init__(self):
            self.recorded_ids = set()

        def record(self, rows):
            self.recorded_ids.update(str(row["message_id"]) for row in rows)

    recorder = RunEvidence()

    async def execute_all():
        await proxy.start()
        results, run_ids = {}, []
        try:
            for name, scenario in (("scenario_a", _scenario_a),
                                   ("scenario_b", _scenario_b),
                                   ("scenario_c", _scenario_c)):
                case_dir = tmp_path / name
                case_dir.mkdir()
                outcome, _ids, _committed, run_id = await scenario(
                    case_dir, proxy, ctx["token"], recorder)
                results[name] = outcome
                run_ids.append(run_id)
                assert outcome["status"] == "passed", outcome.get("acceptance_failed_conditions")
                assert outcome["queue_measurement_available"] is True
                assert outcome["acceptance_failed_conditions"] == []
                assert outcome["final_queue_measurements"] == {
                    "total": 0, "history": 0, "live": 0, "blocked": 0,
                    "in_flight": 0, "failed": 0}
            assert results["scenario_b"]["source_observed_while_transport_blocked"] is True
            assert results["scenario_c"]["targeted_telemetry_exactly_one"] == 1
            assert results["scenario_c"]["targeted_receipt_exactly_one"] == 1
            from cloud_gateway_backlog_e2e import _settle_api
            for run_id in run_ids:
                settlement = await _settle_api(ctx["api_url"], ctx["token"], run_id, timeout=30)
                assert settlement["settled"] is True, settlement
            return results
        finally:
            await proxy.close()

    results = asyncio.run(execute_all())
    report_path = tmp_path / "phase241-postgres-report.json"
    monkeypatch.setenv("ERPSON_CLOUD_GATEWAY_OFFLINE_RECOVERY_REPORT", str(report_path))
    report = {
        "status": "passed", "queue_empty": True,
        "scenario_a": results["scenario_a"],
        "scenario_b": results["scenario_b"],
        "scenario_c": results["scenario_c"],
        "scenario_final_queue_measurements": {
            name: results[name]["final_queue_measurements"]
            for name in ("scenario_a", "scenario_b", "scenario_c")},
        "scenario_acceptance_failed_conditions": {
            name: results[name]["acceptance_failed_conditions"]
            for name in ("scenario_a", "scenario_b", "scenario_c")},
        "blocked_proxy_http_response_count": proxy.blocked_request_count,
        "lost_ack_request_count": proxy.dropped_ack_count,
    }
    _write_report(report)
    saved = json.loads(report_path.read_text(encoding="utf-8"))
    for name in ("scenario_a", "scenario_b", "scenario_c"):
        details = results[name]
        report_evidence = {"accepted": details["status"] == "passed",
                           "final_queue_measurements": details["final_queue_measurements"],
                           "acceptance_failed_conditions": details["acceptance_failed_conditions"],
                           "retry_audit_events": details.get("retry_count"),
                           "expected_transport_failure_requests": details.get("expected_transport_failure_count"),
                           "lost_ack_requests": details.get("committed_ack_lost_count")}
        if name == "scenario_a":
            report_evidence.update(outage_seconds=details["outage_seconds"],
                                   offline_queue_peak=details.get("offline_queue_peak"),
                                   retry_attempts_max=details.get("retry_attempts_max"))
        elif name == "scenario_b":
            report_evidence.update(restart_to_first_source_seconds=details.get("restart_to_first_source_seconds"),
                                   source_observed_while_transport_blocked=details.get("source_observed_while_transport_blocked"),
                                   gateway_restart_startup_seconds=details.get("gateway_restart_startup_seconds"),
                                   lease_recovery_seconds=details.get("lease_recovery_seconds"))
        else:
            report_evidence.update(targeted_telemetry_exactly_one=details.get("targeted_telemetry_exactly_one"),
                                   targeted_receipt_exactly_one=details.get("targeted_receipt_exactly_one"))
        letter = name[-1].upper()
        print(f"::notice title=Phase 2.4.1 shared harness Scenario {letter}::"
              + json.dumps(report_evidence, sort_keys=True))
    assert saved["scenario_final_queue_measurements"] == report["scenario_final_queue_measurements"]
    assert all(saved["scenario_acceptance_failed_conditions"][name] == []
               for name in ("scenario_a", "scenario_b", "scenario_c"))
    assert results["scenario_a"]["outage_seconds"] >= 120
    assert results["scenario_a"]["retry_count"] > 0
    assert results["scenario_b"]["source_observed_while_transport_blocked"] is True
    assert results["scenario_c"]["targeted_idempotency"]["passed"] is True
    assert recorder.recorded_ids


@pytest.mark.integration
def test_late_older_gateway_history_keeps_newer_machine_snapshot(real_api_postgres, tmp_path):
    from gateway.core import HttpDelivery, StoreAndForward
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from cloud_gateway_backlog_e2e import _settle_api
    ctx = real_api_postgres
    machine_id = ctx["machine_ids"][0]
    with ctx["AdminSession"]() as db:
        original = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
        backup = None if original is None else {field: getattr(original, field) for field in (
            "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}
    store = StoreAndForward(str(tmp_path / "snapshot-order.sqlite3"), audit_enabled=True)
    run_id = uuid4().hex[:12]
    sender = HttpDelivery(store, ctx["api_url"], ctx["token"], batch_size=1,
        max_concurrency=2, connect_timeout=2, read_timeout=10, write_timeout=5,
        pool_timeout=2, max_connections=3, keepalive_connections=3, run_id=run_id)
    live_id, old_id = str(uuid4()), str(uuid4())
    live_payload = _payload(live_id, machine_id, ctx, stamp=datetime.now(timezone.utc))
    old_payload = _payload(old_id, machine_id, ctx, stamp=datetime.now(timezone.utc) - timedelta(days=1))
    try:
        store.enqueue(live_payload)
        assert sender.send_lane_once("live") == 1
        with ctx["AdminSession"]() as db:
            snapshot = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            assert snapshot is not None and snapshot.message_id == live_id
        store.enqueue(old_payload)
        assert sender.send_lane_once("history") == 1
        with ctx["AdminSession"]() as db:
            snapshot = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            assert snapshot is not None and snapshot.message_id == live_id
            assert db.get(TelemetryIngestionReceipt, old_id) is not None
        assert store.count() == 0
        settlement = asyncio.run(_settle_api(ctx["api_url"], ctx["token"], run_id, timeout=10))
        assert settlement["settled"], f"settlement_counts={settlement}; response_summaries={ctx['state'].response_summaries[-5:]}"
    finally:
        sender.close(); store.close()
        ids = {live_id, old_id}
        with ctx["AdminSession"].begin() as db:
            db.execute(delete(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.tenant_id == ctx["tenant_id"],
                TelemetryIngestionReceipt.factory_id == ctx["factory_id"],
                TelemetryIngestionReceipt.gateway_id == ctx["gateway_id"],
                TelemetryIngestionReceipt.message_id.in_(ids)))
            db.execute(delete(Telemetry).where(Telemetry.tenant_id == ctx["tenant_id"],
                Telemetry.factory_id == ctx["factory_id"], Telemetry.gateway_id == ctx["gateway_id"],
                Telemetry.message_id.in_(ids)))
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id in ids:
                if backup is None: db.delete(current)
                else:
                    for field, value in backup.items(): setattr(current, field, value)


def _arm_control_fault(control, lock, stage):
    if stage not in {"persist", "ack"}:
        raise ValueError("unsupported test fault stage")
    with lock:
        pause_key = f"pause_{stage}"
        if control[pause_key]:
            raise RuntimeError(f"{stage} fault is already armed")
        control[f"{stage}_target"] = None
        control[f"{stage}_hold_count"] = 0
        control[f"{stage}_entered"].clear()
        control[f"{stage}_release"].clear()
        if stage == "persist":
            control["persist_batch_target"] = None
        control[pause_key] = True


def _hold_control_fault(control, lock, stage, message_id, batch_id=None):
    """Hold every delivery of one chosen ID until its fault is explicitly disarmed."""
    if stage not in {"persist", "ack"}:
        raise ValueError("unsupported test fault stage")
    with lock:
        if not control[f"pause_{stage}"]:
            return False
        target_key = f"{stage}_target"
        target = control[target_key]
        if target is None:
            target = message_id
            control[target_key] = target
            if stage == "persist":
                control["persist_batch_target"] = batch_id
        should_hold = target == message_id
        if should_hold:
            control[f"{stage}_hold_count"] += 1
            control[f"{stage}_entered"].set()
    if should_hold:
        control[f"{stage}_release"].wait()
    return should_hold


def _release_control_fault(control, lock, stage):
    """Disarm and release atomically so retries cannot enter a half-released hook."""
    if stage not in {"persist", "ack"}:
        raise ValueError("unsupported test fault stage")
    with lock:
        control[f"pause_{stage}"] = False
        control[f"{stage}_release"].set()


def _control_fault_hold_count(control, lock, stage):
    with lock:
        return int(control[f"{stage}_hold_count"])


def _control_fault_snapshot(control, lock):
    with lock:
        return {stage: {"armed": bool(control[f"pause_{stage}"]),
            "target_hold_count": int(control[f"{stage}_hold_count"]),
            "release_set": control[f"{stage}_release"].is_set()}
            for stage in ("persist", "ack")}


def _assert_concurrent_duplicate_ingestion_is_idempotent(ctx):
    """Force two retries to wait before receipt lookup, then require one insert + one duplicate ACK."""
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy import func, text
    from backend.app.main import TelemetryIn, persist_batch_sync
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    message_id = str(uuid4())
    machine_id = ctx["machine_ids"][0]
    payload_data = _payload(message_id, machine_id, ctx,
        stamp=datetime(2000, 1, 1, tzinfo=timezone.utc))
    payloads = [TelemetryIn.model_validate(dict(payload_data)) for _ in range(2)]
    machine_key = f"{ctx['tenant_id']}:{machine_id}"
    message_key = f"message-id:{message_id}"
    admin_connection = ctx["admin"].connect()
    lock_transaction = None
    previous_snapshot = None
    barrier = threading.Barrier(3)
    executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="duplicate-idempotency")
    futures = []
    results = []
    try:
        lock_transaction = admin_connection.begin()
        for key in sorted((machine_key, message_key)):
            admin_connection.execute(text(
                "SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key})
        with ctx["AdminSession"]() as db:
            previous = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            previous_snapshot = None if previous is None else {name: getattr(previous, name) for name in (
                "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}
        def persist_retry(payload):
            barrier.wait(timeout=5)
            return persist_batch_sync([payload])[0]
        futures = [executor.submit(persist_retry, payload) for payload in payloads]
        barrier.wait(timeout=5)
        def both_waiting_on_advisory_lock():
            with ctx["admin"].connect() as connection:
                return int(connection.execute(text("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE usename=:role AND application_name=:app_name
                      AND state='active' AND wait_event_type='Lock'
                """), {"role": ctx["role"], "app_name": ctx["app_name"]}).scalar_one()) >= 2
        assert _wait_until(both_waiting_on_advisory_lock, 10), \
            "concurrent duplicate requests did not both reach the held PostgreSQL advisory lock"
        lock_transaction.commit()
        results = [future.result(timeout=15) for future in futures]
        assert all(result.get("accepted") is True for result in results), results
        assert sorted(bool(result.get("duplicate")) for result in results) == [False, True], results
        with ctx["AdminSession"]() as db:
            telemetry_count = db.scalar(select(func.count()).select_from(Telemetry).where(
                Telemetry.message_id == message_id))
            receipt_count = db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id))
        assert (int(telemetry_count or 0), int(receipt_count or 0)) == (1, 1)
        return {"confirmed": True, "concurrent_attempts": 2, "accepted": 2,
            "inserted": 1, "duplicate": 1, "telemetry_rows": int(telemetry_count or 0),
            "receipt_rows": int(receipt_count or 0), "role_pool_size": 3,
            "max_overflow": 0, "role_limit": 4, "reserved_connections": 1}
    finally:
        if lock_transaction is not None and lock_transaction.is_active:
            lock_transaction.commit()
        admin_connection.close()
        try:
            barrier.abort()
        except threading.BrokenBarrierError:
            pass
        executor.shutdown(wait=True, cancel_futures=True)
        from sqlalchemy import delete
        with ctx["AdminSession"].begin() as db:
            db.execute(delete(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id))
            db.execute(delete(Telemetry).where(Telemetry.message_id == message_id))
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id == message_id:
                if previous_snapshot is None:
                    db.delete(current)
                else:
                    for name, value in previous_snapshot.items():
                        setattr(current, name, value)
            elif current is None and previous_snapshot is not None:
                db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id,
                    **previous_snapshot))


@pytest.mark.integration
def test_phase252_concurrent_multimachine_batches_keep_ordered_snapshots(real_api_postgres):
    """Reverse input order across concurrent multi-machine batches without deadlocks or lost latests."""
    from concurrent.futures import ThreadPoolExecutor
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    ctx = real_api_postgres
    if not ctx["remote_latency_mode"]:
        pytest.skip("requires the disposable PostgreSQL integration profile")
    main = ctx["main"]
    machine_ids = tuple(ctx["machine_ids"][:2])
    message_ids = [str(uuid4()) for _ in range(4)]
    with ctx["AdminSession"]() as db:
        previous = {machine_id: db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            for machine_id in machine_ids}
        previous_snapshots = {machine_id: (None if row is None else {name: getattr(row, name)
            for name in ("factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")})
            for machine_id, row in previous.items()}

    now = datetime.now(timezone.utc)
    previous_stamps = []
    for snapshot in previous_snapshots.values():
        if snapshot is not None:
            stamp = snapshot["timestamp"]
            previous_stamps.append(stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None
                else stamp.astimezone(timezone.utc))
    base_stamp = max([now, *(stamp + timedelta(seconds=5) for stamp in previous_stamps)])
    control_table = f'"{ctx["schema"]}"."{PHASE252_REMOTE_LATENCY_CONTROL_TABLE}"'
    audit_table = f'"{ctx["schema"]}"."{PHASE252_REMOTE_LATENCY_AUDIT_TABLE}"'
    with ctx["admin_engine"].connect() as connection:
        baseline_transaction_ids = set(connection.execute(text(
            f"SELECT transaction_id FROM {audit_table}")).scalars())

    first_batch = [
        _payload(message_ids[0], machine_ids[0], ctx, stamp=base_stamp + timedelta(seconds=1)),
        _payload(message_ids[1], machine_ids[1], ctx, stamp=base_stamp + timedelta(seconds=4)),
    ]
    reverse_batch = [
        _payload(message_ids[2], machine_ids[1], ctx, stamp=base_stamp + timedelta(seconds=2)),
        _payload(message_ids[3], machine_ids[0], ctx, stamp=base_stamp + timedelta(seconds=3)),
    ]
    barrier = threading.Barrier(3)
    try:
        with ctx["AdminSession"].begin() as db:
            for machine_id in machine_ids:
                if previous_snapshots[machine_id] is None:
                    db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id,
                        factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
                        timestamp=base_stamp - timedelta(minutes=1), message_id=str(uuid4()),
                        quality="GOOD", source="opcua", values_json={"temperature_actual": 700.0}))
        with ctx["admin_engine"].begin() as connection:
            connection.execute(text(f"""UPDATE {control_table}
                SET enabled=TRUE, active_phase='readiness', min_delay_ms=1800, max_delay_ms=1800
                WHERE singleton=TRUE"""))

        def persist_batch(rows):
            barrier.wait(timeout=5)
            with main._mqtt_ingestion_diagnostics_context() as timings:
                outcomes = main.persist_batch_sync([main.TelemetryIn.model_validate(row) for row in rows])
                return outcomes, dict(timings)

        snapshot_lock_queries = []
        query_guard = threading.Lock()
        def capture_snapshot_lock(_connection, _cursor, statement, _parameters, _context, _executemany):
            normalized = " ".join(statement.lower().split())
            if "from machine_latest_values" in normalized and "for update" in normalized:
                with query_guard:
                    snapshot_lock_queries.append(normalized)
        event.listen(ctx["runtime_engine"], "before_cursor_execute", capture_snapshot_lock)
        try:
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix="phase252-multimachine-lock-order") as pool:
                futures = [pool.submit(persist_batch, rows) for rows in (first_batch, reverse_batch)]
                barrier.wait(timeout=5)
                results = [future.result(timeout=15) for future in futures]
        finally:
            event.remove(ctx["runtime_engine"], "before_cursor_execute", capture_snapshot_lock)
        assert len(snapshot_lock_queries) == 2, snapshot_lock_queries
        for query in snapshot_lock_queries:
            lock_select = query.split("for update", 1)[0]
            assert "order by" in lock_select, query
            order_clause = lock_select.split("order by", 1)[1]
            assert order_clause.index("tenant_id") < order_clause.index("machine_id"), query
        outcome_sets = [outcomes for outcomes, _timings in results]
        timing_sets = [timings for _outcomes, timings in results]
        assert all(item.get("accepted") is True and item.get("status") == "inserted"
            for outcomes in outcome_sets for item in outcomes), results

        from sqlalchemy import func
        with ctx["AdminSession"]() as db:
            telemetry_counts = {mid: db.scalar(select(func.count()).select_from(Telemetry)
                .where(Telemetry.message_id == mid)) for mid in message_ids}
            receipt_counts = {mid: db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt)
                .where(TelemetryIngestionReceipt.message_id == mid)) for mid in message_ids}
            snapshots = {machine_id: db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
                for machine_id in machine_ids}
        assert set(telemetry_counts.values()) == {1}
        assert set(receipt_counts.values()) == {1}
        assert snapshots[machine_ids[0]].message_id == message_ids[3]
        assert snapshots[machine_ids[1]].message_id == message_ids[1]

        with ctx["admin_engine"].connect() as connection:
            audit_rows = connection.execute(text(f"""SELECT transaction_id, requested_delay_ms,
                    delay_started_at, delay_finished_at FROM {audit_table}
                WHERE active_phase='readiness' ORDER BY transaction_id""")).all()
        new_rows = [row for row in audit_rows if row[0] not in baseline_transaction_ids]
        assert len(new_rows) == 2, new_rows
        assert all(row[1] == 1800 for row in new_rows), new_rows
        trigger_overlap_ms = (min(row[3] for row in new_rows) - max(row[2] for row in new_rows)).total_seconds() * 1000
        assert trigger_overlap_ms >= 500, {"trigger_overlap_ms": trigger_overlap_ms}

        advisory_waits = [timings.get("advisory_lock_wait_ms") for timings in timing_sets]
        snapshot_waits = [timings.get("snapshot_lock_wait_ms") for timings in timing_sets]
        assert all(isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0
            for value in advisory_waits + snapshot_waits), results
        assert all(value < 500 for value in advisory_waits), results

        def timing_summary(values):
            ordered = sorted(float(value) for value in values)
            return {"count": len(ordered), "p50": round(ordered[int((len(ordered) - 1) * .5)], 3),
                "p95": round(ordered[int((len(ordered) - 1) * .95)], 3), "max": round(ordered[-1], 3)}
        profile = {
            "transactions": len(new_rows), "requested_delay_ms": [row[1] for row in new_rows],
            "trigger_overlap_ms": round(trigger_overlap_ms, 3),
            "advisory_lock_wait_ms": timing_summary(advisory_waits),
            "snapshot_lock_wait_ms": timing_summary(snapshot_waits),
            "db_transaction_ms": timing_summary([timings["db_transaction_ms"] for timings in timing_sets]),
            "transaction_execution_ms": timing_summary([timings["transaction_execution_ms"]
                for timings in timing_sets]),
            "commit_ms": timing_summary([timings["commit_ms"] for timings in timing_sets]),
            "telemetry_rows": sum(telemetry_counts.values()),
            "receipt_rows": sum(receipt_counts.values()), "ordered_latest_snapshots": True,
        }
        encoded_profile = json.dumps(profile, sort_keys=True, separators=(",", ":"), allow_nan=False)
        print("PHASE252_MULTIMACHINE_POSTGRES " + encoded_profile)
        if os.getenv("GITHUB_ACTIONS") == "true":
            safe_profile = encoded_profile.replace("%", "%25").replace("\r", "%0D") \
                .replace("\n", "%0A").replace(":", "%3A")
            print("::notice title=Phase 2.5.2 multi-machine PostgreSQL::" + safe_profile)
    finally:
        try:
            with ctx["admin_engine"].begin() as connection:
                connection.execute(text(f"""UPDATE {control_table}
                    SET enabled=FALSE, active_phase='idle' WHERE singleton=TRUE"""))
        finally:
            try:
                barrier.abort()
            except threading.BrokenBarrierError:
                pass
            with ctx["AdminSession"].begin() as db:
                db.execute(delete(TelemetryIngestionReceipt).where(
                    TelemetryIngestionReceipt.message_id.in_(message_ids)))
                db.execute(delete(Telemetry).where(Telemetry.message_id.in_(message_ids)))
                for machine_id in machine_ids:
                    current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
                    if previous_snapshots[machine_id] is None:
                        if current is not None:
                            db.delete(current)
                    elif current is not None and current.message_id in message_ids:
                        for name, value in previous_snapshots[machine_id].items():
                            setattr(current, name, value)
                    elif current is None:
                        db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id,
                            **previous_snapshots[machine_id]))


@pytest.mark.integration
def test_phase252_same_machine_trigger_transactions_overlap_before_snapshot_lock(real_api_postgres):
    """A slow telemetry trigger must not serialize distinct same-machine message IDs."""
    from concurrent.futures import ThreadPoolExecutor
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    ctx = real_api_postgres
    if not ctx["remote_latency_mode"]:
        pytest.skip("requires the disposable PostgreSQL transaction-latency trigger")
    main = ctx["main"]
    machine_id = ctx["machine_ids"][0]
    message_ids = [str(uuid4()), str(uuid4())]
    control_table = f'"{ctx["schema"]}"."{PHASE252_REMOTE_LATENCY_CONTROL_TABLE}"'
    audit_table = f'"{ctx["schema"]}"."{PHASE252_REMOTE_LATENCY_AUDIT_TABLE}"'

    with ctx["AdminSession"]() as db:
        previous = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
        previous_snapshot = None if previous is None else {name: getattr(previous, name) for name in (
            "factory_id", "gateway_id", "timestamp", "message_id", "quality", "source", "values_json")}
    baseline_transaction_ids = set()
    with ctx["admin_engine"].connect() as connection:
        baseline_transaction_ids = set(connection.execute(text(
            f"SELECT transaction_id FROM {audit_table}")).scalars())
    base_stamp = datetime.now(timezone.utc)
    if previous_snapshot is not None:
        previous_stamp = previous_snapshot["timestamp"]
        previous_stamp = previous_stamp.replace(tzinfo=timezone.utc) if previous_stamp.tzinfo is None else previous_stamp
        base_stamp = max(base_stamp, previous_stamp + timedelta(seconds=2))
    payloads = [
        _payload(message_ids[0], machine_id, ctx, stamp=base_stamp + timedelta(seconds=1)),
        _payload(message_ids[1], machine_id, ctx, stamp=base_stamp + timedelta(seconds=2)),
    ]

    with ctx["admin_engine"].begin() as connection:
        connection.execute(text(f"""UPDATE {control_table}
            SET enabled=:enabled, active_phase=:phase, min_delay_ms=:minimum,
                max_delay_ms=:maximum WHERE singleton=TRUE"""),
            {"enabled": True, "phase": "readiness", "minimum": 1800, "maximum": 1800})

    barrier = threading.Barrier(3)
    results = []
    try:
        def persist_one(payload):
            barrier.wait(timeout=5)
            with main._mqtt_ingestion_diagnostics_context() as timings:
                outcome = main.persist_batch_sync([main.TelemetryIn.model_validate(payload)])[0]
                return outcome, dict(timings)

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="phase252-machine-lock") as pool:
            futures = [pool.submit(persist_one, payload) for payload in payloads]
            barrier.wait(timeout=5)
            results = [future.result(timeout=15) for future in futures]

        assert all(outcome.get("accepted") is True and outcome.get("duplicate") is False
            for outcome, _timings in results), results
        advisory_waits = [timings.get("advisory_lock_wait_ms") for _outcome, timings in results]
        snapshot_waits = [timings.get("snapshot_lock_wait_ms") for _outcome, timings in results]
        assert all(isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value < 500
            for value in advisory_waits), results
        assert all(isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0
            for value in snapshot_waits), results

        with ctx["admin_engine"].connect() as connection:
            rows = connection.execute(text(f"""SELECT transaction_id, requested_delay_ms,
                    delay_started_at, delay_finished_at
                FROM {audit_table} WHERE active_phase='readiness'
                ORDER BY transaction_id""")).all()
        new_rows = [row for row in rows if row[0] not in baseline_transaction_ids]
        assert len(new_rows) == 2, new_rows
        assert all(row[1] == 1800 for row in new_rows), new_rows
        overlap_ms = (min(row[3] for row in new_rows) - max(row[2] for row in new_rows)).total_seconds() * 1000
        assert overlap_ms >= 500, {"trigger_overlap_ms": overlap_ms}

        from sqlalchemy import func
        with ctx["AdminSession"]() as db:
            snapshot = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            telemetry_count = db.scalar(select(func.count()).select_from(Telemetry).where(
                Telemetry.message_id.in_(message_ids)))
            receipt_count = db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id.in_(message_ids)))
            assert snapshot is not None and snapshot.message_id == message_ids[1]
            expected_latest = datetime.fromisoformat(payloads[1]["timestamp"])
            actual_latest = snapshot.timestamp
            actual_latest = (actual_latest.replace(tzinfo=timezone.utc) if actual_latest.tzinfo is None
                else actual_latest.astimezone(timezone.utc))
            assert actual_latest == expected_latest.astimezone(timezone.utc)
        assert telemetry_count == receipt_count == len(message_ids)

        def timing_summary(values):
            ordered = sorted(float(value) for value in values)
            return {"count": len(ordered), "p50": round(ordered[int((len(ordered) - 1) * .5)], 3),
                "p95": round(ordered[int((len(ordered) - 1) * .95)], 3), "max": round(ordered[-1], 3)}
        print("PHASE252_SAME_MACHINE_POSTGRES " + json.dumps({
            "transactions": len(new_rows), "requested_delay_ms": [row[1] for row in new_rows],
            "trigger_overlap_ms": round(overlap_ms, 3),
            "advisory_lock_wait_ms": timing_summary(advisory_waits),
            "snapshot_lock_wait_ms": timing_summary(snapshot_waits),
            "db_transaction_ms": timing_summary([timings["db_transaction_ms"] for _outcome, timings in results]),
            "transaction_execution_ms": timing_summary([timings["transaction_execution_ms"]
                for _outcome, timings in results]),
            "commit_ms": timing_summary([timings["commit_ms"] for _outcome, timings in results]),
            "telemetry_rows": telemetry_count, "receipt_rows": receipt_count,
            "latest_snapshot_is_newest": True,
        }, sort_keys=True, separators=(",", ":"), allow_nan=False))
    finally:
        try:
            with ctx["admin_engine"].begin() as connection:
                connection.execute(text(f"""UPDATE {control_table}
                    SET enabled=FALSE, active_phase='idle' WHERE singleton=TRUE"""))
        finally:
            try:
                barrier.abort()
            except threading.BrokenBarrierError:
                pass
            with ctx["AdminSession"].begin() as db:
                db.execute(delete(TelemetryIngestionReceipt).where(
                    TelemetryIngestionReceipt.message_id.in_(message_ids)))
                db.execute(delete(Telemetry).where(Telemetry.message_id.in_(message_ids)))
                current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
                if current is not None and current.message_id in message_ids:
                    if previous_snapshot is None:
                        db.delete(current)
                    else:
                        for name, value in previous_snapshot.items():
                            setattr(current, name, value)
                elif current is None and previous_snapshot is not None:
                    db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id,
                        **previous_snapshot))


def _phase242_role_sessions(ctx, app_name):
    try:
        with ctx["admin"].connect() as connection:
            rows = connection.execute(text("""
                SELECT pid, state FROM pg_stat_activity
                WHERE usename=:role AND application_name=:app_name
                  AND datname=current_database()
                ORDER BY pid
            """), {"role": ctx["role"], "app_name": app_name}).all()
        return {"backend_pids": [int(row[0]) for row in rows],
            "session_count": len(rows),
            "by_state": {state: sum(1 for row in rows if row[1] == state)
                for state in sorted({row[1] for row in rows})}}
    except Exception as exc:
        return {"backend_pids": [], "session_count": None,
            "query_error_class": type(exc).__name__}


@pytest.mark.integration
def test_phase242_short_real_gateway_soak_on_disposable_postgres(real_api_postgres, tmp_path):
    """180-second shared-acceptance regression; deliberately not a one-hour soak."""
    from gateway_soak_harness import evaluate_acceptance, run_profile
    from cloud_gateway_backlog_e2e import _database_reconcile, _settle_api
    from backend.app.models import GatewayHealth, MachineLatestValue, Telemetry, TelemetryIngestionReceipt

    ctx = real_api_postgres
    run_id = "242" + uuid4().hex[:9]
    started_at = datetime.now(timezone.utc)
    with ctx["AdminSession"]() as db:
        snapshot_backup = {}
        for machine_id in ctx["machine_ids"]:
            row = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            snapshot_backup[machine_id] = None if row is None else {
                key: getattr(row, key) for key in ("factory_id", "gateway_id", "timestamp",
                    "message_id", "quality", "source", "values_json")}
    # The fixture normally serves FastAPI in a thread for faster regressions. For the soak
    # resource profile, run the same real app in a distinct subprocess so API RSS/threads/Fds
    # are not conflated with pytest's process.
    stop_fixture_server(ctx, timeout=10)
    ctx["runtime_engine"].dispose()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        api_port = int(sock.getsockname()[1])
    api_script = tmp_path / "phase242_disposable_api.py"
    api_script.write_text("""import os, uvicorn
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from backend.app import main
from backend.app.database import instrument_pool
engine=create_engine(os.environ['PHASE242_RUNTIME_DSN'],
    connect_args={'options': '-csearch_path=' + os.environ['PHASE242_SCHEMA'],
                  'application_name': os.environ['PHASE242_APP_NAME'], 'connect_timeout': 5},
    pool_size=3, max_overflow=0, pool_timeout=20, pool_pre_ping=True,
    pool_reset_on_return='rollback')
instrument_pool(engine, pool_size=3, max_overflow=0, pool_timeout=20, connect_timeout=5)
main.engine=engine
main.SessionLocal=sessionmaker(bind=engine, expire_on_commit=False)
main.APP_ENV='cloud_test'
main.GATEWAY_TOKEN=os.environ['PHASE242_GATEWAY_TOKEN']
main._test_db_rtt_ms=0
uvicorn.run(main.app, host='127.0.0.1', port=int(os.environ['PHASE242_API_PORT']),
            log_level='error', access_log=False, lifespan='off')
""", encoding="utf-8")
    phase242_app_name = ctx["app_name"] + "_soak242"
    ctx["phase242_app_name"] = phase242_app_name
    ctx["phase242_lifecycle"] = {"process_pid": None, "process_alive_before_stop": None,
        "process_alive_at_mqtt_start": None, "sessions_before_stop": None,
        "sessions_after_stop": None, "release_verified": False}
    api_env = {**os.environ, "PYTHONPATH": str(ROOT), "APP_ENV": "cloud_test",
        "PHASE242_RUNTIME_DSN": ctx["runtime_url"].render_as_string(hide_password=False),
        "PHASE242_SCHEMA": ctx["schema"], "PHASE242_APP_NAME": phase242_app_name,
        "PHASE242_GATEWAY_TOKEN": ctx["token"], "PHASE242_API_PORT": str(api_port),
        "ERPSON_DB_PROCESS_LABEL": "phase242_soak_api"}
    diagnostics_before_soak = _runtime_db_diagnostic_snapshot(ctx["diagnostics_file"])
    api_process = None
    try:
        with (tmp_path / "phase242_api.log").open("wb") as api_log:
            api_process = launch_gateway([sys.executable, str(api_script)], cwd=ROOT,
                env=api_env, stdin=subprocess.DEVNULL, stdout=api_log, stderr=subprocess.STDOUT)
        ctx["phase242_api_process"] = api_process
        api_url = f"http://127.0.0.1:{api_port}"
        import httpx
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if api_process.poll() is not None:
                raise AssertionError("disposable soak API subprocess exited during startup")
            try:
                if httpx.get(api_url + "/ready", timeout=1).status_code == 200: break
            except httpx.HTTPError:
                time.sleep(.1)
        else:
            raise AssertionError("disposable soak API subprocess did not become ready")
        run = asyncio.run(run_profile(profile="short", workdir=tmp_path / "phase242-short",
            api_url=api_url, token=ctx["token"], run_id=run_id,
            tenant_id=ctx["tenant_id"], factory_id=ctx["factory_id"], gateway_id=ctx["gateway_id"],
            machine_ids=ctx["machine_ids"], api_pid=api_process.pid, generation_seconds=180,
            fault_plan=((45, 30),), recovery_window_seconds=30))
        settlement = asyncio.run(_settle_api(api_url, ctx["token"], run_id, timeout=60))
        assert settlement["settled"] is True, settlement
    finally:
        active_exception = sys.exc_info()[0] is not None
        before = _phase242_role_sessions(ctx, phase242_app_name)
        diagnostics_before_stop = _runtime_db_diagnostic_snapshot(ctx["diagnostics_file"])
        process_alive_before_stop = bool(api_process and api_process.poll() is None)
        process_cleanup = stop_subprocess(api_process, terminate_timeout=10, kill_timeout=5)
        process_exit_code = process_cleanup["exit_code"]
        forced_kill = process_cleanup["forced_kill"]
        cleanup_error_class = process_cleanup["cleanup_error_class"]
        after = _phase242_role_sessions(ctx, phase242_app_name)
        diagnostics_after_stop = _runtime_db_diagnostic_snapshot(ctx["diagnostics_file"])
        deadline = time.monotonic() + 10
        while after.get("session_count") not in (0, None) and time.monotonic() < deadline:
            time.sleep(.1)
            after = _phase242_role_sessions(ctx, phase242_app_name)
        process_stopped = api_process is None or api_process.poll() is not None
        release_verified = process_stopped and after.get("session_count") == 0
        lifecycle = {"process_pid": api_process.pid if api_process else None,
            "process_exit_code": process_exit_code, "forced_kill": forced_kill,
            "cleanup_error_class": cleanup_error_class,
            "process_alive_before_stop": process_alive_before_stop,
            "process_alive_after_soak": process_alive_before_stop,
            "sessions_before_stop": before, "sessions_after_stop": after,
            "diagnostics_before_start": diagnostics_before_soak,
            "diagnostics_before_stop": diagnostics_before_stop,
            "diagnostics_after_stop": diagnostics_after_stop,
            "phase242_physical_connections_opened": max(0,
                diagnostics_before_stop.get("connection_opens_by_process", {}).get("phase242_soak_api", 0)
                - diagnostics_before_soak.get("connection_opens_by_process", {}).get("phase242_soak_api", 0)),
            "phase242_sqlstate_53300_failures": sum(item.get("count", 0)
                for item in diagnostics_before_stop.get("connection_failures", [])
                if item.get("process_label") == "phase242_soak_api" and item.get("sqlstate") == "53300"),
            "release_verified": release_verified,
            "fixture_server_restore_attempted": bool(release_verified),
            "fixture_server_restored": False,
            "fixture_restore_failure_stage": None,
            "fixture_restore_transport_exception_class": None}
        ctx["phase242_lifecycle"] = lifecycle
        restore_error = None
        if release_verified:
            try:
                lifecycle["fixture_server_ready_status"] = start_fixture_server(ctx, timeout=15)
                lifecycle["fixture_server_restored"] = True
            except ApiFixtureLifecycleError as restore_exc:
                restore_error = restore_exc
                lifecycle["fixture_restore_failure_stage"] = restore_exc.stage
                lifecycle["fixture_restore_transport_exception_class"] = restore_exc.transport_exception_class
        if not active_exception and not release_verified:
            raise AssertionError("Phase 2.4.2 subprocess or DB sessions remained; fixture API restore withheld: "
                f"{lifecycle}")
        if not active_exception and restore_error is not None:
            raise AssertionError("Phase 2.4.2 cleanup released the subprocess, but HTTP fixture restore failed: "
                f"stage={restore_error.stage}, transport_exception_class={restore_error.transport_exception_class}")

    class Recorder:
        def __init__(self):
            self.Session = ctx["AdminSession"]
            self.ids, self.health_ids = set(), set()
        def record(self, rows): self.ids.update(row["message_id"] for row in rows)
        def record_health_ids(self, ids): self.health_ids.update(ids)

    recorder = Recorder()
    queue = run["final_queue"]
    generated = set(queue["generated_ids"])
    reconciled = _database_reconcile(recorder, generated, started_at)
    telemetry_rows, receipt_ids, persisted_ids, run_window_ids, duplicate_rows, snapshots, health_ids = reconciled
    latest_ids = {}
    for machine_id in ctx["machine_ids"]:
        rows = [row for row in telemetry_rows if row.machine_id == machine_id]
        if rows:
            latest = max(rows, key=lambda row: row.timestamp.replace(tzinfo=timezone.utc)
                         if row.timestamp.tzinfo is None else row.timestamp.astimezone(timezone.utc))
            latest_ids[machine_id] = str(latest.message_id)
    snapshot_ok = (set(snapshots) == set(ctx["machine_ids"]) and set(latest_ids) == set(ctx["machine_ids"])
        and all(str(snapshots[mid].message_id) == latest_ids[mid] for mid in ctx["machine_ids"]))
    persisted, receipts = set(persisted_ids), set(receipt_ids)
    unknown, missing = set(run_window_ids) - generated, generated - persisted
    from gateway_soak_harness import validate_required_resource_measurements
    resource_validation = validate_required_resource_measurements(run)
    failures = evaluate_acceptance(run, generated_ids=generated,
        source_ids=set(queue["source_read_ids"]), manifest_ids=set(queue["manifest_ids"]),
        attempted_ids=set(queue["attempted_ids"]), acknowledged_ids=set(queue["acknowledged_ids"]),
        persisted_ids=persisted, receipt_ids=receipts, unknown_ids=unknown, missing_ids=missing,
        duplicate_rows=duplicate_rows, snapshot_ordering_verified=snapshot_ok,
        settlement_confirmed=settlement["settled"], resource_validation=resource_validation)
    assert not failures, {"failures": failures, "run": {k:v for k,v in run.items() if k != "observations"}}
    assert run["generation_measured_seconds"] >= 176.4
    assert run["source_reads_continue_during_fault"] is True
    assert run["interruptions"][0]["measured_duration_seconds"] >= 30
    assert run["recovery_proofs"][0]["healthy_window_observed_seconds"] >= 30
    assert run["resource_report"]["queue"]["backlog_growth_during_generation"] is not None
    assert run["resource_report"]["queue"]["drain_growth_after_generation_end"] is not None
    assert run["resource_report"]["queue"]["post_drain_growth"] == 0
    assert resource_validation["available"] is True, resource_validation
    assert resource_validation["performance_criteria"]["post_drain_growth_zero"]["passed"] is True
    assert queue["sqlite_integrity"] == "ok"
    assert queue["pending"] == queue["in_flight"] == queue["blocked_pending"] == queue["failed"] == 0

    # Restricted fixture cleanup: delete only this run's telemetry/receipts/health and restore
    # the exact pre-run latest snapshot values; the surrounding schema remains disposable.
    from sqlalchemy import delete
    recorder.record([{"message_id": value} for value in generated | set(run_window_ids)])
    recorder.record_health_ids(health_ids)
    with ctx["AdminSession"].begin() as db:
        db.execute(delete(TelemetryIngestionReceipt).where(TelemetryIngestionReceipt.message_id.in_(recorder.ids)))
        db.execute(delete(Telemetry).where(Telemetry.message_id.in_(recorder.ids)))
        db.execute(delete(GatewayHealth).where(GatewayHealth.id.in_(recorder.health_ids),
            GatewayHealth.tenant_id == ctx["tenant_id"], GatewayHealth.gateway_id == ctx["gateway_id"]))
        for machine_id, prior in snapshot_backup.items():
            current = db.get(MachineLatestValue, (ctx["tenant_id"], machine_id))
            if current is not None and current.message_id not in generated:
                continue
            if prior is None:
                if current is not None: db.delete(current)
            elif current is None:
                db.add(MachineLatestValue(tenant_id=ctx["tenant_id"], machine_id=machine_id, **prior))
            else:
                for key, value in prior.items(): setattr(current, key, value)
    resource_report = run["resource_report"]
    process_resource_fields = ("rss_bytes", "cpu_percent", "thread_count", "fd_count")
    evidence = {
        "profile": "short", "generation_target_seconds": run["generation_target_seconds"],
        "generation_measured_seconds": run["generation_measured_seconds"],
        "machine_count": 3, "poll_interval_seconds": 2,
        "generated_ids": len(generated), "durably_queued_ids": len(generated),
        "independent_source_read_manifest_ids": len(set(queue["manifest_ids"])),
        "source_read_ids": len(set(queue["source_read_ids"])),
        "attempted_ids": len(set(queue["attempted_ids"])),
        "acknowledged_ids": len(set(queue["acknowledged_ids"])),
        "persisted_telemetry_ids": len(persisted), "persisted_receipt_ids": len(receipts),
        "missing_ids": len(missing), "unknown_ids": len(unknown), "duplicate_telemetry_rows": duplicate_rows,
        "id_reconciliation": {"generated_equals_source": generated == set(queue["source_read_ids"]),
            "source_manifest_matches": set(queue["source_read_ids"]) == set(queue["manifest_ids"]),
            "attempted_equals_acknowledged": set(queue["attempted_ids"]) == set(queue["acknowledged_ids"]),
            "acknowledged_equals_persisted": set(queue["acknowledged_ids"]) == persisted,
            "telemetry_equals_receipts": persisted == receipts},
        "outages": [{key: fault.get(key) for key in (
            "requested_duration_seconds", "measured_duration_seconds", "blocked_requests",
            "blocked_batches", "blocked_messages", "blocked_heartbeat_requests",
            "blocked_http_requests_per_second", "blocked_batch_requests_per_second",
            "blocked_heartbeat_requests_per_second", "queue_depth_at_start",
            "queue_depth_before_recovery", "queue_growth_during_fault",
            "gateway_cpu_percent_during_fault", "api_cpu_percent_during_fault")}
            for fault in run["interruptions"]],
        "retry_populations": run["retry_populations"],
        "unexpected_upstream_transport_errors": run["proxy"]["upstream_transport_error_count"],
        "unexpected_upstream_http_errors": run["proxy"]["upstream_http_error_count"],
        "queue_peak": run["queue_peak"], "generation_backlog_growth": resource_report["queue"]["backlog_growth_during_generation"],
        "drain_growth": resource_report["queue"]["drain_growth_after_generation_end"],
        "drain_seconds": run["drain_measured_seconds"],
        "healthy_live_ack_latency_ms": run["live_latency_populations_ms"]["healthy_source_read_to_ack"],
        "sampling_interval_seconds": run["sampling_metrics"]["interval_seconds"],
        "sampling_delay_ms": run["sampling_metrics"]["delay_ms"],
        "process_resources_full_run": {name: {metric: resource_report[name].get(metric)
            for metric in process_resource_fields} for name in ("gateway", "api")},
        "sqlite_bytes": queue["sqlite_bytes"], "sqlite_wal_bytes": queue["wal_bytes"],
        "final_queue": {"pending": queue["pending"], "history": queue["history_pending"],
            "live": queue["live_pending"], "in_flight": queue["in_flight"],
            "blocked": queue["blocked_pending"], "failed": queue["failed"]},
        "sqlite_integrity": queue["sqlite_integrity"],
        "resource_measurement_validation": resource_validation,
        "connection_budget": {"role_limit": 4, "api_pool_size": 3,
            "max_overflow": 0, "reserved_connections": 1, "planned": 4},
        "scoped_database_cleanup_transaction_succeeded": True,
    }
    print("PHASE242_SHORT_SOAK_EVIDENCE " + json.dumps(evidence, sort_keys=True, allow_nan=False))


def _mqtt_audit_rows(path: Path):
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3)) as db:
        return db.execute("SELECT event,message_id,recorded_at,monotonic_ns,duration_ms,remote_utc "
                          "FROM gateway_audit ORDER BY event_id").fetchall()


def _mqtt_queue_state(path: Path):
    from gateway.core import StoreAndForward
    store = StoreAndForward(str(path), audit_enabled=True)
    result = {"metrics": store.metrics(), "ids": store.queue_ids(), "audit": store.audit_summary()}
    store.close()
    return result


def _mqtt_summary_before_http(queue_state: dict, gateway_log_summary: dict, *,
        consumer_metrics: dict, consumer_queue_size: int, consumer_unfinished_tasks: int,
        consumer_connected: bool) -> dict:
    """Separate, bounded MQTT evidence using StoreAndForward.audit_summary's set/count schema."""
    audit = queue_state["audit"]
    categories = gateway_log_summary.get("categories", {})
    failure_events = [item for category in ("gateway_sender_failed",
        "gateway_sender_recoverable_failure", "gateway_mqtt_failure")
        for item in categories.get(category, []) if isinstance(item, dict)]
    return {"queue_metrics": queue_state["metrics"],
        "durable_generated_ids": len(audit.get("generated_ids", set())),
        "acknowledged_ids": len(audit.get("acknowledged_ids", set())),
        "retry_events": int(audit.get("retry_count", 0)),
        "duplicate_ack_events": int(audit.get("duplicate_count", 0)),
        "duplicate_enqueue_events": int(audit.get("duplicate_enqueue_count", 0)),
        "sender_failure_event_count": len(failure_events),
        "sender_exception_classes": sorted({item.get(key) for item in failure_events
            for key in ("exception_class", "source_exception_class", "primary_exception_class",
                "recovery_exception_class") if isinstance(item.get(key), str)}),
        "paho_return_codes": sorted({item["paho_return_code"] for item in failure_events
            if type(item.get("paho_return_code")) is int}),
        "paho_return_symbols": sorted({item["paho_return_symbol"] for item in failure_events
            if isinstance(item.get("paho_return_symbol"), str)}),
        "consumer": {"connected": bool(consumer_connected), "metrics": dict(consumer_metrics),
            "queue_size": int(consumer_queue_size), "unfinished_tasks": int(consumer_unfinished_tasks)}}


def _mqtt_readonly_diagnostic_snapshot(path: Path):
    """Bounded, read-only aggregate snapshot; always closes its observer connection."""
    if not path.is_file():
        return None
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3)) as db:
        db.execute("PRAGMA query_only=ON")
        now = time.time()
        row = db.execute("""
            WITH clock(t) AS (VALUES(?))
            SELECT count(*),
                   coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN lane='history' AND error_blocked=0 THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN error_blocked=1 THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN lease_until>clock.t THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN lane='live' AND error_blocked=0 AND retry_after<=clock.t
                       AND (lease_owner IS NULL OR lease_until<=clock.t) THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN error_blocked=0 AND retry_after<=clock.t
                       AND (lease_owner IS NULL OR lease_until<=clock.t) THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN retry_after>clock.t THEN 1 ELSE 0 END),0),
                   coalesce(sum(CASE WHEN lane='live' AND lease_until>clock.t THEN 1 ELSE 0 END),0),
                   count(DISTINCT CASE WHEN lease_until>clock.t THEN lease_owner END),
                   coalesce(max(CASE WHEN lease_until>clock.t THEN lease_until-clock.t END),0),
                   min(created_at), max(created_at)
            FROM outbound, clock
        """, (now,)).fetchone()
        error_queue = int(db.execute("SELECT count(*) FROM error_queue").fetchone()[0])
        event_rows = db.execute("""
            SELECT event, count(*), count(DISTINCT message_id)
            FROM gateway_audit
            WHERE event IN ('source_read','generated','durable_enqueue_commit','eligible','claimed',
                'lane_claimed_live','lane_claimed_history','mqtt_publish_started','mqtt_broker_puback',
                'mqtt_database_commit_confirmed','mqtt_application_ack_received','valid_ack_received',
                'sqlite_ack_commit_complete','http_request_started','http_response_received',
                'acknowledged','duplicate_ack','retry','rejected')
            GROUP BY event
        """).fetchall()
        ack_union = db.execute("""
            SELECT count(*), count(DISTINCT message_id) FROM gateway_audit
            WHERE event IN ('acknowledged','duplicate_ack')
        """).fetchone()
    try:
        timestamps = [datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
            if datetime.fromisoformat(value).tzinfo is None else datetime.fromisoformat(value).astimezone(timezone.utc)
            for value in (row[11], row[12]) if value]
        ages = [max(0.0, (datetime.now(timezone.utc) - stamp).total_seconds()) for stamp in timestamps]
    except (ValueError, TypeError):
        ages = []
    metrics = {"pending": int(row[0]), "live_pending": int(row[1]),
        "history_pending": int(row[2]), "blocked_pending": int(row[3]),
        "in_flight": int(row[4]), "live_claimable": int(row[5]),
        "all_claimable": int(row[6]), "retry_deferred": int(row[7]),
        "live_leased": int(row[8]), "active_lease_owner_count": int(row[9]),
        "max_remaining_lease_seconds": round(float(row[10]), 3),
        "error_queue": error_queue,
        "oldest_pending_age_seconds": round(max(ages), 2) if ages else 0.0,
        "newest_pending_age_seconds": round(min(ages), 2) if ages else 0.0}
    audit = {event: {"events": int(count), "unique_ids": int(unique_ids)}
        for event, count, unique_ids in event_rows}
    audit["acknowledged"] = {"events": int(ack_union[0]), "unique_ids": int(ack_union[1])}
    return {"metrics": metrics, "audit": audit}


def _sanitize_sender_failure(value):
    if not isinstance(value, dict):
        return None
    class_re = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,79}$")
    function_re = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,79}$")
    result = {}
    for key in ("component", "operation", "stage"):
        item = value.get(key)
        if isinstance(item, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", item):
            result[key] = item
    for key in ("exception_class", "source_exception_class", "primary_exception_class",
                "recovery_exception_class", "sqlite_error_name"):
        item = value.get(key)
        if isinstance(item, str) and class_re.fullmatch(item):
            result[key] = item
    function = value.get("source_function")
    if isinstance(function, str) and function_re.fullmatch(function):
        result["source_function"] = function
    for key in ("source_line", "paho_return_code", "sqlite_error_code", "sender_loop_iterations",
                "last_successful_send_calls", "last_successful_ack_count", "consecutive_failures"):
        item = value.get(key)
        if type(item) is int and 0 <= item <= 2**31 - 1:
            result[key] = item
    age = value.get("seconds_since_last_success")
    if isinstance(age, (int, float)) and 0 <= age <= 1e9:
        result["seconds_since_last_success"] = round(float(age), 3)
    for key in ("primary", "recoverable", "fatal"):
        if type(value.get(key)) is bool:
            result[key] = value[key]
    symbol = value.get("paho_return_symbol")
    if isinstance(symbol, str) and re.fullmatch(r"[A-Z_]{1,32}", symbol):
        result["paho_return_symbol"] = symbol
    return result or None


def _gateway_log_summary(path: Path | None, start_offset: int = 0):
    if path is None or not path.is_file():
        return {"available": False, "line_count": 0, "categories": {}}
    try:
        data = path.read_bytes()[max(0, int(start_offset)):][-512 * 1024:]
        lines = data.decode("utf-8", errors="replace").splitlines()
    except OSError:
        return {"available": False, "line_count": 0, "categories": {}}
    categories = {"gateway_start": [], "gateway_batch": [], "gateway_batch_failed": [],
        "gateway_batch_retry": [], "gateway_sender_failed": [],
        "gateway_sender_recoverable_failure": [], "gateway_mqtt_failure": [],
        "gateway_shutdown": [], "gateway_metrics": []}
    for line in lines:
        if "gateway_start " in line:
            match = re.search(r"transport=(http|mqtt).*poll_interval_s=([0-9.]+).*batch_size=([0-9]+).*concurrency=([0-9]+)", line)
            if match: categories["gateway_start"].append({"transport": match.group(1),
                "poll_interval_seconds": float(match.group(2)), "batch_size": int(match.group(3)),
                "concurrency": int(match.group(4))})
        elif "gateway_batch_failed " in line:
            match = re.search(r"lane=(live|history) status=([0-9]{3}) batch_size=([0-9]+)", line)
            if match: categories["gateway_batch_failed"].append({"lane": match.group(1),
                "http_status": int(match.group(2)), "batch_size": int(match.group(3))})
        elif "gateway_batch_retry " in line:
            match = re.search(r"lane=(live|history) category=([A-Za-z0-9_]+) batch_size=([0-9]+)", line)
            if match: categories["gateway_batch_retry"].append({"lane": match.group(1),
                "category": match.group(2), "batch_size": int(match.group(3))})
        elif "gateway_sender_failed " in line:
            raw = line.split("gateway_sender_failed ", 1)[1]
            try: parsed = _sanitize_sender_failure(json.loads(raw))
            except (json.JSONDecodeError, TypeError): parsed = None
            if parsed: categories["gateway_sender_failed"].append(parsed)
            else:
                match = re.search(r"lane=(live|history) category=([A-Za-z0-9_]+)", line)
                if match: categories["gateway_sender_failed"].append({"lane": match.group(1), "category": match.group(2)})
        elif "gateway_sender_recoverable_failure " in line:
            raw = line.split("gateway_sender_recoverable_failure ", 1)[1]
            try: parsed = _sanitize_sender_failure(json.loads(raw))
            except (json.JSONDecodeError, TypeError): parsed = None
            if parsed: categories["gateway_sender_recoverable_failure"].append(parsed)
        elif "gateway_mqtt_failure " in line:
            raw = line.split("gateway_mqtt_failure ", 1)[1]
            try: parsed = _sanitize_sender_failure(json.loads(raw))
            except (json.JSONDecodeError, TypeError): parsed = None
            if parsed: categories["gateway_mqtt_failure"].append(parsed)
        elif "gateway_shutdown " in line:
            match = re.search(r"queue_start=([0-9]+) queue_end=([0-9]+).*drain_timed_out=(True|False)", line)
            if match: categories["gateway_shutdown"].append({"queue_start": int(match.group(1)),
                "queue_end": int(match.group(2)), "drain_timed_out": match.group(3) == "True"})
        elif "gateway_metrics " in line:
            try:
                payload = json.loads(line.split("gateway_metrics ", 1)[1])
                numeric_keys = ("opcua_connected", "poll_interval_seconds", "new_messages",
                    "total_generated", "total_acknowledged", "live_pending", "history_pending",
                    "pending", "in_flight", "blocked_pending", "error_queue", "oldest_pending_age_seconds",
                    "newest_pending_age_seconds", "retry", "rejected", "timeouts", "opcua_read_errors",
                    "opcua_reconnects", "acked_per_second", "new_per_second", "net_queue_delta")
                stats = {key: payload.get(key) for key in numeric_keys
                    if isinstance(payload.get(key), (bool, int, float)) or payload.get(key) is None}
                delivery = payload.get("mqtt_delivery") if isinstance(payload.get("mqtt_delivery"), dict) else {}
                delivery_keys = ("published", "broker_puback", "application_ack", "application_ack_duplicate",
                    "application_ack_timeout",
                    "publish_error", "inflight_max_observed", "send_calls", "busy_skips",
                    "disconnected_skips", "empty_claims", "claimed_batches", "claimed_messages",
                    "transport_ready", "network_loop_alive", "active_messages", "send_lock_busy",
                    "max_inflight_configured", "puback_timeout_seconds", "application_ack_timeout_seconds",
                    "lease_seconds")
                mqtt_state = {key: delivery.get(key) for key in delivery_keys
                    if isinstance(delivery.get(key), (bool, int, float)) or delivery.get(key) is None}
                mqtt_state["last_failure"] = _sanitize_sender_failure(delivery.get("last_failure"))
                raw_network_error = delivery.get("network_error_category")
                if isinstance(raw_network_error, str):
                    raw_network_error = raw_network_error.split("@", 1)[0]
                    allowed_network_errors = {"network_loop_error", "connect_timeout", "OSError",
                        "ConnectionError", "ConnectionRefusedError", "TimeoutError", "RuntimeError",
                        "ValueError", "gaierror", "SSLError"}
                    mqtt_state["network_error_category"] = (raw_network_error
                        if raw_network_error in allowed_network_errors else "other")
                else:
                    mqtt_state["network_error_category"] = None
                for metric in ("transport_latency_ms", "application_ack_latency_ms"):
                    value = delivery.get(metric)
                    if isinstance(value, dict):
                        mqtt_state[metric] = {key: value.get(key) for key in ("count", "p50", "p95", "max")}
                scheduler = payload.get("mqtt_scheduler") if isinstance(payload.get("mqtt_scheduler"), dict) else {}
                scheduler_keys = ("loop_iterations", "send_calls", "in_send_call", "last_send_duration_ms",
                    "last_send_exception_class", "zero_ack_returns", "acknowledged_messages", "sender_task_count")
                scheduler_state = {key: scheduler.get(key) for key in scheduler_keys
                    if isinstance(scheduler.get(key), (bool, int, float)) or scheduler.get(key) is None}
                raw_send_exception = scheduler.get("last_send_exception_class")
                scheduler_state["last_send_exception_class"] = (raw_send_exception
                    if raw_send_exception in {None, "RuntimeError", "ValueError", "OSError",
                        "TimeoutError", "OperationalError", "ConnectionError", "MqttPublishFailure",
                        "MqttRecoveryFailure", "KeyError", "UnboundLocalError"} else "other")
                raw_lifecycle = scheduler.get("sender_lifecycle") if isinstance(scheduler.get("sender_lifecycle"), dict) else {}
                lifecycle_keys = ("healthy", "successful_send_calls", "last_ack_count",
                    "consecutive_recoverable_failures", "seconds_since_last_success",
                    "last_exception_class", "fatal_exception_class")
                lifecycle_state = {key: raw_lifecycle.get(key) for key in lifecycle_keys
                    if isinstance(raw_lifecycle.get(key), (bool, int, float)) or raw_lifecycle.get(key) is None}
                for key in ("last_exception_class", "fatal_exception_class"):
                    raw_class = raw_lifecycle.get(key)
                    if isinstance(raw_class, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", raw_class):
                        lifecycle_state[key] = raw_class
                lifecycle_state["last_failure"] = _sanitize_sender_failure(raw_lifecycle.get("last_failure"))
                scheduler_state["sender_lifecycle"] = lifecycle_state
                scheduler_state["sender_tasks"] = [{"name": task.get("name") if task.get("name") == "mqtt-sender" else "other",
                    "done": task.get("done") is True, "cancelled": task.get("cancelled") is True,
                    "exception_class": task.get("exception_class") if task.get("exception_class") in
                        {None, "RuntimeError", "ValueError", "OSError", "TimeoutError", "OperationalError",
                         "ConnectionError", "MqttPublishFailure", "MqttRecoveryFailure", "KeyError",
                         "UnboundLocalError"} else "other"}
                    for task in scheduler.get("sender_tasks", []) if isinstance(task, dict)][:8]
                categories["gateway_metrics"].append({"stats": stats, "mqtt_delivery": mqtt_state,
                    "mqtt_scheduler": scheduler_state})
            except (ValueError, TypeError, KeyError):
                pass
        elif "gateway_batch " in line:
            match = re.search(r"lane=(live|history) sent=([0-9]+) acked=([0-9]+).*retry=([0-9]+) rejected=([0-9]+)", line)
            if match: categories["gateway_batch"].append({"lane": match.group(1),
                "sent": int(match.group(2)), "acked": int(match.group(3)),
                "retry": int(match.group(4)), "rejected": int(match.group(5))})
    return {"available": True, "line_count": len(lines), "truncated_to_last_bytes": len(data) >= 512 * 1024,
        "categories": {key: values[-100:] for key, values in categories.items()}}


def _gateway_shutdown_snapshot(path: Path | None):
    if path is None or not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    allowed = ("shutdown_reason", "shutdown_duration_seconds", "queue_drain_duration_seconds",
        "queue_start", "queue_end", "in_flight_end", "error_queue_end", "blocked_end",
        "sender_retry_count", "sender_timeouts", "sender_rejected", "sender_acknowledged",
        "sender_inserted", "sender_idempotent_duplicates", "drain_timed_out",
        "mqtt_sender_healthy", "mqtt_sender_fatal_exception_class")
    result = {key: raw.get(key) for key in allowed
        if isinstance(raw.get(key), (bool, int, float, str)) or raw.get(key) is None}
    lifecycle = raw.get("mqtt_sender_lifecycle")
    if isinstance(lifecycle, dict):
        result["mqtt_sender_lifecycle"] = {key: lifecycle.get(key) for key in (
            "healthy", "successful_send_calls", "last_ack_count", "consecutive_recoverable_failures",
            "seconds_since_last_success")
            if isinstance(lifecycle.get(key), (bool, int, float)) or lifecycle.get(key) is None}
        for key in ("last_exception_class", "fatal_exception_class"):
            value = lifecycle.get(key)
            if isinstance(value, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", value):
                result["mqtt_sender_lifecycle"][key] = value
        result["mqtt_sender_lifecycle"]["last_failure"] = _sanitize_sender_failure(lifecycle.get("last_failure"))
    metrics = raw.get("mqtt_transport_metrics")
    if isinstance(metrics, dict):
        result["mqtt_transport_metrics"] = {key: metrics.get(key) for key in (
            "published", "broker_puback", "application_ack", "application_ack_timeout",
            "publish_error", "inflight_max_observed", "send_calls", "busy_skips",
            "disconnected_skips", "empty_claims", "claimed_batches", "claimed_messages",
            "transport_ready", "network_loop_alive", "active_messages", "send_lock_busy")}
    return result


def _runtime_db_diagnostic_snapshot(path: Path):
    if not path.is_file():
        return {"available": False, "event_counts": {}, "connection_opens_by_process": {},
            "connection_failures": []}
    try:
        lines = path.read_bytes()[-256 * 1024:].decode("utf-8", errors="replace").splitlines()
    except OSError:
        return {"available": False, "event_counts": {}, "connection_opens_by_process": {},
            "connection_failures": []}
    event_counts, failures, connection_opens_by_process = {}, [], {}
    allow_events = {"database_connection_failure", "database_connection_opened",
        "database_connection_invalidated", "database_stage_timing", "database_pool_summary",
        "gateway_authorization"}
    for line in lines[-1024:]:
        try:
            item = json.loads(line)
        except (ValueError, TypeError):
            continue
        name = item.get("event")
        if name not in allow_events:
            continue
        event_counts[name] = event_counts.get(name, 0) + 1
        process_label = item.get("process_label")
        process_label = process_label if process_label in {"cloud_api", "cloud_preflight",
            "phase231_benchmark", "opcua_e2e", "phase242_soak_api"} else "other"
        if name == "database_connection_opened":
            connection_opens_by_process[process_label] = connection_opens_by_process.get(process_label, 0) + 1
        if name == "database_connection_failure":
            failures.append({key: item.get(key) for key in (
                "failure_stage", "error_category", "sqlstate", "failure_subtype",
                "exception_class", "driver_exception_class", "connection_invalidated", "retryable")}
                | {"process_label": process_label})
    failure_counts = {}
    for item in failures:
        key = (item.get("failure_stage"), item.get("error_category"), item.get("sqlstate"),
               item.get("failure_subtype"), item.get("process_label"))
        failure_counts[key] = failure_counts.get(key, 0) + 1
    return {"available": True, "event_counts": event_counts,
        "connection_opens_by_process": connection_opens_by_process,
        "connection_failures": [{"failure_stage": key[0], "error_category": key[1],
            "sqlstate": key[2], "failure_subtype": key[3], "process_label": key[4], "count": count}
            for key, count in sorted(failure_counts.items())],
        "recent_connection_failures": failures[-50:]}


def _runtime_role_session_snapshot(ctx):
    """Return sanitized pg_stat_activity ownership evidence, never SQL or connection strings."""
    try:
        with ctx["admin"].connect() as connection:
            rows = connection.execute(text("""
                SELECT pid, application_name, state, wait_event_type,
                       CASE WHEN xact_start IS NULL THEN NULL
                            ELSE extract(epoch FROM (clock_timestamp()-xact_start)) END AS transaction_age_seconds
                FROM pg_stat_activity
                WHERE usename=:role AND datname=current_database()
                ORDER BY pid
            """), {"role": ctx["role"]}).mappings().all()
        sessions = []
        for row in rows:
            app_name = row["application_name"] if isinstance(row["application_name"], str) else ""
            if app_name == ctx.get("app_name"):
                component = "fixture_api_pool"
            elif app_name == ctx.get("phase242_app_name"):
                component = "phase242_soak_subprocess_pool"
            else:
                component = "other_or_unmatched"
            sessions.append({"backend_pid": int(row["pid"]), "component": component,
                "state": row["state"] if row["state"] in {"active", "idle", "idle in transaction", "idle in transaction (aborted)"} else "other",
                "wait_event_type": row["wait_event_type"] if row["wait_event_type"] in {"Client", "IO", "Lock", "LWLock", "Timeout", "Activity", "IPC", "Extension", None} else "other",
                "transaction_age_seconds": round(float(row["transaction_age_seconds"]), 3)
                    if row["transaction_age_seconds"] is not None else None})
        by_state = {}
        for item in sessions:
            by_state[item["state"]] = by_state.get(item["state"], 0) + 1
        return {"sessions": sessions, "session_count": len(sessions), "by_state": by_state}
    except Exception as exc:
        return {"sessions": [], "session_count": None,
            "query_error_class": type(exc).__name__}


def _mqtt_outgoing_qos1_count(client) -> int | None:
    messages = getattr(client, "_out_messages", None)
    mutex = getattr(client, "_out_message_mutex", None)
    if messages is None:
        return None
    if mutex is None:
        return len(messages)
    with mutex:
        return len(messages)


def _runtime_pool_snapshot(ctx):
    from backend.app import database_diagnostics
    engine = ctx["runtime_engine"]
    pool = engine.pool
    observation = ctx["runtime_pool_observation"]
    with observation["lock"]:
        events = dict(observation["events"])
        active_pids = sorted({pid for pid in observation["active_records"].values() if pid is not None})
        opened_pids = sorted(set(observation["backend_pids"].values()))
        peak_checked_out = observation["peak_checked_out"]
    return {"component": "cloud_api_shared_runtime_pool", "engine_instance_id": id(engine),
        "pool_instance_id": id(pool), "main_engine_is_runtime_engine": ctx["main"].engine is engine,
        "sessionmaker_uses_runtime_engine": ctx["main"].SessionLocal.kw.get("bind") is engine,
        "configured_pool_size": 3, "configured_max_overflow": 0, "role_connection_limit": 4,
        "reserved_connection_budget": 1, "pool_checked_out": pool.checkedout(),
        "pool_checked_in": pool.checkedin(), "pool_overflow": pool.overflow(),
        "pool_size_now": pool.size(), "pool_status": pool.status(),
        "physical_connection_event_counts": events, "peak_checked_out": peak_checked_out,
        "currently_checked_out_backend_pids": active_pids,
        "opened_backend_pids": opened_pids,
        "role_sessions": _runtime_role_session_snapshot(ctx),
        "phase242_lifecycle": dict(ctx.get("phase242_lifecycle") or {}),
        "sqlalchemy_diagnostics": database_diagnostics.pool_snapshot(pool,
            pool_size=3, max_overflow=0, pool_timeout=20, connect_timeout=5),
        "sanitized_database_events": _runtime_db_diagnostic_snapshot(ctx["diagnostics_file"])}


def _phase251_diagnostic_paths():
    raw = os.getenv("ERPSON_PHASE251_DIAGNOSTICS_DIR", "").strip()
    if raw:
        directory = Path(raw)
    else:
        directory = Path(os.getenv("RUNNER_TEMP", "/tmp")) / "phase251-diagnostics"
    directory.mkdir(parents=True, exist_ok=True)
    return directory / "phase251-mqtt-integration-diagnostics.json", directory / "phase251-mqtt-integration-diagnostics.md"


def _sanitize_phase251_diagnostic(value, *, depth=0):
    if depth > 8:
        return "[depth-limited]"
    if isinstance(value, dict):
        safe = {}
        for key, item in list(value.items())[:100]:
            safe_key = str(key)[:80]
            normalized = safe_key.lower()
            if any(term in normalized for term in ("password", "secret", "authorization", "credential", "dsn", "connection_string")):
                continue
            if "token" in normalized:
                safe[safe_key] = bool(item) if normalized.endswith("_configured") else "[redacted]"
            else:
                safe[safe_key] = _sanitize_phase251_diagnostic(item, depth=depth + 1)
        return safe
    if isinstance(value, (list, tuple, set)):
        return [_sanitize_phase251_diagnostic(item, depth=depth + 1)
            for item in list(value)[:100]]
    if isinstance(value, str):
        text_value = value[:512]
        text_value = re.sub(r"(?i)(postgres(?:ql)?(?:\+[^:/@]+)?://)[^\s]+", r"\1[redacted]", text_value)
        text_value = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/-]+=*", r"\1[redacted]", text_value)
        text_value = re.sub(r"(?i)(password|token|secret|authorization)\s*[:=]\s*[^\s,;]+", r"\1=[redacted]", text_value)
        return text_value
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return None


def _write_phase251_diagnostics(payload):
    json_path, markdown_path = _phase251_diagnostic_paths()
    safe_payload = _sanitize_phase251_diagnostic(payload)
    encoded = json.dumps(safe_payload, sort_keys=True, indent=2, allow_nan=False)
    if len(encoded.encode("utf-8")) > 1024 * 1024:
        safe_payload = {"schema_version": 1,
            "tested_commit": safe_payload.get("tested_commit"),
            "scenario_reached": safe_payload.get("scenario_reached"),
            "primary_failure": safe_payload.get("primary_failure"),
            "cleanup_status": safe_payload.get("cleanup_status"),
            "artifact_truncated": True}
        encoded = json.dumps(safe_payload, sort_keys=True, indent=2, allow_nan=False)
    json_path.write_text(encoded + "\n", encoding="utf-8")
    json_path.chmod(0o600)
    lines = ["# Phase 2.5.1 MQTT integration diagnostics", "",
        f"- Tested commit: `{safe_payload.get('tested_commit') or 'unknown'}`",
        f"- Scenario reached: `{safe_payload.get('scenario_reached') or 'unknown'}`",
        f"- Primary failure: `{safe_payload.get('primary_failure') or 'none'}`",
        f"- Cleanup: `{safe_payload.get('cleanup_status') or 'unknown'}`", "",
        "## Sanitized evidence", "", "```json", encoded, "```", ""]
    markdown_path.write_text("\n".join(lines), encoding="utf-8")
    markdown_path.chmod(0o600)
    return str(json_path), str(markdown_path)


def _try_write_phase251_diagnostics(payload):
    try:
        return _write_phase251_diagnostics(payload)
    except Exception as exc:
        print(f"Phase 2.5.1 diagnostic artifact write failed: {type(exc).__name__}", file=sys.stderr)
        return None


def _http_comparator_diagnostic(*, ctx, sqlite_path: Path, manifest_path: Path,
        gateway_log_path: Path, gateway_config: dict, gateway_env: dict, process,
        consumer, api_state, request_start_index: int, response_start_index: int,
        started_at: float, scenario_status: dict, connection_checkpoint, failure_stage: str,
        failure_reason: str):
    from sqlalchemy import func, select
    from backend.app.models import Telemetry, TelemetryIngestionReceipt
    source_ids = set()
    source_stamps = []
    if manifest_path.is_file():
        for line in manifest_path.read_text(errors="replace").splitlines():
            try:
                item = json.loads(line)
                source_ids.add(item["message_id"])
                source_stamps.append(datetime.fromisoformat(item["source_read_at"]).timestamp())
            except (ValueError, KeyError, TypeError):
                continue
    generation_rate = (len(source_stamps) / max(.001, max(source_stamps)-min(source_stamps))
        if len(source_stamps) > 1 else None)
    queue_state = _mqtt_readonly_diagnostic_snapshot(sqlite_path)
    audit_counts = (queue_state or {}).get("audit", {})
    acknowledged_count = audit_counts.get("acknowledged", {}).get("unique_ids")
    attempted_count = audit_counts.get("http_request_started", {}).get("unique_ids")
    durable_count = audit_counts.get("generated", {}).get("unique_ids")
    requests = [stamp for path, stamp in api_state.request_starts[request_start_index:]
                if path == "/api/telemetry/ingest/batch"]
    summaries = api_state.response_summaries[response_start_index:]
    status_counts, result_counts, category_counts = {}, {}, {}
    allowed_results = {"inserted", "duplicate", "rejected", "retry"}
    allowed_categories = {"database_retry", "deadlock", "serialization_failure", "lock_timeout",
        "integrity_violation", "connection_failure", "postgres_connection_limit", "statement_timeout",
        "pool_timeout", "database_authentication_failure", "database_operational_error",
        "unexpected_application_error", "identity_mismatch", "source_not_allowed", "invalid_payload",
        "validation_rejected", "idempotency_conflict", "other"}
    for item in summaries:
        status = str(item.get("status", "unknown"))
        status_counts[status] = status_counts.get(status, 0) + 1
        for value in item.get("result_statuses", []):
            key = value if value in allowed_results else "other"
            result_counts[key] = result_counts.get(key, 0) + 1
        for value in item.get("error_categories", []):
            key = value if value in allowed_categories else "other"
            category_counts[key] = category_counts.get(key, 0) + 1
    try:
        with ctx["AdminSession"]() as db:
            telemetry_ids = set(db.scalars(select(Telemetry.message_id).where(
                Telemetry.message_id.in_(source_ids))).all()) if source_ids else set()
            receipt_ids = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.message_id.in_(source_ids))).all()) if source_ids else set()
            row_counts = db.execute(select(Telemetry.message_id, func.count()).where(
                Telemetry.message_id.in_(source_ids)).group_by(Telemetry.message_id)).all() if source_ids else []
        db_reconciliation = {"telemetry_ids": len(telemetry_ids), "receipt_ids": len(receipt_ids),
            "exactly_once_ids": sum(1 for _mid, count in row_counts if int(count) == 1),
            "duplicate_rows": sum(1 for _mid, count in row_counts if int(count) != 1)}
    except Exception as exc:
        db_reconciliation = {"query_error_class": type(exc).__name__}
    pool_snapshot = connection_checkpoint("http_comparator_failure")
    queue_metrics = (queue_state or {}).get("metrics") or {}
    gateway_log_summary = _gateway_log_summary(gateway_log_path)
    shutdown_events = gateway_log_summary.get("categories", {}).get("gateway_shutdown", [])
    return {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
        "scenario_reached": failure_stage, "scenario_status": dict(scenario_status),
        "elapsed_seconds": round(time.monotonic() - started_at, 3),
        "primary_failure": failure_reason, "cleanup_status": "pending_pre_teardown",
        "effective_http_config": {"transport": gateway_config.get("transport"),
            "backend_url_configured": bool(gateway_config.get("backend_url")),
            "gateway_token_configured": bool(gateway_env.get("GATEWAY_TOKEN")),
            "batch_size": gateway_config.get("batch_size"),
            "max_concurrency": gateway_config.get("max_concurrency"),
            "poll_interval_seconds": gateway_config.get("poll_interval_seconds"),
            "live_flush_interval_seconds": gateway_config.get("live_flush_interval_seconds"),
            "machine_count": len(gateway_config.get("machines", []))},
        "gateway_process": {"pid": process.pid if process else None,
            "exit_status": process.poll() if process else None},
        "workload": {"source_ids": len(source_ids), "durable_generated_ids": durable_count,
            "source_generation_rate_messages_per_second": generation_rate,
            "request_attempts": len(requests), "unique_attempted_ids": attempted_count,
            "acknowledged_ids": acknowledged_count, "persisted_telemetry_ids": db_reconciliation.get("telemetry_ids"),
            "persisted_receipt_ids": db_reconciliation.get("receipt_ids"),
            "database_reconciliation": db_reconciliation},
        "queue": {key: queue_metrics.get(key) for key in (
            "pending", "live_pending", "history_pending", "in_flight", "blocked_pending",
            "error_queue", "oldest_pending_age_seconds", "newest_pending_age_seconds")},
        "gateway_audit_event_counts": {name: audit_counts.get(name, {}).get("events", 0)
            for name in ("http_request_started", "http_response_received", "acknowledged",
                "duplicate_ack", "retry", "rejected")},
        "retry_state": {"audit_retry_events": audit_counts.get("retry", {}).get("events"),
            "retry_result_count": result_counts.get("retry", 0),
            "gateway_retry_log_events": sum(len(gateway_log_summary.get("categories", {}).get(name, []))
                for name in ("gateway_batch_retry", "gateway_sender_failed"))},
        "gateway_shutdown_status": shutdown_events[-1] if shutdown_events else None,
        "http_response_status_counts": status_counts,
        "ingestion_result_status_counts": result_counts,
        "ingestion_error_category_counts": category_counts,
        "consumer": {"connected": consumer.connected.is_set(), "queue_size": consumer._queue.qsize(),
            "unfinished_tasks": consumer._queue.unfinished_tasks, "metrics": dict(consumer.metrics),
            "live_workers": sum(worker.is_alive() for worker in consumer._workers)},
        "runtime_connection_ownership": pool_snapshot,
        "http_api_readiness": ctx.get("http_api_readiness"),
        "gateway_log_summary": gateway_log_summary,
        "cleanup": {"gateway_terminated": False, "consumer_closed": False,
            "opcua_simulator_stopped": False}}


def _targeted_persisted_source_counts(ctx, source_ids):
    if not source_ids or len(source_ids) > 5000:
        return {"telemetry_ids": None, "receipt_ids": None}
    from sqlalchemy import func, select
    from backend.app.models import Telemetry, TelemetryIngestionReceipt
    try:
        with ctx["AdminSession"]() as db:
            telemetry_count = db.scalar(select(func.count(func.distinct(Telemetry.message_id))).where(
                Telemetry.message_id.in_(source_ids)))
            receipt_count = db.scalar(select(func.count(func.distinct(TelemetryIngestionReceipt.message_id))).where(
                TelemetryIngestionReceipt.message_id.in_(source_ids)))
        return {"telemetry_ids": int(telemetry_count or 0), "receipt_ids": int(receipt_count or 0)}
    except Exception as exc:
        return {"telemetry_ids": None, "receipt_ids": None,
            "query_error_class": type(exc).__name__}


def _safe_http_comparator_diagnostic(**kwargs):
    try:
        return _http_comparator_diagnostic(**kwargs)
    except Exception as exc:
        return {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
            "scenario_reached": kwargs.get("failure_stage"),
            "primary_failure": kwargs.get("failure_reason"),
            "diagnostic_capture_error_class": type(exc).__name__,
            "cleanup_status": "pending_pre_teardown", "http_response_status_counts": None,
            "consumer": None, "runtime_connection_ownership": None,
            "source_count": None, "durable_count": None, "attempted_count": None,
            "acknowledged_count": None, "persisted_count": None,
            "final_queue": None, "retry_state": None, "gateway_shutdown_status": None}


def _mqtt_acknowledged_ids(path: Path, message_ids: set[str]) -> set[str]:
    if not message_ids:
        return set()
    placeholders = ",".join("?" for _ in message_ids)
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=3)) as db:
        rows = db.execute("SELECT DISTINCT message_id FROM gateway_audit "
            "WHERE event IN ('acknowledged','duplicate_ack') AND message_id IN (" + placeholders + ")",
            tuple(message_ids)).fetchall()
    return {row[0] for row in rows}


def _wait_until(predicate, timeout: float, interval: float = .05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate(): return True
        time.sleep(interval)
    return bool(predicate())


def _window_resource_samples(pid: int, start: float, duration: float, store_path: Path):
    rss_values, cpu_values, inflight_values = [], [], []
    previous, previous_at = _proc_resource_sample(pid), time.monotonic()
    if previous: rss_values.append(previous["rss_bytes"])
    deadline = start + duration
    while time.monotonic() < deadline:
        current = _proc_resource_sample(pid); now = time.monotonic()
        if current:
            rss_values.append(current["rss_bytes"])
            if previous:
                elapsed = max(.001, now - previous_at)
                cpu = (current["cpu_seconds"] - previous["cpu_seconds"]) / elapsed * 100
                if cpu >= 0: cpu_values.append(cpu)
            previous, previous_at = current, now
        try: inflight_values.append(_mqtt_queue_state(store_path)["metrics"]["in_flight"])
        except Exception: pass
        time.sleep(min(.5, max(.01, deadline - time.monotonic())))
    return rss_values, cpu_values, inflight_values


def _test_broker_action(action, container):
    local = os.getenv("ERPSON_WINDOWS_TEST_BROKER")
    if os.name != "nt" or not local:
        subprocess.run(["docker", action, container], check=True, capture_output=True, text=True)
        return
    import psutil
    root = Path(local).resolve(strict=True)
    config = root / "broker" / "mqtt.conf"
    executable = root / "mqtt" / "mosquitto.exe"
    pid_file = root / "broker.pid"
    if (Path(os.environ["MQTT_DATA_DIR"]).resolve() != root / "broker" / "data"
            or os.environ["MQTT_HOST"] != "127.0.0.1"
            or f"listener {int(os.environ['MQTT_PORT'])} 127.0.0.1" not in config.read_text().splitlines()):
        raise ValueError("Expected an isolated loopback test broker")
    if action == "stop":
        broker = psutil.Process(int(pid_file.read_text()))
        if Path(broker.exe()) != executable or broker.cmdline()[1:] != ["-c", str(config)]:
            raise RuntimeError("Unexpected test broker process")
        broker.terminate()
        broker.wait(10)
    elif action == "start":
        child = subprocess.Popen([str(executable), "-c", str(config)], cwd=executable.parent,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW)
        pid_file.write_text(str(child.pid))
    else:
        raise ValueError(action)


def _proc_resource_sample(pid: int):
    if os.name == "nt":
        import psutil
        try:
            process = psutil.Process(pid)
            workers = [process] + process.children(recursive=True)
            return {"rss_bytes": sum(p.memory_info().rss for p in workers),
                    "cpu_seconds": sum(sum(p.cpu_times()[:2]) for p in workers)}
        except psutil.Error:
            return None
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        stat = Path(f"/proc/{pid}/stat").read_text().split()
        rss = next(int(line.split()[1]) * 1024 for line in status.splitlines() if line.startswith("VmRSS:"))
        cpu = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
        return {"rss_bytes": rss, "cpu_seconds": cpu}
    except (OSError, StopIteration, ValueError, IndexError):
        return None


def _percentile(values, quantile):
    if not values: return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered)-1, max(0, int((len(ordered)-1)*quantile)))], 3)


def _summary(values):
    return {"count":len(values),"p50":_percentile(values,.5),"p95":_percentile(values,.95),
            "max":max(values,default=None)}


def _window_latency_summary(audit_rows, start, end, ack_events):
    sources, acknowledgements = {}, {}
    for event, message_id, _recorded, monotonic_ns, _duration, _remote in audit_rows:
        if event == "source_read": sources.setdefault(message_id, monotonic_ns)
        if event in ack_events: acknowledgements.setdefault(message_id, monotonic_ns)
    values = [(acknowledgements[mid]-source_ns)/1_000_000 for mid,source_ns in sources.items()
        if start*1_000_000_000 <= source_ns <= end*1_000_000_000
        and mid in acknowledgements and source_ns <= acknowledgements[mid] <= end*1_000_000_000]
    return {"count":len(values),"p50":_percentile(values,.5),"p95":_percentile(values,.95),
            "max":max(values,default=None)}


@pytest.mark.integration
def test_phase251_real_mqtt_postgres_transport_contract(real_api_postgres, tmp_path):
    """Actual OPC UA Gateway + SQLite + TLS Mosquitto + API ingestion + disposable PostgreSQL."""
    if os.getenv("ERPSON_MQTT_TEST_ENABLE") != "1":
        pytest.skip("requires real disposable TLS Mosquitto broker from CI")
    from simulator.server import FactorySimulator
    from backend.app.main import TelemetryIn
    from backend.app.models import MachineLatestValue, Telemetry, TelemetryIngestionReceipt
    from backend.app.mqtt_ingestion import MqttIngestionConsumer
    from backend.scripts.cloud_ci_roles import MACHINES
    from mqtt_protocol import topic_for
    from mqtt_acceptance import evaluate_mqtt_acceptance
    sys.path.insert(0, str(ROOT / "tests" / "integration"))
    from mqtt_security_helpers import probe as _mqtt_acl_security_probe
    import paho.mqtt.client as mqtt

    ctx = real_api_postgres
    current_stage = "test_setup"
    scenario_status = {}
    connection_checkpoints = []
    phase251_diagnostic = None
    phase251_report = None
    mqtt_steady_state_progress = []
    duplicate_idempotency_report = None
    def connection_checkpoint(label):
        snapshot = _runtime_pool_snapshot(ctx)
        snapshot["checkpoint"] = label
        snapshot["elapsed_monotonic_seconds"] = round(time.monotonic() - test_started_at, 3)
        phase242_proc = ctx.get("phase242_api_process")
        phase242_lifecycle = dict(ctx.get("phase242_lifecycle") or {})
        if label == "before_mqtt_consumer_start" and phase242_lifecycle:
            phase242_lifecycle["process_alive_at_mqtt_start"] = bool(
                phase242_proc is not None and phase242_proc.poll() is None)
            phase242_lifecycle["runtime_sessions_at_mqtt_start"] = {
                "session_count": sum(item["component"] == "phase242_soak_subprocess_pool"
                    for item in snapshot["role_sessions"].get("sessions", [])),
                "backend_pids": [item["backend_pid"] for item in snapshot["role_sessions"].get("sessions", [])
                    if item["component"] == "phase242_soak_subprocess_pool"]}
            phase242_lifecycle["release_verified_before_mqtt_start"] = (
                not phase242_lifecycle["process_alive_at_mqtt_start"]
                and phase242_lifecycle["runtime_sessions_at_mqtt_start"]["session_count"] == 0)
            ctx["phase242_lifecycle"].update(phase242_lifecycle)
        snapshot["phase242_lifecycle"] = phase242_lifecycle
        if connection_checkpoints:
            baseline_failures = connection_checkpoints[0]["sqlalchemy_diagnostics"].get("connection_failures", [])
            current_failures = snapshot["sqlalchemy_diagnostics"].get("connection_failures", [])
            def failure_map(items):
                return {(item.get("failure_stage"), item.get("error_category"), item.get("sqlstate"),
                    item.get("failure_subtype")): int(item.get("count", 0)) for item in items}
            baseline_map, current_map = failure_map(baseline_failures), failure_map(current_failures)
            snapshot["sqlalchemy_failure_delta_since_consumer_baseline"] = [
                {"failure_stage": key[0], "error_category": key[1], "sqlstate": key[2],
                 "failure_subtype": key[3], "count": max(0, current_map.get(key, 0)-baseline_map.get(key, 0))}
                for key in current_map if current_map.get(key, 0) > baseline_map.get(key, 0)]
            baseline_db_failures = connection_checkpoints[0]["sanitized_database_events"].get("connection_failures", [])
            current_db_failures = snapshot["sanitized_database_events"].get("connection_failures", [])
            def db_failure_map(items):
                return {(item.get("failure_stage"), item.get("error_category"), item.get("sqlstate"),
                    item.get("failure_subtype"), item.get("process_label")): int(item.get("count", 0))
                    for item in items}
            baseline_db_map, current_db_map = db_failure_map(baseline_db_failures), db_failure_map(current_db_failures)
            snapshot["postgres_failure_delta_since_consumer_baseline"] = [
                {"failure_stage": key[0], "error_category": key[1], "sqlstate": key[2],
                 "failure_subtype": key[3], "process_label": key[4],
                 "count": max(0, current_db_map.get(key, 0)-baseline_db_map.get(key, 0))}
                for key in current_db_map if current_db_map.get(key, 0) > baseline_db_map.get(key, 0)]
            baseline_opens = connection_checkpoints[0]["sanitized_database_events"].get(
                "connection_opens_by_process", {})
            current_opens = snapshot["sanitized_database_events"].get("connection_opens_by_process", {})
            snapshot["physical_connection_open_delta_since_consumer_baseline"] = {
                label: max(0, current_opens.get(label, 0)-baseline_opens.get(label, 0))
                for label in set(baseline_opens) | set(current_opens)
                if current_opens.get(label, 0) > baseline_opens.get(label, 0)}
        connection_checkpoints.append(snapshot)
        return snapshot
    test_started_at = time.monotonic()
    startup_connections = connection_checkpoint("before_mqtt_consumer_start")
    phase242_lifecycle = ctx.get("phase242_lifecycle")
    if phase242_lifecycle:
        assert phase242_lifecycle.get("release_verified_before_mqtt_start") is True, {
            "phase242_lifecycle": phase242_lifecycle,
            "role_sessions": startup_connections["role_sessions"]}
    identity = (ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"])
    identity_key = "/".join(identity)
    ack_secret = os.environ["ERPSON_MQTT_ACK_SECRET"]
    ca_file = os.environ["MQTT_TLS_CA"]
    host, port = os.environ["MQTT_HOST"], int(os.environ["MQTT_PORT"])
    user, password = os.environ["MQTT_USERNAME"], os.environ["MQTT_PASSWORD"]
    consumer_user = os.environ["ERPSON_MQTT_CONSUMER_USERNAME"]
    consumer_password = os.environ["ERPSON_MQTT_CONSUMER_PASSWORD"]
    control_lock = threading.Lock()
    control = {"pause_persist": False, "pause_ack": False,
        "persist_entered": threading.Event(), "persist_release": threading.Event(),
        "ack_entered": threading.Event(), "ack_release": threading.Event(),
        "persist_target": None, "persist_batch_target": None, "persist_hold_count": 0,
        "ack_target": None, "ack_hold_count": 0}

    def before_persist(message_id, batch_id):
        _hold_control_fault(control, control_lock, "persist", message_id, batch_id)

    def before_ack(message_id):
        _hold_control_fault(control, control_lock, "ack", message_id)

    current_stage = "mqtt_consumer_startup"
    scenario_status["mqtt_consumer_startup"] = "started"
    consumer = MqttIngestionConsumer(persist=ctx["main"].persist_sync,
        persist_batch=ctx["main"].persist_batch_sync, telemetry_model=TelemetryIn,
        allowed_gateways={identity_key: user}, ack_secrets={identity_key: ack_secret},
        host=host, port=port, username=consumer_user, password=consumer_password,
        tls_ca_file=ca_file, app_env="cloud_test", queue_size=32, max_inflight=16,
        before_persist=before_persist, before_ack_publish=before_ack)
    consumer.start()
    scenario_status["mqtt_consumer_startup"] = "passed"
    connection_checkpoint("after_mqtt_consumer_start")
    sim = FactorySimulator(seed=251)
    for machine, machine_id in zip(sim.machines, MACHINES): machine.machine_id = machine_id
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0)); opcua_port = int(sock.getsockname()[1])
    endpoint = f"opc.tcp://127.0.0.1:{opcua_port}/freeopcua/server/"
    sim_stop = threading.Event()
    sim_loop_ready = threading.Event()
    sim_error = []

    def simulator_thread_main():
        async def serve():
            await sim.start(endpoint)
            sim_loop_ready.set()
            try:
                while not sim_stop.is_set():
                    await sim.step()
                    await asyncio.sleep(.05)
            finally:
                await sim.stop()
        try: asyncio.run(serve())
        except Exception as exc: sim_error.append(type(exc).__name__)

    sim_thread = threading.Thread(target=simulator_thread_main, name="phase251-opcua-simulator", daemon=True)
    sim_thread.start()
    assert sim_loop_ready.wait(15), "OPC UA simulator did not start"

    sqlite_path = tmp_path / "phase251-gateway.sqlite3"
    manifest_path = tmp_path / "independent-source-manifest.jsonl"
    config_path = tmp_path / "gateway-mqtt.json"
    status_path = tmp_path / "gateway-mqtt-shutdown.json"
    log_path = tmp_path / "gateway-mqtt.log"
    http_log_path = tmp_path / "gateway-http.log"
    machines = [{"machine_id": mid, "tags": [
        {"name": "temperature_actual", "node_id": f"ns=2;s={mid}.temperature_actual"},
        {"name": "temperature_target", "node_id": f"ns=2;s={mid}.temperature_target"},
        {"name": "burner_active", "node_id": f"ns=2;s={mid}.burner_active"},
        {"name": "gas_total_nm3", "node_id": f"ns=2;s={mid}.gas_total_nm3"},
        {"name": "energy_total_kwh", "node_id": f"ns=2;s={mid}.energy_total_kwh"},
        {"name": "machine_state", "node_id": f"ns=2;s={mid}.machine_state"},
        {"name": "alarm_active", "node_id": f"ns=2;s={mid}.alarm_active"},
        {"name": "sensor_quality", "node_id": f"ns=2;s={mid}.sensor_quality"},
    ]} for mid in MACHINES]
    config = {"tenant_id": identity[0], "factory_id": identity[1], "gateway_id": identity[2],
        "source": "simulation", "transport": "mqtt", "mqtt_host": host, "mqtt_port": port,
        "mqtt_username": user, "mqtt_password": password, "mqtt_tls_ca_file": ca_file,
        "ack_secret": ack_secret, "mqtt_max_inflight": 32, "mqtt_max_queued": 64,
        "mqtt_puback_timeout_seconds": 1.0, "mqtt_application_ack_timeout_seconds": 2.0,
        "mqtt_lease_seconds": 8.0, "mqtt_reconnect_min_seconds": .1,
        "mqtt_reconnect_max_seconds": 2.0, "mqtt_session_expiry_seconds": 3600,
        "mqtt_keepalive_seconds": 10, "endpoint": endpoint, "poll_interval_seconds": .2,
        "timeout_seconds": 2, "reconnect_delay_seconds": .1, "reconnect_max_seconds": 2,
        "sqlite_path": str(sqlite_path), "e2e_audit_enabled": True,
        "e2e_live_manifest_path": str(manifest_path), "shutdown_status_path": str(status_path),
        "shutdown_drain_timeout_seconds": 90, "shutdown_collector_timeout_seconds": 6,
        "opcua_disconnect_timeout_seconds": 2, "flush_interval_seconds": .1,
        "heartbeat_interval_seconds": 5, "metrics_interval_seconds": 10, "machines": machines}
    config_path.write_text(json.dumps(config), encoding="utf-8"); config_path.chmod(0o600)
    proc = None
    peak_runtime_sessions = [0]
    watcher_stop = threading.Event()

    def watch_connections():
        while not watcher_stop.is_set():
            try:
                with ctx["admin"].connect() as connection:
                    count = int(connection.execute(text(
                        "SELECT count(*) FROM pg_stat_activity WHERE usename=:role"),
                        {"role": ctx["role"]}).scalar_one())
                peak_runtime_sessions[0] = max(peak_runtime_sessions[0], count)
            except Exception: pass
            watcher_stop.wait(.1)

    watcher = threading.Thread(target=watch_connections, daemon=True)
    watcher.start()
    inflight_samples = []
    gateway_env = os.environ.copy()
    # The real Gateway must remain SQLite-only even when this integration test receives
    # disposable PostgreSQL credentials in its own environment.
    for key in (
        "DATABASE_URL", "DATABASE_URI", "SQLALCHEMY_DATABASE_URI",
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL_RAW",
        "ERPSON_FIXTURE_DATABASE_URL", "ERPSON_CLOUD_CLEANUP_DATABASE_URL",
        "ERPSON_PG_TEST_URL", "ERPSON_CI_ROLE_TEST_URL", "ERPSON_PHASE252_TEST_DATABASE_URL",
        "POSTGRES_URL", "POSTGRESQL_URL", "SUPABASE_DB_URL", "SUPABASE_DATABASE_URL",
        "PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "PGSERVICE", "PGSERVICEFILE",
    ):
        gateway_env.pop(key, None)
    gateway_env.update({"PYTHONPATH": str(ROOT), "APP_ENV": "cloud_test", "PYTHONUNBUFFERED": "1",
        "GATEWAY_LOG_LEVEL": "INFO"})
    assert all(not gateway_env.get(key) for key in (
        "DATABASE_URL", "ERPSON_PG_TEST_URL", "ERPSON_CI_ROLE_TEST_URL", "PGPASSWORD"))

    def start_gateway(path=config_path, output_log=log_path):
        return launch_gateway([sys.executable, str(ROOT / "gateway/core.py"), "--config", str(path)],
            cwd=ROOT, env=gateway_env, stdin=subprocess.DEVNULL,
            stdout=output_log.open("ab"), stderr=subprocess.STDOUT)

    def query_db(ids):
        from sqlalchemy import func
        from backend.app.models import Telemetry, TelemetryIngestionReceipt
        if not ids: return set(), set(), {}
        with ctx["AdminSession"]() as db:
            telemetry = set(db.scalars(select(Telemetry.message_id).where(Telemetry.message_id.in_(ids))).all())
            receipts = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
                TelemetryIngestionReceipt.message_id.in_(ids))).all())
            rows = db.execute(select(Telemetry.message_id, func.count()).where(
                Telemetry.message_id.in_(ids)).group_by(Telemetry.message_id)).all()
        return telemetry, receipts, {mid: int(count) for mid, count in rows}

    def target_persistence_counts(message_id):
        from sqlalchemy import func
        from backend.app.models import Telemetry, TelemetryIngestionReceipt
        with ctx["AdminSession"]() as db:
            telemetry_count = db.scalar(select(func.count()).select_from(Telemetry).where(
                Telemetry.message_id == message_id))
            receipt_count = db.scalar(select(func.count()).select_from(TelemetryIngestionReceipt).where(
                TelemetryIngestionReceipt.message_id == message_id))
        return int(telemetry_count or 0), int(receipt_count or 0)

    def read_source_ids():
        if not manifest_path.is_file(): return set()
        out = set()
        for line in manifest_path.read_text().splitlines():
            try: out.add(json.loads(line)["message_id"])
            except (ValueError, KeyError, TypeError): continue
        return out

    def event_count(event, message_id=None):
        return sum(1 for row in _mqtt_audit_rows(sqlite_path)
                   if row[0] == event and (message_id is None or row[1] == message_id))

    try:
        current_stage = "mqtt_duplicate_idempotency_regression"
        duplicate_idempotency_report = _assert_concurrent_duplicate_ingestion_is_idempotent(ctx)
        scenario_status["mqtt_duplicate_idempotency_regression"] = "passed"
        current_stage = "mqtt_consumer_subscribe"
        assert consumer.connected.wait(10), (
            "MQTT ingestion consumer failed to subscribe over verified TLS: "
            f"network={consumer.network.last_error_category}, connect_reason={consumer._connect_reason_code}, "
            f"subscribe_reasons={consumer._subscribe_reason_codes}, "
            f"subscribe_error={consumer._subscribe_error_category}, metrics={consumer.metrics}"
        )
        scenario_status["mqtt_consumer_subscribe"] = "passed"
        connection_checkpoint("before_mqtt_gateway_start")
        current_stage = "mqtt_initial_delivery"
        proc = start_gateway()
        assert _wait_until(lambda: len(read_source_ids()) >= 18, 25), "actual Gateway did not collect OPC UA samples"
        assert _wait_until(lambda: len(_mqtt_queue_state(sqlite_path)["audit"]["acknowledged_ids"]) >= 12, 25), \
            "normal MQTT telemetry was not database-committed and application-ACKed"
        scenario_status["mqtt_initial_delivery"] = "passed"
        connection_checkpoint("after_initial_mqtt_delivery")

        current_stage = "mqtt_steady_state"
        mqtt_steady_start = time.monotonic()
        mqtt_steady_rss, mqtt_steady_cpu, mqtt_steady_inflight = _window_resource_samples(
            proc.pid, mqtt_steady_start, 20.0, sqlite_path)
        mqtt_steady_end = time.monotonic()
        inflight_samples.extend(mqtt_steady_inflight)
        # Drain and restart the same Gateway file so the first post-restart message is
        # deterministically held at the API pre-commit hook.
        steady_drain_start = time.monotonic()
        steady_deadline = steady_drain_start + 60.0
        steady_queue_drained = False
        while True:
            try:
                sample = _mqtt_readonly_diagnostic_snapshot(sqlite_path)
                if sample is not None:
                    audit = sample["audit"]
                    queue_metrics = sample["metrics"]
                    with consumer._metrics_lock:
                        consumer_metrics = dict(consumer.metrics)
                    mqtt_steady_state_progress.append({
                        "elapsed_seconds": round(time.monotonic() - steady_drain_start, 3),
                        "queue": {key: queue_metrics.get(key) for key in (
                            "pending", "live_pending", "history_pending", "blocked_pending", "in_flight",
                            "live_claimable", "all_claimable", "retry_deferred", "live_leased",
                            "active_lease_owner_count", "max_remaining_lease_seconds", "error_queue")},
                        "gateway_events": {name: audit.get(name, {}).get("events", 0) for name in (
                            "mqtt_publish_started", "mqtt_broker_puback", "mqtt_application_ack_received",
                            "sqlite_ack_commit_complete", "retry")},
                        "gateway_event_unique_ids": {name: audit.get(name, {}).get("unique_ids", 0) for name in (
                            "mqtt_publish_started", "mqtt_broker_puback", "mqtt_application_ack_received",
                            "sqlite_ack_commit_complete", "retry")},
                        "consumer": {key: int(consumer_metrics.get(key, 0)) for key in (
                            "received", "accepted", "duplicates", "rejected", "queue_full", "ack_published",
                            "ack_publish_error")},
                        "consumer_connected": consumer.connected.is_set(),
                        "consumer_queue_size": consumer._queue.qsize(),
                        "consumer_unfinished_tasks": consumer._queue.unfinished_tasks})
                    steady_queue_drained = (queue_metrics["pending"] == 0 and queue_metrics["in_flight"] == 0)
            except Exception as progress_exc:
                mqtt_steady_state_progress.append({"elapsed_seconds": round(
                    time.monotonic() - steady_drain_start, 3),
                    "observer_error_class": type(progress_exc).__name__})
            if steady_queue_drained or time.monotonic() >= steady_deadline:
                break
            time.sleep(min(1.0, max(0.0, steady_deadline - time.monotonic())))
        if not steady_queue_drained:
            current_stage = "mqtt_steady_state_drain"
            current_state = _mqtt_queue_state(sqlite_path)
            audit_rows = _mqtt_audit_rows(sqlite_path)
            watched_events = ("mqtt_publish_started", "mqtt_broker_puback",
                "mqtt_application_ack_received", "sqlite_ack_commit_complete", "retry")
            event_counts = {name: sum(1 for row in audit_rows if row[0] == name)
                for name in watched_events}
            raise AssertionError("MQTT steady-state outbox did not drain before fault injection within 60 seconds: "
                f"queue={current_state['metrics']}, consumer={consumer.metrics}, "
                f"acked={len(current_state['audit']['acknowledged_ids'])}, "
                f"retries={current_state['audit']['retry_count']}, gateway_events={event_counts}, "
                f"progress_samples={mqtt_steady_state_progress[-12:]}")
        scenario_status["mqtt_steady_state"] = "passed"
        connection_checkpoint("after_mqtt_steady_state_drain")
        current_stage = "mqtt_graceful_first_shutdown"
        proc.terminate()
        try:
            proc.wait(timeout=105)
        except subprocess.TimeoutExpired as exc:
            shutdown_state = json.loads(status_path.read_text()) if status_path.exists() else None
            raise AssertionError(f"Gateway graceful shutdown exceeded its 90-second drain budget: {shutdown_state}") from exc
        proc = None
        _arm_control_fault(control, control_lock, "persist")
        proc = start_gateway()
        # D: broker PUBACK succeeds while the API consumer is deliberately paused before DB commit.
        assert control["persist_entered"].wait(10), (
            "MQTT message did not reach the real ingestion consumer: "
            f"consumer_metrics={consumer.metrics}, queue={_mqtt_queue_state(sqlite_path)['metrics']}"
        )
        d_id = control["persist_target"]
        assert _wait_until(lambda: event_count("mqtt_broker_puback", d_id) > 0, 5)
        d_state = _mqtt_queue_state(sqlite_path)
        inflight_samples.append(d_state["metrics"]["in_flight"])
        d_puback_without_commit_pending = d_id in d_state["ids"]
        assert d_puback_without_commit_pending
        assert _wait_until(lambda: event_count("mqtt_publish_started", d_id) >= 2
            and _control_fault_hold_count(control, control_lock, "persist") >= 2, 12), \
            "pre-commit target did not remain held across same-ID retransmission"
        d_rows, d_receipts, _ = query_db({d_id})
        assert not d_rows and not d_receipts
        assert d_id in _mqtt_queue_state(sqlite_path)["ids"]
        assert event_count("valid_ack_received", d_id) == 0
        from mqtt_protocol import make_application_ack
        forged_ack = make_application_ack(secret="attacker-key-that-is-not-the-gateway-secret",
            identity=identity, message_id=d_id, batch_id=control["persist_batch_target"], duplicate=False)
        forged_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="phase251-forged-ack-probe",
                                    protocol=mqtt.MQTTv5)
        forged_client.username_pw_set(consumer_user, consumer_password)
        forged_client.tls_set(ca_certs=ca_file); forged_client.tls_insecure_set(False)
        forged_connected = threading.Event()
        forged_client.on_connect = lambda _c, _u, _f, reason, _p: forged_connected.set() if reason == 0 else None
        forged_client.connect(host, port, keepalive=10, clean_start=True); forged_client.loop_start()
        assert forged_connected.wait(5)
        forged_info = forged_client.publish(topic_for(*identity,"ingestion-ack"),
            json.dumps(forged_ack), qos=1, retain=False)
        forged_info.wait_for_publish(timeout=5)
        forged_client.loop_stop(); forged_client.disconnect()
        d_forged_ack_left_pending = d_id in _mqtt_queue_state(sqlite_path)["ids"]
        assert d_forged_ack_left_pending
        _release_control_fault(control, control_lock, "persist")
        assert _wait_until(lambda: d_id not in _mqtt_queue_state(sqlite_path)["ids"], 12)
        d_rows, d_receipts, d_counts = query_db({d_id})
        assert d_rows == d_receipts == {d_id} and d_counts[d_id] == 1
        assert target_persistence_counts(d_id) == (1, 1)
        assert event_count("valid_ack_received", d_id) >= 1
        assert event_count("sqlite_ack_commit_complete", d_id) >= 1

        # E: DB commit succeeds, but its application ACK is withheld. Gateway must retry the same ID.
        _arm_control_fault(control, control_lock, "ack")
        assert control["ack_entered"].wait(10), "post-commit application ACK hold was not reached"
        e_id = control["ack_target"]
        e_rows, e_receipts, e_counts = query_db({e_id})
        assert e_rows == e_receipts == {e_id} and e_counts[e_id] == 1
        e_state = _mqtt_queue_state(sqlite_path)
        inflight_samples.append(e_state["metrics"]["in_flight"])
        e_commit_without_app_ack_pending = e_id in e_state["ids"]
        assert e_commit_without_app_ack_pending
        # The ACK hook intentionally blocks the single consumer worker. The retry is
        # proven at the Gateway publish boundary; requiring the hook to run twice before
        # release would deadlock behind that same held worker.
        assert _wait_until(lambda: event_count("mqtt_publish_started", e_id) >= 2, 12), \
            "Gateway did not republish the same target ID while its application ACK was withheld"
        assert _control_fault_hold_count(control, control_lock, "ack") >= 1
        assert e_id in _mqtt_queue_state(sqlite_path)["ids"]
        assert event_count("valid_ack_received", e_id) == 0
        assert event_count("sqlite_ack_commit_complete", e_id) == 0
        e_rows, e_receipts, e_counts = query_db({e_id})
        assert e_rows == e_receipts == {e_id} and e_counts[e_id] == 1
        assert target_persistence_counts(e_id) == (1, 1)
        _release_control_fault(control, control_lock, "ack")
        assert _wait_until(lambda: e_id not in _mqtt_queue_state(sqlite_path)["ids"], 18)
        e_rows, e_receipts, e_counts = query_db({e_id})
        assert e_rows == e_receipts == {e_id} and e_counts[e_id] == 1
        assert target_persistence_counts(e_id) == (1, 1)
        assert event_count("valid_ack_received", e_id) >= 1
        assert event_count("sqlite_ack_commit_complete", e_id) >= 1

        scenario_status["mqtt_delayed_ack_contract"] = "passed"
        current_stage = "mqtt_120s_outage"
        # B/C/G: stop the actual TLS broker for 120s; sampling/SQLite continue; kill the Gateway,
        # restore the broker, and restart a new Gateway process on the exact same SQLite file.
        docker_name = os.environ["ERPSON_MQTT_TEST_CONTAINER"]
        before_outage = read_source_ids()
        _test_broker_action("stop", docker_name)
        outage_start = time.monotonic()
        outage_deadline = outage_start + 120.0
        proc_samples = []
        cpu_samples = []
        pending_samples = []
        last_proc, last_at = _proc_resource_sample(proc.pid), time.monotonic()
        if last_proc: proc_samples.append(last_proc["rss_bytes"])
        while time.monotonic() < outage_deadline:
            current = _proc_resource_sample(proc.pid)
            now = time.monotonic()
            if current:
                proc_samples.append(current["rss_bytes"])
                if last_proc:
                    elapsed = max(.001, now-last_at)
                    proc_samples_cpu = (current["cpu_seconds"]-last_proc["cpu_seconds"])/elapsed*100
                    if proc_samples_cpu >= 0: cpu_samples.append(proc_samples_cpu)
                last_proc, last_at = current, now
            try:
                outage_metrics = _mqtt_queue_state(sqlite_path)["metrics"]
                inflight_samples.append(outage_metrics["in_flight"])
                pending_samples.append(outage_metrics["pending"])
            except Exception: pass
            time.sleep(min(.75, max(.01, outage_deadline-time.monotonic())))
        outage_seconds = time.monotonic()-outage_start
        outage_end = outage_start + outage_seconds
        offline_sources = read_source_ids()-before_outage
        offline_state = _mqtt_queue_state(sqlite_path)
        offline_ids = set(offline_state["ids"])
        assert outage_seconds >= 119
        assert len(offline_sources) >= 100, f"sampling stopped during broker outage: {len(offline_sources)}"
        assert offline_ids and offline_sources.intersection(offline_ids)
        assert offline_state["metrics"]["pending"] > 0
        assert proc.poll() is None
        scenario_status["mqtt_120s_outage"] = "passed"
        connection_checkpoint("after_120s_broker_outage_before_gateway_kill")
        proc.kill(); proc.wait(timeout=10); proc = None
        # Abrupt process death must leave queued and formerly leased records intact in WAL/FULL SQLite.
        crashed_state = _mqtt_queue_state(sqlite_path)
        assert offline_ids <= crashed_state["ids"]
        with closing(sqlite3.connect(sqlite_path)) as integrity_db:
            integrity = integrity_db.execute("PRAGMA quick_check").fetchone()[0]
        assert integrity == "ok"
        # Erase only the disposable broker's persisted sessions while it is stopped. This proves
        # SQLite, not broker session state, is the source of truth after restart.
        broker_data = Path(os.environ["MQTT_DATA_DIR"])
        for persistence_file in broker_data.glob("mosquitto.db*"):
            persistence_file.unlink()
        _test_broker_action("start", docker_name)
        assert _wait_until(lambda: consumer.connected.is_set(), 20), "consumer did not reconnect after broker restart"
        current_stage = "mqtt_offline_backlog_recovery"
        scenario_status["mqtt_broker_session_loss_reconnected"] = "passed"
        connection_checkpoint("before_same_file_gateway_restart")
        mqtt_restart_log_offset = log_path.stat().st_size if log_path.is_file() else 0
        restart_started = time.monotonic()
        proc = start_gateway()
        # Read only the witness IDs at a low cadence; full queue/audit snapshots here repeatedly
        # scan every SQLite row and can become an artificial bottleneck during recovery.
        recovered = _wait_until(lambda: offline_ids <= _mqtt_acknowledged_ids(sqlite_path, offline_ids),
                                180, interval=1.0)
        if not recovered:
            acked_offline = _mqtt_acknowledged_ids(sqlite_path, offline_ids)
            current_state = _mqtt_queue_state(sqlite_path)
            raise AssertionError("SQLite source-of-truth backlog was not recovered after broker and Gateway restart: "
                f"offline={len(offline_ids)}, acked={len(acked_offline)}, "
                f"queue={current_state['metrics']}, consumer={consumer.metrics}, "
                f"connected={consumer.connected.is_set()}, gateway_exit={proc.poll()}")
        mqtt_restart_summary = _gateway_log_summary(log_path, mqtt_restart_log_offset)
        restart_metric_samples = mqtt_restart_summary["categories"].get("gateway_metrics", [])
        sender_progress_samples = []
        for metric_sample in restart_metric_samples:
            scheduler_sample = metric_sample.get("mqtt_scheduler", {})
            lifecycle_sample = scheduler_sample.get("sender_lifecycle", {})
            tasks = scheduler_sample.get("sender_tasks", [])
            if (lifecycle_sample.get("healthy") is True
                    and any(task.get("name") == "mqtt-sender" and not task.get("done")
                        for task in tasks)
                    and int(scheduler_sample.get("send_calls") or 0) > 0):
                sender_progress_samples.append({"send_calls": scheduler_sample["send_calls"],
                    "successful_send_calls": lifecycle_sample.get("successful_send_calls"),
                    "acknowledged_messages": scheduler_sample.get("acknowledged_messages"),
                    "publish_errors": metric_sample.get("mqtt_delivery", {}).get("publish_error")})
        if sender_progress_samples:
            mqtt_sender_recovery_evidence = sender_progress_samples[-1]
        else:
            restart_log_text = log_path.read_bytes()[mqtt_restart_log_offset:].decode("utf-8", errors="replace")
            ack_commit_counts = [int(value) for value in re.findall(
                r"mqtt_application_ack_committed count=([0-9]+)", restart_log_text)]
            assert ack_commit_counts and proc.poll() is None, {
                "restart_gateway_log_summary": mqtt_restart_summary,
                "gateway_exit": proc.poll(), "ack_commit_log_count": len(ack_commit_counts)}
            mqtt_sender_recovery_evidence = {"source": "mqtt_application_ack_committed",
                "committed_ack_messages": sum(ack_commit_counts), "gateway_process_alive": True,
                "publish_errors": None}
        backlog_recovery_seconds = time.monotonic()-restart_started
        scenario_status["mqtt_offline_backlog_recovery"] = "passed"
        connection_checkpoint("after_offline_backlog_recovery")
        assert _wait_until(lambda: len(read_source_ids()) > len(before_outage)+len(offline_sources), 15), (
            "OPC UA polling did not resume after Gateway restart")

        # Stop the source before F so no new snapshot can overtake the deliberate ordering test.
        # The post-outage outbox can be larger than the bounded recovery witness; allow the
        # configured 90-second final drain rather than conflating recovery with shutdown timeout.
        proc.terminate(); proc.wait(timeout=105); proc = None
        graceful_status = json.loads(status_path.read_text())
        assert graceful_status.get("drain_timed_out") is False, graceful_status
        final_gateway_queue = _mqtt_queue_state(sqlite_path)
        assert final_gateway_queue["metrics"]["pending"] == 0
        scenario_status["mqtt_graceful_shutdown_and_zero_queue"] = "passed"
        connection_checkpoint("after_mqtt_gateway_shutdown_before_http_comparator")
        current_stage = "mqtt_consumer_settlement_before_http"
        assert consumer._queue.unfinished_tasks == 0, {
            "unfinished_consumer_tasks": consumer._queue.unfinished_tasks,
            "consumer_metrics": consumer.metrics}
        assert not control["pause_persist"] and not control["pause_ack"]
        assert control["persist_release"].is_set() and control["ack_release"].is_set()
        assert consumer.connected.is_set(), "MQTT ingestion consumer is disconnected before HTTP switch"
        assert _wait_until(lambda: _mqtt_outgoing_qos1_count(consumer.client) == 0, 10), {
            "consumer_outgoing_qos1_pending": _mqtt_outgoing_qos1_count(consumer.client),
            "consumer_metrics": consumer.metrics}
        pre_http_connections = connection_checkpoint("before_http_comparator")
        assert pre_http_connections["pool_checked_out"] == 0
        assert pre_http_connections["role_sessions"]["session_count"] <= 3, pre_http_connections
        scenario_status["mqtt_consumer_settlement_before_http"] = "passed"
        reset_fault_state(ctx["state"])
        assert not control["pause_persist"] and not control["pause_ack"]
        assert control["persist_release"].is_set() and control["ack_release"].is_set()
        mqtt_final_state = _mqtt_queue_state(sqlite_path)
        mqtt_gateway_summary = _gateway_log_summary(log_path)
        mqtt_summary = _mqtt_summary_before_http(mqtt_final_state, mqtt_gateway_summary,
            consumer_metrics=dict(consumer.metrics), consumer_queue_size=consumer._queue.qsize(),
            consumer_unfinished_tasks=consumer._queue.unfinished_tasks,
            consumer_connected=consumer.connected.is_set())
        print("::notice title=Phase 2.5.1 MQTT summary before HTTP::" +
            json.dumps(mqtt_summary, sort_keys=True, separators=(",", ":")))
        try:
            http_api_readiness = verify_fixture_readiness(ctx, timeout=1.0)
        except ApiFixtureLifecycleError as readiness_exc:
            scenario_status["http_api_readiness"] = "failed"
            readiness_failure = {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
                "scenario_reached": "http_api_readiness", "scenario_status": dict(scenario_status),
                "primary_failure": "http_api_readiness_failed", "failure_stage": readiness_exc.stage,
                "transport_exception_class": readiness_exc.transport_exception_class,
                "http_response_status_counts": {}, "mqtt_summary": mqtt_summary,
                "runtime_connection_ownership": pre_http_connections}
            _try_write_phase251_diagnostics(readiness_failure)
            raise AssertionError("HTTP API readiness failed before comparator startup; "
                f"stage={readiness_exc.stage}, transport_exception_class="
                f"{readiness_exc.transport_exception_class}") from None
        scenario_status["http_api_readiness"] = "passed"
        ctx["http_api_readiness"] = http_api_readiness
        phase251_diagnostic = {"http_api_readiness": http_api_readiness, "mqtt_summary": mqtt_summary}

        # Equivalent 20-second backlog-free HTTP comparator: same simulator, machines, sample rate,
        # API/PostgreSQL role, Gateway binary, SQLite audit and stop/drain contract.
        http_sqlite_path = tmp_path / "phase251-http-gateway.sqlite3"
        http_manifest_path = tmp_path / "phase251-http-source-manifest.jsonl"
        http_status_path = tmp_path / "phase251-http-shutdown.json"
        http_config_path = tmp_path / "gateway-http.json"
        http_config = dict(config)
        http_config.update({"transport":"http", "backend_url":ctx["api_url"],
            "sqlite_path":str(http_sqlite_path), "e2e_live_manifest_path":str(http_manifest_path),
            "shutdown_status_path":str(http_status_path), "batch_size":100, "max_concurrency":2,
            "live_flush_interval_seconds":.1})
        http_config_path.write_text(json.dumps(http_config), encoding="utf-8")
        http_config_path.chmod(0o600)
        gateway_env["GATEWAY_TOKEN"] = ctx["token"]
        connection_checkpoint("immediately_before_http_gateway_start")
        current_stage = "http_comparator_startup"
        scenario_status["http_comparator_startup"] = "started"
        http_request_start_index = len(ctx["state"].request_starts)
        http_response_start_index = len(ctx["state"].response_summaries)
        http_comparator_started = time.monotonic()
        proc = start_gateway(http_config_path, http_log_path)
        def http_source_ids():
            if not http_manifest_path.is_file(): return set()
            result=set()
            for line in http_manifest_path.read_text().splitlines():
                try: result.add(json.loads(line)["message_id"])
                except (ValueError, KeyError, TypeError): continue
            return result
        current_stage = "http_comparator_source_sampling"
        http_sources_ready = _wait_until(lambda: len(http_source_ids()) >= 18, 25)
        if not http_sources_ready:
            phase251_diagnostic = _safe_http_comparator_diagnostic(ctx=ctx, sqlite_path=http_sqlite_path,
                manifest_path=http_manifest_path, gateway_log_path=http_log_path, gateway_config=http_config,
                gateway_env=gateway_env, process=proc, consumer=consumer, api_state=ctx["state"],
                request_start_index=http_request_start_index, response_start_index=http_response_start_index,
                started_at=http_comparator_started, scenario_status=scenario_status,
                connection_checkpoint=connection_checkpoint, failure_stage=current_stage,
                failure_reason="http_source_sampling_below_18_source_ids_within_25s")
            _try_write_phase251_diagnostics(phase251_diagnostic)
            raise AssertionError("HTTP comparator failed to sample at least 18 OPC UA source IDs")
        scenario_status["http_comparator_source_sampling"] = "passed"
        scenario_status["http_comparator_startup"] = "passed"
        current_stage = "http_comparator_healthy_delivery"
        http_initial_ack_count = _wait_until(
            lambda: len(_mqtt_acknowledged_ids(http_sqlite_path, http_source_ids())) >= 12, 25)
        if not http_initial_ack_count:
            phase251_diagnostic = _safe_http_comparator_diagnostic(ctx=ctx, sqlite_path=http_sqlite_path,
                manifest_path=http_manifest_path, gateway_log_path=http_log_path, gateway_config=http_config,
                gateway_env=gateway_env, process=proc, consumer=consumer, api_state=ctx["state"],
                request_start_index=http_request_start_index, response_start_index=http_response_start_index,
                started_at=http_comparator_started, scenario_status=scenario_status,
                connection_checkpoint=connection_checkpoint, failure_stage=current_stage,
                failure_reason="http_acknowledgements_below_12_source_ids_within_25s")
            _try_write_phase251_diagnostics(phase251_diagnostic)
            raise AssertionError("HTTP comparator failed to reach healthy backlog-free commits")
        scenario_status["http_comparator_healthy_delivery"] = "passed"
        connection_checkpoint("after_http_comparator_initial_delivery")
        http_steady_start=time.monotonic()
        http_steady_rss,http_steady_cpu,http_steady_inflight=_window_resource_samples(
            proc.pid,http_steady_start,20.0,http_sqlite_path)
        http_steady_end=time.monotonic()
        http_requests=sum(1 for path,stamp in ctx["state"].request_starts
                          if path=="/api/telemetry/ingest/batch" and http_steady_start<=stamp<=http_steady_end)
        proc.terminate(); proc.wait(timeout=30); proc=None
        http_shutdown=json.loads(http_status_path.read_text())
        http_final_queue=_mqtt_queue_state(http_sqlite_path)
        assert http_final_queue["metrics"]["pending"] == http_final_queue["metrics"]["in_flight"] == 0
        assert http_shutdown.get("drain_timed_out") is False
        scenario_status["http_comparator_graceful_shutdown"] = "passed"
        connection_checkpoint("after_http_comparator_shutdown")
        http_ids=http_source_ids()
        http_telemetry,http_receipts,http_counts=query_db(http_ids)
        assert http_ids == http_telemetry == http_receipts and all(v==1 for v in http_counts.values())
        http_event_rows=_mqtt_audit_rows(http_sqlite_path)
        http_latency=_window_latency_summary(http_event_rows,http_steady_start,http_steady_end,{"acknowledged","duplicate_ack"})
        assert http_latency["count"] > 0 and http_requests > 0

        # F: replay the same ID twice, then publish newer and older timestamps for one machine.
        current_stage = "mqtt_duplicate_latest_snapshot"
        publisher = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="phase251-test-publisher", protocol=mqtt.MQTTv5)
        publisher.username_pw_set(user, password)
        publisher.tls_set(ca_certs=ca_file); publisher.tls_insecure_set(False)
        connected = threading.Event(); connect_result = []; disconnect_result = []
        publisher.on_connect = lambda _c, _u, _f, reason, _p: (connect_result.append(int(getattr(reason, "value", reason))), connected.set())
        publisher.on_disconnect = lambda _c, _u, _flags, reason, _p: disconnect_result.append(
            int(getattr(reason, "value", reason)))
        publisher.connect(host, port, keepalive=10, clean_start=True)
        publisher.loop_start()
        assert connected.wait(5) and connect_result[-1] == 0
        duplicate_id = str(uuid4()); batch_a, batch_b = str(uuid4()), str(uuid4())
        now_utc = datetime.now(timezone.utc)
        def envelope(mid, batch_id, timestamp, value):
            payload = {"schema_version":1,"message_id":mid,"tenant_id":identity[0],"factory_id":identity[1],
                "gateway_id":identity[2],"machine_id":MACHINES[0],"timestamp":timestamp.isoformat(),
                "source":"simulation","quality":"GOOD","values":{"temperature_actual":value}}
            return {"schema_version":1,"batch_id":batch_id,"message_id":mid,"telemetry":payload}
        def publish_envelope(body):
            for attempt in range(2):
                if not _wait_until(publisher.is_connected, 5):
                    raise AssertionError("MQTT acceptance publisher disconnected; "
                        f"connect_reason={connect_result[-1] if connect_result else None}, "
                        f"disconnect_reason_codes={disconnect_result[-5:]}")
                try:
                    info=publisher.publish(topic_for(*identity,"telemetry"),json.dumps(body),qos=1,retain=False)
                    info.wait_for_publish(timeout=5)
                    if info.is_published():
                        return
                except RuntimeError:
                    # Retry only the same stable message identity after the client reconnects;
                    # final DB and ACK reconciliation remains mandatory and unchanged.
                    if attempt == 0 and _wait_until(publisher.is_connected, 5):
                        continue
                    raise AssertionError("MQTT acceptance publisher lost connection during publish; "
                        f"connect_reason={connect_result[-1] if connect_result else None}, "
                        f"disconnect_reason_codes={disconnect_result[-5:]}") from None
            raise AssertionError("MQTT acceptance publisher did not complete QoS-1 delivery")
        rejects_before=consumer.metrics["rejected"]
        wrong_identity=envelope(str(uuid4()),str(uuid4()),now_utc,702.0)
        wrong_identity["telemetry"]["tenant_id"]="other-tenant"
        publish_envelope(wrong_identity)
        payload_identity_mismatch_rejected=_wait_until(
            lambda: consumer.metrics["rejected"] > rejects_before, 5)
        assert payload_identity_mismatch_rejected
        duplicate_body=envelope(duplicate_id,batch_a,now_utc,711.0)
        publish_envelope(duplicate_body)
        publish_envelope({**duplicate_body,"batch_id":batch_b})
        older_id,newer_id=str(uuid4()),str(uuid4())
        publish_envelope(envelope(newer_id,str(uuid4()),now_utc+timedelta(seconds=10),733.0))
        publish_envelope(envelope(older_id,str(uuid4()),now_utc-timedelta(seconds=10),699.0))
        publisher.loop_stop(); publisher.disconnect()
        assert _wait_until(lambda: len(query_db({duplicate_id,older_id,newer_id})[0]) == 3, 10)
        dup_rows, dup_receipts, dup_counts=query_db({duplicate_id,older_id,newer_id})
        assert dup_rows == dup_receipts == {duplicate_id,older_id,newer_id}
        assert dup_counts[duplicate_id] == dup_counts[older_id] == dup_counts[newer_id] == 1
        with ctx["AdminSession"]() as db:
            snapshot=db.get(MachineLatestValue,(identity[0],MACHINES[0]))
        assert snapshot and str(snapshot.message_id) == newer_id

        # H: real Mosquitto ACLs reject cross-scope writes and retained telemetry; certificate and
        # password failures are tested against this same broker, not an in-memory fake.
        current_stage = "mqtt_security_acl_probes"
        acl_results = _mqtt_acl_security_probe(host, port, ca_file, user, password,
            consumer_user, consumer_password, tmp_path,
            other_username=os.getenv("ERPSON_MQTT_OTHER_USERNAME", "gw-other"),
            other_password=os.getenv("ERPSON_MQTT_OTHER_PASSWORD", "gw-other-ci-password"))
        acl_acceptance_keys = ("cross_tenant_publish_denied", "cross_tenant_subscribe_denied",
            "retained_publish_denied", "retained_ack_publish_denied", "invalid_credentials_rejected",
            "invalid_tls_ca_rejected", "gateway_ack_publish_denied")
        security_acl_passed = all(acl_results.get(key) is True for key in acl_acceptance_keys)
        def retained_probe_evidence(prefix, reason_prefix=None):
            reason_prefix = reason_prefix or prefix
            puback = acl_results.get(f"{reason_prefix}_reason_codes", [])
            disconnect = acl_results.get(f"{reason_prefix}_disconnect_reason_codes", [])
            suback = acl_results.get(f"{prefix}_verification_suback_codes", [])
            deliveries = acl_results.get(f"{prefix}_retained_deliveries", [])
            return {
                "client_accepted": acl_results.get(f"{prefix}_client_accepted"),
                "puback_codes": puback[:3],
                "disconnect_codes": sorted(set(disconnect)),
                "verification_suback_codes": suback[:3],
                "retained_delivery_count": len(deliveries),
                "no_retained_copy": acl_results.get(f"{prefix}_no_retained_copy"),
            }
        if not security_acl_passed:
            print("::notice title=Phase 2.5.1 retained telemetry ACL evidence::" + json.dumps(
                {"accepted": acl_results.get("retained_publish_client_accepted"),
                 "denied": acl_results.get("retained_publish_denied"),
                 "puback": acl_results.get("retained_publish_reason_codes"),
                 "disconnect": sorted(set(acl_results.get("retained_publish_disconnect_reason_codes", []))),
                 "suback": acl_results.get("retained_publish_verification_suback_codes"),
                 "retained_delivery_count": len(acl_results.get("retained_publish_retained_deliveries", [])),
                 "no_retained_copy": acl_results.get("retained_publish_no_retained_copy")}, sort_keys=True))
            print("::notice title=Phase 2.5.1 retained ACK ACL evidence::" + json.dumps(
                {"accepted": acl_results.get("retained_ack_client_accepted"),
                 "denied": acl_results.get("retained_ack_publish_denied"),
                 "puback": acl_results.get("retained_ack_publish_reason_codes"),
                 "disconnect": sorted(set(acl_results.get("retained_ack_publish_disconnect_reason_codes", []))),
                 "suback": acl_results.get("retained_ack_verification_suback_codes"),
                 "retained_delivery_count": len(acl_results.get("retained_ack_retained_deliveries", [])),
                 "no_retained_copy": acl_results.get("retained_ack_no_retained_copy")}, sort_keys=True))
        assert security_acl_passed, {
            "failed_acl_checks": [key for key in acl_acceptance_keys
                if acl_results.get(key) is not True],
            "acl_reason_evidence": {
                "cross_tenant_subscribe_reason_codes": acl_results.get("cross_tenant_subscribe_reason_codes"),
                "cross_tenant_authorized_publish_acked": acl_results.get("cross_tenant_authorized_publish_acked"),
                "retained_telemetry": retained_probe_evidence("retained_publish"),
                "retained_ack": retained_probe_evidence("retained_ack", "retained_ack_publish"),
            },
        }
        assert acl_results["cross_tenant_publish_denied"] is True
        assert acl_results["cross_tenant_subscribe_denied"] is True
        assert acl_results["retained_publish_denied"] is True
        assert acl_results["retained_ack_publish_denied"] is True
        assert acl_results["invalid_credentials_rejected"] is True
        assert acl_results["invalid_tls_ca_rejected"] is True
        assert acl_results["gateway_ack_publish_denied"] is True
        assert consumer.metrics["rejected"] >= 1

        # Final reconciliation uses the actual OPC UA manifest, SQLite audit/outbox, app ACKs and PG rows.
        current_stage = "mqtt_final_reconciliation"
        gateway_ids=set(final_gateway_queue["audit"]["generated_ids"])
        source_ids=read_source_ids()
        acked_ids=set(final_gateway_queue["audit"]["acknowledged_ids"])
        telemetry_rows,receipt_rows,counts=query_db(gateway_ids)
        event_rows=_mqtt_audit_rows(sqlite_path)
        event_ids={row[0] for row in event_rows}
        def valid_ack_preceded_deletion(message_id):
            events=[row[0] for row in event_rows if row[1] == message_id]
            return ("mqtt_application_ack_received" in events and "sqlite_ack_commit_complete" in events
                    and events.index("mqtt_application_ack_received") < events.index("sqlite_ack_commit_complete"))
        assert source_ids <= gateway_ids
        assert gateway_ids <= acked_ids and gateway_ids == telemetry_rows == receipt_rows
        source_times={}; ack_times={}; transport_ms=[]; app_ack_ms=[]
        for event,mid,_recorded,mono,duration,_remote in event_rows:
            if event=="source_read": source_times.setdefault(mid,mono)
            if event=="mqtt_application_ack_received": ack_times.setdefault(mid,mono)
            if event=="mqtt_broker_puback" and isinstance(duration,(int,float)): transport_ms.append(float(duration))
            if event=="mqtt_application_ack_received":
                # Source-to-application-ACK uses the Gateway's monotonic clock and avoids host clock assumptions.
                pass
        source_to_ack=[(ack_times[mid]-source_times[mid])/1_000_000 for mid in source_ids
                       if mid in ack_times and mid in source_times and ack_times[mid]>=source_times[mid]]
        latency_populations={"backlog_free_source_to_application_ack_ms":[],
            "recovery_period_new_source_to_application_ack_ms":[],
            "offline_origin_recovery_to_application_ack_ms":[],
            "pre_outage_origin_recovery_to_application_ack_ms":[]}
        for mid in source_ids:
            if mid not in source_times or mid not in ack_times or ack_times[mid] < source_times[mid]: continue
            source_seconds=source_times[mid]/1_000_000_000
            ack_seconds=ack_times[mid]/1_000_000_000
            value=(ack_times[mid]-source_times[mid])/1_000_000
            if source_seconds < outage_start and ack_seconds < outage_start:
                latency_populations["backlog_free_source_to_application_ack_ms"].append(value)
            elif source_seconds < outage_start and ack_seconds >= outage_end:
                latency_populations["pre_outage_origin_recovery_to_application_ack_ms"].append(value)
            elif outage_start <= source_seconds <= outage_end:
                latency_populations["offline_origin_recovery_to_application_ack_ms"].append(value)
            elif source_seconds > outage_end:
                latency_populations["recovery_period_new_source_to_application_ack_ms"].append(value)
        latency_population_summaries={name:{"count":len(values),"p50":_percentile(values,.5),
            "p95":_percentile(values,.95),"max":max(values,default=None)}
            for name,values in latency_populations.items()}
        source_machines={}
        for line in manifest_path.read_text().splitlines():
            try:
                item=json.loads(line); source_machines[item["message_id"]]=item["machine_id"]
            except (ValueError,KeyError,TypeError): continue
        machine_samples={}
        for mid,mono in source_times.items():
            machine=source_machines.get(mid)
            if machine: machine_samples.setdefault(machine,[]).append(mono)
        sample_intervals_ms=[]
        for observations in machine_samples.values():
            ordered=sorted(observations)
            sample_intervals_ms.extend((right-left)/1_000_000 for left,right in zip(ordered,ordered[1:]) if right>=left)
        sampling_cadence={"configured_poll_interval_seconds":.2,"machine_count":len(machine_samples),
            "sample_count":len(sample_intervals_ms)+len(machine_samples),
            "inter_sample_interval_ms":_summary(sample_intervals_ms)}
        proc_samples_final=[]
        if proc_samples: proc_samples_final=proc_samples
        cpu_values=cpu_samples
        publish_events=sum(1 for row in event_rows if row[0]=="mqtt_publish_started")
        elapsed_total=max(1.0,time.monotonic()-outage_start)
        retry_count=sum(1 for row in event_rows if row[0]=="retry")
        peak_sessions=peak_runtime_sessions[0]
        mqtt_steady_latency=_window_latency_summary(event_rows,mqtt_steady_start,mqtt_steady_end,
            {"mqtt_application_ack_received"})
        mqtt_steady_duration=max(.001,mqtt_steady_end-mqtt_steady_start)
        mqtt_steady_publishes=sum(1 for event,mid,_r,mono,_d,_remote in event_rows
            if event=="mqtt_publish_started" and mqtt_steady_start*1e9<=mono<=mqtt_steady_end*1e9)
        mqtt_steady_retries=sum(1 for event,mid,_r,mono,_d,_remote in event_rows
            if event=="retry" and mqtt_steady_start*1e9<=mono<=mqtt_steady_end*1e9)
        assert mqtt_steady_latency["count"] > 0 and mqtt_steady_publishes > 0
        http_steady_duration=max(.001,http_steady_end-http_steady_start)
        http_steady_retries=sum(1 for event,mid,_r,mono,_d,_remote in http_event_rows
            if event=="retry" and http_steady_start*1e9<=mono<=http_steady_end*1e9)
        comparison={"equivalent_workload":{"machine_count":len(MACHINES),"poll_interval_seconds":.2,
            "steady_state_window_seconds":{"mqtt":round(mqtt_steady_duration,3),"http":round(http_steady_duration,3)},
            "same_opcua_simulator":True,"same_api_postgresql_pool":True,
            "same_gateway_build_and_sqlite_audit":True},
            "mqtt":{"source_to_application_ack_ms":mqtt_steady_latency,
                "publish_messages_per_second":round(mqtt_steady_publishes/mqtt_steady_duration,3),
                "publish_message_count":mqtt_steady_publishes,"retry_events":mqtt_steady_retries,
                "cpu_percent":_summary(mqtt_steady_cpu),"rss_bytes":_summary(mqtt_steady_rss),
                "max_sqlite_inflight":max(mqtt_steady_inflight,default=None)},
            "http":{"source_to_http_ack_ms":http_latency,
                "http_requests_per_second":round(http_requests/http_steady_duration,3),
                "http_request_count":http_requests,"retry_events":http_steady_retries,
                "cpu_percent":_summary(http_steady_cpu),"rss_bytes":_summary(http_steady_rss),
                "max_sqlite_inflight":max(http_steady_inflight,default=None)},
            "conclusion":"descriptive equivalent steady-state measurements only; no transport speed winner asserted"}
        report={"independent_source_count":len(source_ids),"durable_enqueue_count":len(gateway_ids),
            "attempted_count":len({row[1] for row in event_rows if row[0]=="mqtt_publish_started"}),
            "application_ack_count":len(acked_ids),"telemetry_count":len(telemetry_rows),
            "receipt_count":len(receipt_rows),"missing_ids":len(gateway_ids-telemetry_rows),
            "unknown_ids":len(telemetry_rows-gateway_ids),
            "duplicate_telemetry_rows":sum(1 for count in counts.values() if count != 1),
            "queue_pending_end":final_gateway_queue["metrics"]["pending"],
            "queue_inflight_end":final_gateway_queue["metrics"]["in_flight"],
            "sqlite_integrity":integrity,"outage_sampling_continued":len(offline_sources)>=100,
            "broker_restart_reconnected":consumer.connected.is_set(),
            "sender_operational_after_recoverable_failure":bool(mqtt_sender_recovery_evidence),
            "sender_recovery_evidence":mqtt_sender_recovery_evidence,
            "broker_session_loss_recovered":offline_ids <= acked_ids,
            "same_file_gateway_restart_recovered":offline_ids <= acked_ids,
            "puback_without_commit_kept_sqlite_pending":d_puback_without_commit_pending,
            "commit_without_application_ack_kept_sqlite_pending":e_commit_without_app_ack_pending,
            "same_id_retry_after_withheld_ack":event_count("mqtt_publish_started",e_id)>=2,
            "delete_only_after_valid_application_ack":(d_puback_without_commit_pending
                and e_commit_without_app_ack_pending and valid_ack_preceded_deletion(d_id)
                and valid_ack_preceded_deletion(e_id)),
            "duplicate_delivery_idempotent":dup_counts.get(duplicate_id)==1,
            "out_of_order_kept_latest_snapshot":str(snapshot.message_id)==newer_id,
            "security_acl_passed":security_acl_passed,
            "payload_identity_mismatch_rejected":payload_identity_mismatch_rejected,
            "invalid_credentials_rejected":acl_results["invalid_credentials_rejected"],
            "invalid_tls_ca_rejected":acl_results["invalid_tls_ca_rejected"],
            "retained_ack_publish_denied":acl_results["retained_ack_publish_denied"],
            "concurrent_duplicate_ingestion_idempotency":duplicate_idempotency_report,
            "forged_ack_rejected":d_forged_ack_left_pending,"graceful_shutdown":graceful_status.get("drain_timed_out") is False,
            "connection_budget":{"role_limit":4,"api_pool_size":3,"max_overflow":0,
                "reserved_connections":1,"planned_total_with_reserve":4,
                "peak_runtime_sessions":peak_sessions,
                "ownership_checkpoints":connection_checkpoints},
            "outage_seconds":round(outage_seconds,3),
            "offline_source_count":len(offline_sources),"offline_queue_peak":max(pending_samples,default=0),
            "backlog_recovery_seconds":round(backlog_recovery_seconds,3),
            "latency_populations_ms":latency_population_summaries,
            "sampling_cadence":sampling_cadence,
            "equivalent_steady_state_comparison":comparison,
            "consumer_metrics":consumer.metrics,"acl_results":acl_results,
            "measurements":{"source_to_application_ack_ms":{"count":len(source_to_ack),
                "p50":_percentile(source_to_ack,.5),"p95":_percentile(source_to_ack,.95),
                "max":max(source_to_ack,default=None)},
                "mqtt_transport_latency_ms":{"count":len(transport_ms),"p50":_percentile(transport_ms,.5),
                    "p95":_percentile(transport_ms,.95),"max":max(transport_ms,default=None)},
                "gateway_cpu_percent":{"count":len(cpu_values),"p50":_percentile(cpu_values,.5),
                    "p95":_percentile(cpu_values,.95),"max":max(cpu_values,default=None)},
                "gateway_rss_bytes":{"count":len(proc_samples_final),"p50":_percentile(proc_samples_final,.5),
                    "p95":_percentile(proc_samples_final,.95),"max":max(proc_samples_final,default=None)},
                "publish_frequency_per_second":{"count":1,"p50":round(publish_events/elapsed_total,3),
                    "p95":round(publish_events/elapsed_total,3),"max":round(publish_events/elapsed_total,3)},
                "retry_count":{"count":1,"p50":retry_count,"p95":retry_count,"max":retry_count},
                "max_inflight":{"count":len(inflight_samples),"p50":_percentile(inflight_samples,.5),
                    "p95":_percentile(inflight_samples,.95),"max":max(inflight_samples,default=None)}}}
        failures=evaluate_mqtt_acceptance(report)
        phase251_report = report
        scenario_status["mqtt_security_ordering_and_acceptance"] = "passed" if not failures else "failed_closed"
        assert failures == [], {"failures":failures,"report":report}
        print("::notice title=Phase 2.5.1 MQTT PostgreSQL E2E::"+json.dumps(report,sort_keys=True,separators=(",",":")))
    except Exception as exc:
        try:
            if phase251_diagnostic is None:
                if ("http_config" in locals() and "http_request_start_index" in locals()
                        and http_sqlite_path.is_file()):
                    phase251_diagnostic = _safe_http_comparator_diagnostic(ctx=ctx,
                        sqlite_path=http_sqlite_path, manifest_path=http_manifest_path,
                        gateway_log_path=http_log_path, gateway_config=http_config, gateway_env=gateway_env,
                        process=proc, consumer=consumer, api_state=ctx["state"],
                        request_start_index=http_request_start_index, response_start_index=http_response_start_index,
                        started_at=http_comparator_started, scenario_status=scenario_status,
                        connection_checkpoint=connection_checkpoint, failure_stage=current_stage,
                        failure_reason=f"{current_stage}_{type(exc).__name__}")
                else:
                    queue_path = sqlite_path if sqlite_path.is_file() else None
                    queue_state = _mqtt_readonly_diagnostic_snapshot(queue_path) if queue_path else None
                    audit_counts = (queue_state or {}).get("audit", {})
                    source_ids = read_source_ids() if "read_source_ids" in locals() else set()
                    persisted_counts = _targeted_persisted_source_counts(ctx, source_ids)
                    connection_snapshot = connection_checkpoint("test_failure")
                    phase251_diagnostic = {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
                        "scenario_reached": current_stage, "scenario_status": dict(scenario_status),
                        "primary_failure": f"{current_stage}_{type(exc).__name__}",
                        "cleanup_status": "pending_pre_teardown",
                        "queue": queue_state["metrics"] if queue_state else None,
                        "workload_counts": {"durable_generated_ids": audit_counts.get("generated", {}).get("unique_ids"),
                            "attempted_ids": audit_counts.get("mqtt_publish_started", {}).get("unique_ids"),
                            "acknowledged_ids": audit_counts.get("acknowledged", {}).get("unique_ids"),
                            "persisted_telemetry_ids": persisted_counts["telemetry_ids"],
                            "persisted_receipt_ids": persisted_counts["receipt_ids"]},
                        "consumer": {"connected": consumer.connected.is_set(),
                            "queue_size": consumer._queue.qsize(),
                            "unfinished_tasks": consumer._queue.unfinished_tasks,
                            "metrics": dict(consumer.metrics)},
                        "runtime_connection_ownership": connection_snapshot,
                        "gateway_process": {"pid": proc.pid if proc else None,
                            "exit_status": proc.poll() if proc else None},
                        "gateway_log_summary": _gateway_log_summary(log_path),
                        "gateway_shutdown_status": _gateway_shutdown_snapshot(status_path),
                        "cleanup": {"gateway_terminated": False, "consumer_closed": False,
                            "opcua_simulator_stopped": False}}
            _try_write_phase251_diagnostics(phase251_diagnostic)
        except Exception as diagnostic_exc:
            print(f"Phase 2.5.1 diagnostic capture failed: {type(diagnostic_exc).__name__}", file=sys.stderr)
        if phase251_diagnostic is None:
            phase251_diagnostic = {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
                "scenario_reached": current_stage, "scenario_status": dict(scenario_status),
                "primary_failure": f"{current_stage}_{type(exc).__name__}",
                "primary_exception_class": type(exc).__name__,
                "primary_assertion": str(exc) if isinstance(exc, AssertionError) else None,
                "cleanup_status": "pending_pre_teardown", "http_response_status_counts": None,
                "consumer": None, "runtime_connection_ownership": None,
                "source_count": None, "durable_count": None, "attempted_count": None,
                "acknowledged_count": None, "persisted_count": None,
                "final_queue": None, "retry_state": None, "gateway_shutdown_status": None}
        else:
            phase251_diagnostic["primary_exception_class"] = type(exc).__name__
            phase251_diagnostic["primary_assertion"] = str(exc) if isinstance(exc, AssertionError) else None
        phase251_diagnostic["mqtt_steady_state_progress"] = mqtt_steady_state_progress[-60:]
        phase251_diagnostic["control_fault_status"] = _control_fault_snapshot(control, control_lock)
        _try_write_phase251_diagnostics(phase251_diagnostic)
        raise
    finally:
        cleanup = {"gateway_terminated": False, "consumer_closed": False,
            "opcua_simulator_stopped": False, "watcher_joined": False}
        watcher_stop.set(); watcher.join(timeout=5)
        cleanup["watcher_joined"] = not watcher.is_alive()
        if proc is not None and proc.poll() is None:
            proc.kill(); proc.wait(timeout=10)
        cleanup["gateway_terminated"] = proc is None or proc.poll() is not None
        _release_control_fault(control, control_lock, "persist")
        _release_control_fault(control, control_lock, "ack")
        consumer.close(drain_timeout=5)
        cleanup["consumer_closed"] = not any(worker.is_alive() for worker in consumer._workers)
        sim_stop.set(); sim_thread.join(timeout=10)
        cleanup["opcua_simulator_stopped"] = not sim_thread.is_alive()
        try:
            connection_checkpoint("after_test_cleanup")
        except Exception:
            pass
        if phase251_diagnostic is None:
            phase251_diagnostic = {"schema_version": 1, "tested_commit": os.getenv("GITHUB_SHA"),
                "scenario_reached": "complete", "scenario_status": dict(scenario_status),
                "primary_failure": None, "cleanup_status": "completed",
                "acceptance_report": phase251_report}
        phase251_diagnostic["scenario_status"] = dict(scenario_status)
        phase251_diagnostic["connection_checkpoints"] = connection_checkpoints
        phase251_diagnostic["mqtt_steady_state_progress"] = mqtt_steady_state_progress[-60:]
        phase251_diagnostic["control_fault_status_after_cleanup"] = _control_fault_snapshot(control, control_lock)
        phase251_diagnostic["cleanup_status"] = "completed" if all(cleanup.values()) else "incomplete"
        phase251_diagnostic["cleanup"] = cleanup
        _try_write_phase251_diagnostics(phase251_diagnostic)
        if sim_error: raise AssertionError("OPC UA simulator failed during the acceptance test")


@pytest.mark.integration
def test_phase252_mqtt_postgres_transport_contract(real_api_postgres, tmp_path):
    """Run the Phase 2.5.1 real MQTT transport contract under the Phase 2.5.2 TLS fixture."""
    if (os.getenv("ERPSON_MQTT_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"):
        pytest.skip("requires the dedicated Phase 2.5.2 disposable PostgreSQL MQTT workflow")
    return test_phase251_real_mqtt_postgres_transport_contract(real_api_postgres, tmp_path)


@pytest.mark.integration
def test_phase252_evidence_query_cost_is_measured_on_disposable_postgres(real_api_postgres, monkeypatch):
    """Reproduce scoped evidence-query overhead with a controlled disposable-Postgres delay."""
    if (os.getenv("ERPSON_PG_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"
            or os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"):
        pytest.skip("requires the dedicated disposable PostgreSQL MQTT workflow opt-in")
    from fastapi.testclient import TestClient
    from sqlalchemy.engine import make_url
    from phase252_gateway_mqtt_acceptance import (
        EVIDENCE_MAX_BATCH_SIZE, _ApiClient, _api_records_to_sets,
    )
    from backend.app import main

    ctx = real_api_postgres
    if ctx["remote_latency_mode"]:
        pytest.skip("evidence timing reproduction uses its own bounded pg_sleep injection")
    disposable_url = make_url(os.environ["ERPSON_PG_TEST_URL"])
    if (not disposable_url.drivername.startswith("postgresql")
            or disposable_url.host not in {"localhost", "127.0.0.1", "::1"}
            or disposable_url.port not in {None, 5432}
            or disposable_url.database not in {"erp_phase231", "erp_phase252_focused"}
            or disposable_url.username != "postgres"):
        raise RuntimeError("phase252_evidence_test_database_scope_invalid")
    with ctx["admin"].connect() as connection:
        server_version_num = int(connection.exec_driver_sql(
            "SELECT current_setting('server_version_num')::integer").scalar_one())
    if server_version_num // 10000 != 17:
        raise RuntimeError("phase252_evidence_test_postgres_version_invalid")
    assert (ctx["tenant_id"], ctx["factory_id"], ctx["gateway_id"]) == (
        "phase22-int-tenant-a", "phase231-ci-factory-a", "phase231-ci-gateway-a")

    token = "phase252-disposable-evidence-test-" + uuid4().hex
    identity = "phase22-int-tenant-a/phase231-ci-factory-a/phase231-ci-gateway-a"
    monkeypatch.setenv("ERPSON_MQTT_TEST_EVIDENCE_TOKEN", token)
    monkeypatch.setattr(main, "APP_ENV", "cloud_test")
    monkeypatch.setattr(main, "POOL_SIZE", 3)
    monkeypatch.setattr(main, "MAX_OVERFLOW", 0)
    monkeypatch.setattr(main, "_mqtt_gateway_config", lambda: ({identity: "test-only"}, {}))
    evidence_consumer = type("_EvidenceConsumer", (), {})()
    evidence_consumer.persist_batch = main.persist_batch_sync
    monkeypatch.setattr(main, "mqtt_ingestion_consumer", evidence_consumer)

    ids = [str(uuid4()) for _ in range(3500)]
    timestamp = datetime.now(timezone.utc)
    payload_hash = hashlib.sha256(b"phase252-disposable-evidence-query-test").hexdigest()
    telemetry_rows = [{
        "message_id": message_id,
        "tenant_id": ctx["tenant_id"],
        "factory_id": ctx["factory_id"],
        "gateway_id": ctx["gateway_id"],
        "machine_id": ctx["machine_ids"][index % len(ctx["machine_ids"])],
        "timestamp": timestamp,
        "gateway_received_at": timestamp,
        "received_at": timestamp,
        "source": "simulation",
        "quality": "GOOD",
        "values_json": {"phase252_evidence_timing": True},
    } for index, message_id in enumerate(ids)]
    receipt_rows = [{
        "message_id": message_id,
        "tenant_id": ctx["tenant_id"],
        "factory_id": ctx["factory_id"],
        "gateway_id": ctx["gateway_id"],
        "payload_hash": payload_hash,
        "accepted_at": timestamp,
        "disposition": "inserted",
    } for message_id in ids]
    scoped_query_delay_seconds = 0.05
    delay_samples: list[float] = []
    engine = ctx["runtime_engine"]

    def inject_postgres_query_delay(_connection, cursor, statement, _parameters,
                                    _context, _executemany):
        normalized = statement.casefold()
        if ("group by" in normalized and "message_id" in normalized
                and ("from telemetry " in normalized
                    or "from telemetry_ingestion_receipts " in normalized)):
            delay_started_ns = time.perf_counter_ns()
            cursor.execute(f"SELECT pg_sleep({scoped_query_delay_seconds})")
            delay_samples.append((time.perf_counter_ns() - delay_started_ns) / 1_000_000)

    control = {"cohort_count": len(ids), "controlled_postgres_delay_ms":
        scoped_query_delay_seconds * 1000, "runs": []}
    client = TestClient(main.app)
    try:
        from sqlalchemy import delete, insert
        with ctx["AdminSession"].begin() as db:
            for start in range(0, len(ids), 500):
                db.execute(insert(main.Telemetry), telemetry_rows[start:start + 500])
                db.execute(insert(main.TelemetryIngestionReceipt), receipt_rows[start:start + 500])

        event.listen(engine, "before_cursor_execute", inject_postgres_query_delay)
        for batch_size in (250, EVIDENCE_MAX_BATCH_SIZE):
            delay_count_before = len(delay_samples)
            api = _ApiClient("http://testserver", token, evidence_batch_size=batch_size)
            api.client.close()
            api.client = client
            origin_ns = time.monotonic_ns()
            try:
                evidence = api.query_evidence(set(ids), timing_origin_monotonic_ns=origin_ns)
            finally:
                api.client = None
            telemetry_ids, receipt_ids, duplicate_telemetry, duplicate_receipts = (
                _api_records_to_sets(set(ids), evidence))
            timing = evidence["evidence_query_timing"]
            expected_requests = (len(ids) + batch_size - 1) // batch_size
            expected_query_count = expected_requests * 2
            delay_count = len(delay_samples) - delay_count_before
            assert len(telemetry_ids) == len(receipt_ids) == len(ids)
            assert duplicate_telemetry == duplicate_receipts == 0
            assert timing["request_count"] == expected_requests
            assert len(timing["requests"]) == expected_requests
            assert delay_count == expected_query_count
            assert timing["database_query_ms"]["total"] >= (
                scoped_query_delay_seconds * 1000 * expected_query_count * 0.9)
            assert all(row["http_elapsed_ms"] >= row["database_query_ms"]["total"]
                for row in timing["requests"])
            control["runs"].append({
                "batch_size": batch_size,
                "request_count": timing["request_count"],
                "database_query_count": delay_count,
                "request_total_ms": timing["request_total_ms"],
                "database_query_ms": timing["database_query_ms"],
                "requests": timing["requests"],
                "exact_cohort_reconciled": len(telemetry_ids) == len(receipt_ids) == len(ids),
            })
        assert control["runs"][0]["request_count"] == 14
        assert control["runs"][1]["request_count"] == 4
        assert control["runs"][0]["database_query_count"] == 28
        assert control["runs"][1]["database_query_count"] == 8
        assert control["runs"][1]["request_total_ms"] < control["runs"][0]["request_total_ms"]
        assert control["runs"][1]["database_query_ms"]["total"] < control["runs"][0]["database_query_ms"]["total"]
    finally:
        try:
            event.remove(engine, "before_cursor_execute", inject_postgres_query_delay)
        except Exception:
            pass
        client.close()
        from sqlalchemy import delete
        with ctx["AdminSession"].begin() as db:
            db.execute(delete(main.TelemetryIngestionReceipt).where(
                main.TelemetryIngestionReceipt.message_id.in_(ids)))
            db.execute(delete(main.Telemetry).where(main.Telemetry.message_id.in_(ids)))
    print("PHASE252_EVIDENCE_QUERY_COST " + json.dumps(control, sort_keys=True, separators=(",", ":")))


@pytest.mark.integration
def test_phase252_disposable_postgres_mqtt_acceptance(real_api_postgres, monkeypatch):
    """Exercise the full 2-second/3,500-record MQTT acceptance on disposable PostgreSQL 17."""
    if (os.getenv("ERPSON_PG_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_MQTT_TEST_ENABLE") != "1"
            or os.getenv("ERPSON_CI_ROLE_SETUP_E2E") != "1"
            or os.getenv("ERPSON_DISPOSABLE_PG_E2E") != "1"):
        pytest.skip("requires the dedicated disposable PostgreSQL MQTT workflow opt-in")
    from argparse import Namespace
    from sqlalchemy.engine import make_url
    from api_fixture_lifecycle import stop_fixture_server
    from backend.scripts.disposable_pg_preflight import write_disposable_budget_from_admin
    from phase252_gateway_mqtt_acceptance import _new_report, write_report
    from cloud_integration_report import sanitize_gateway_mqtt

    ctx = real_api_postgres
    runner_temp = Path(os.environ.get("RUNNER_TEMP", "/tmp")).resolve()
    workdir = runner_temp / "phase252-gateway-mqtt"
    report_path = workdir / "phase252-mqtt-postgres-report.json"
    remote_latency_control_dir = workdir / "remote-latency-controller"
    report_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    report_path.parent.chmod(0o700)
    if ctx["remote_latency_mode"]:
        remote_latency_control_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        remote_latency_control_dir.chmod(0o700)
    sha = os.getenv("GITHUB_SHA", "")
    run_id = os.getenv("GITHUB_RUN_ID", "")
    if not re.fullmatch(r"[0-9a-f]{40}", sha) or not re.fullmatch(r"[0-9]{1,20}", run_id):
        pytest.skip("requires the exact GitHub commit and run identity")

    args = Namespace(workdir=str(workdir), tested_commit=sha)
    initial_report = _new_report(args)
    initial_report["failure_category"] = "disposable_test_setup_incomplete"
    initial_report["failed_conditions"] = ["disposable_test_setup_incomplete"]
    write_report(initial_report, report_path)

    runtime_url = make_url(ctx["runtime_url"])
    runtime_query = dict(runtime_url.query)
    runtime_query.update({"sslmode": "disable", "options": f"-csearch_path={ctx['schema']}"})
    runtime_url = runtime_url.set(query=runtime_query)
    runtime_dsn = runtime_url.render_as_string(hide_password=False)
    budget_path = runner_temp / "phase252-disposable-connection-budget.json"
    diagnostics_path = runner_temp / "phase252-disposable-database-diagnostics.jsonl"
    app_name = ctx["app_name"]
    for key, value in {
        "APP_ENV": "cloud_test",
        "ERPSON_DISPOSABLE_PG_E2E": "1",
        "ERPSON_PG_TEST_ENABLE": "1",
        "ERPSON_CI_ROLE_SETUP_E2E": "1",
        "ERPSON_PHASE252_TEST_ROLE": ctx["role"],
        "ERPSON_PHASE252_TEST_SCHEMA": ctx["schema"],
        "DATABASE_URL": runtime_dsn,
        "ERPSON_EXPECTED_DB_HOST": str(runtime_url.host),
        "ERPSON_DB_PROCESS_LABEL": "cloud_api",
        "ERPSON_DB_POOL_SIZE": "3",
        "ERPSON_DB_MAX_OVERFLOW": "0",
        "ERPSON_DB_API_PROCESS_COUNT": "1",
        "ERPSON_DB_RESERVED_CONNECTIONS": "1",
        "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET": "0",
        "ERPSON_DB_APPLICATION_NAME": app_name,
        "ERPSON_DB_API_APPLICATION_NAME": app_name,
        "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME": "",
        "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE": str(ctx["registry"]),
        "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT": str(budget_path),
        "ERPSON_CLOUD_DIAGNOSTICS_FILE": str(diagnostics_path),
        "GATEWAY_TOKEN": ctx["token"],
        "ERPSON_CLOUD_TEST_GATEWAY_TOKEN": ctx["token"],
    }.items():
        monkeypatch.setenv(key, value)
    for key in (
        "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL_RAW",
        "ERPSON_CLOUD_CLEANUP_DATABASE_URL", "ERPSON_FIXTURE_DATABASE_URL",
        "ERPSON_SUPABASE_CA_B64", "ERPSON_SUPABASE_PROJECT_REF", "SUPABASE_URL",
        "ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED",
    ):
        monkeypatch.delenv(key, raising=False)
    diagnostics_path.write_text("", encoding="utf-8")
    diagnostics_path.chmod(0o600)

    # Release the fixture's in-process API and all runtime-role sessions before the runner
    # starts its one production API process; otherwise the reserved slot would be misrepresented.
    stop_fixture_server(ctx, timeout=10)
    ctx["runtime_engine"].dispose()
    setup_stage = "disposable_preflight"
    try:
        write_disposable_budget_from_admin(
            runtime_url=runtime_dsn,
            admin_url=os.environ["ERPSON_PG_TEST_URL"],
            role=ctx["role"], schema=ctx["schema"],
            report_path=str(budget_path), runner_temp=str(runner_temp))
        setup_stage = "acceptance_runner"
        from backend.scripts.disposable_pg_preflight import disposable_pg_environment_is_valid
        if not disposable_pg_environment_is_valid():
            raise RuntimeError("disposable_database_profile_invalid")
        cli_env_keys = (
            "PATH", "HOME", "TMPDIR", "RUNNER_TEMP", "GITHUB_SHA", "GITHUB_RUN_ID",
            "APP_ENV", "ERPSON_DISPOSABLE_PG_E2E", "PHASE252_INITIAL_DRAIN_DELAY_TEST",
            "ERPSON_PHASE252_REMOTE_TXN_LATENCY_TEST", "ERPSON_PG_TEST_ENABLE",
            "ERPSON_CI_ROLE_SETUP_E2E",
            "ERPSON_PHASE252_TEST_ROLE", "ERPSON_PHASE252_TEST_SCHEMA",
            "DATABASE_URL", "ERPSON_PG_TEST_URL", "ERPSON_EXPECTED_DB_HOST",
            "ERPSON_DB_PROCESS_LABEL", "ERPSON_DB_POOL_SIZE", "ERPSON_DB_MAX_OVERFLOW",
            "ERPSON_DB_API_PROCESS_COUNT", "ERPSON_DB_RESERVED_CONNECTIONS",
            "ERPSON_DB_ADDITIONAL_RUNTIME_POOL_BUDGET", "ERPSON_DB_APPLICATION_NAME",
            "ERPSON_DB_API_APPLICATION_NAME", "ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME",
            "ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", "ERPSON_CLOUD_CONNECTION_BUDGET_REPORT",
            "ERPSON_CLOUD_DIAGNOSTICS_FILE", "GATEWAY_TOKEN", "ERPSON_CLOUD_TEST_GATEWAY_TOKEN",
            "MQTT_HOST", "MQTT_PORT", "MQTT_TLS_CA", "MQTT_DATA_DIR", "MQTT_USERNAME",
            "MQTT_PASSWORD", "MQTT_ACK_SECRET", "AUTHORIZED_GATEWAYS", "MQTT_ACK_SECRETS",
            "ERPSON_MQTT_TEST_CONTAINER", "ERPSON_MQTT_GATEWAY_USERNAME",
            "ERPSON_MQTT_GATEWAY_PASSWORD", "ERPSON_MQTT_CONSUMER_USERNAME",
            "ERPSON_MQTT_CONSUMER_PASSWORD", "ERPSON_MQTT_OTHER_USERNAME",
            "ERPSON_MQTT_OTHER_PASSWORD", "ERPSON_MQTT_ACK_SECRET",
            "ERPSON_MQTT_TEST_FAULT_INJECTION_ENABLED", "ERPSON_MQTT_TEST_FAULT_CONTROL_DIR",
        )
        cli_env = {key: os.environ[key] for key in cli_env_keys if key in os.environ}
        cli_env.update({
            "RUNNER_TEMP": str(runner_temp),
            "GITHUB_SHA": sha,
            "GITHUB_RUN_ID": run_id,
            "GITHUB_RUN_ATTEMPT": os.getenv("GITHUB_RUN_ATTEMPT", "1"),
            "PYTHONUNBUFFERED": "1",
        })
        if ctx["remote_latency_mode"]:
            cli_env.update({
                PHASE252_REMOTE_LATENCY_TEST_ENV: "1",
                "ERPSON_PHASE252_REMOTE_LATENCY_CONTROL_DIR": str(remote_latency_control_dir),
            })
        for forbidden in (
            "ERPSON_CLOUD_RUNTIME_DATABASE_URL", "ERPSON_CLOUD_RUNTIME_DATABASE_URL_RAW",
            "ERPSON_CLOUD_CLEANUP_DATABASE_URL", "ERPSON_FIXTURE_DATABASE_URL",
            "ERPSON_SUPABASE_CA_B64", "ERPSON_CLOUD_GATEWAY_MQTT_E2E_ENABLED",
            "SUPABASE_URL",
        ):
            cli_env.pop(forbidden, None)
        cli_command = [
            sys.executable, str(ROOT / "scripts/cloud_gateway_mqtt_e2e.py"),
            "--workdir", str(workdir), "--report", str(report_path), "--tested-commit", sha,
        ]
        if ctx["remote_latency_mode"]:
            cli_result = _run_phase252_cli_with_latency_controller(
                cli_command, cwd=ROOT, env=cli_env,
                log_path=workdir / "phase252-remote-latency-controller.log",
                admin_engine=ctx["admin_engine"], schema=ctx["schema"],
                control_dir=remote_latency_control_dir,
                runtime_role=ctx["role"], runtime_application_name=ctx["app_name"])
        else:
            cli_result = subprocess.run(cli_command, cwd=ROOT, env=cli_env,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
        raw_report = json.loads(report_path.read_text(encoding="utf-8"))
        if raw_report.get("failure_category") == "disposable_test_setup_incomplete":
            raise RuntimeError("protected_cli_report_not_written")
    except BaseException as exc:
        safe_exception_classes = {"AssertionError", "ConnectionError", "ImportError",
            "IntegrityError", "ModuleNotFoundError", "OperationalError", "OSError",
            "ProgrammingError", "RuntimeError", "TimeoutError", "ValueError"}
        safe_exception_class = type(exc).__name__ if type(exc).__name__ in safe_exception_classes else "other"
        failed = _new_report(args)
        failed.update({"status": "failed", "passed": False,
            "failure_category": "disposable_test_setup_failed",
            "failed_conditions": ["disposable_test_setup_failed"]})
        clean_failed = write_report(failed, report_path)
        if ctx["remote_latency_mode"]:
            write_remote_latency_evidence(workdir / "phase252-remote-transaction-latency.json", {
                "schema_version": 1,
                "profile": "disposable_postgresql_remote_transaction_latency",
                "enabled": False,
                "remote_latency_passed": False,
                "acceptance_outcome": {"status": "failed", "passed": False,
                    "failure_category": "disposable_test_setup_failed"},
                "evidence_failed_conditions": ["remote_latency_workload_not_started"],
            })
        setup_evidence = {"stage": setup_stage, "exception_class": safe_exception_class,
            "failure_category": clean_failed.get("failure_category")}
        print("::error title=Phase 2.5.2 disposable setup::"
            + json.dumps(setup_evidence, sort_keys=True, separators=(",", ":")), flush=True)
        raise AssertionError("Phase 2.5.2 disposable test setup failed; sanitized report was retained") from None

    clean = sanitize_gateway_mqtt(raw_report, requested=True)
    remote_latency_evidence = None
    remote_latency_failures: list[str] = []
    if ctx["remote_latency_mode"]:
        from phase252_gateway_mqtt_acceptance import MACHINES as PHASE252_MACHINE_IDS
        remote_latency_evidence = build_remote_latency_evidence(
            controller=getattr(cli_result, "remote_latency_controller", {}),
            final_sequence_count=getattr(cli_result, "remote_latency_final_sequence_count", None),
            transaction_rows=getattr(cli_result, "remote_latency_transaction_rows", []),
            active_duration_seconds=getattr(cli_result, "remote_latency_active_duration_seconds", None),
            workdir=workdir, cli_report=clean, machine_ids=PHASE252_MACHINE_IDS)
        remote_queue = remote_latency_evidence.get("queue_during_latency_window") or {}
        remote_queue_summary = {key: value for key, value in remote_queue.items()
            if key != "measurements"}
        remote_stages = remote_latency_evidence.get("per_id_gateway_stage_trace") or {}
        remote_readiness = remote_latency_evidence.get("initial_readiness") or {}
        remote_readiness_recovery = remote_latency_evidence.get(
            "initial_readiness_recovery_capture") or {}
        remote_readiness_stages = remote_latency_evidence.get("per_id_readiness_stage_trace") or {}
        remote_readiness_delay = remote_readiness.get("database_delay") or {}
        remote_clock = remote_latency_evidence.get("clock_comparability") or {}
        remote_delay = remote_latency_evidence.get("database_delay") or {}
        api_health = remote_latency_evidence.get("api_health_sampling") or {}
        api_timing = remote_latency_evidence.get("api_transaction_timing_after") or {}
        persistence_timing = api_timing.get("persistence_timing")
        persistence_timing = persistence_timing if isinstance(persistence_timing, dict) else {}
        transaction_timing = persistence_timing.get("db_transaction_ms")
        transaction_timing = transaction_timing if isinstance(transaction_timing, dict) else {}
        if remote_latency_evidence.get("production_gateway_and_api") is not True:
            remote_latency_failures.append("production_gateway_and_api_workload_not_proven")
        if remote_latency_evidence.get("configured_delay_profiles_ms") != {
                "readiness": {"minimum": 1800, "maximum": 1800},
                "sustained": {"minimum": 1800, "maximum": 3000}}:
            remote_latency_failures.append("remote_latency_delay_profiles_not_proven")
        trace_reset = remote_latency_evidence.get("synthetic_ack_trace_reset") or {}
        if trace_reset.get("verified") is not True:
            remote_latency_failures.append("remote_latency_sustained_stage_trace_reset_not_proven")
        if remote_latency_evidence.get("machine_count") != 3:
            remote_latency_failures.append("remote_latency_machine_count_not_three")
        if remote_latency_evidence.get("poll_interval_seconds") != 2:
            remote_latency_failures.append("remote_latency_poll_interval_not_two_seconds")
        if remote_latency_evidence.get("at_least_120_seconds_active") is not True:
            remote_latency_failures.append("remote_latency_active_window_under_120_seconds")
        if (remote_readiness.get("readiness_passed") is not True
                or remote_readiness.get("timed_out") is not False):
            remote_latency_failures.append("remote_latency_initial_readiness_gate_not_passed")
        if (remote_readiness.get("timeout_seconds") != 20.0
                or remote_readiness.get("max_oldest_live_pending_age_seconds") != 5.0
                or remote_readiness.get("waited_seconds") is None
                or remote_readiness.get("waited_seconds") > 20.0):
            remote_latency_failures.append("remote_latency_initial_readiness_bounds_invalid")
        if (type(remote_readiness_recovery.get("attempted")) is not bool
                or (remote_readiness_recovery.get("attempted") is True
                    and (remote_readiness_recovery.get("wait_succeeded") is not True
                        or remote_readiness_recovery.get("capture_passed") is not True))):
            remote_latency_failures.append("remote_latency_readiness_recovery_capture_not_proven")
        readiness_observed = remote_readiness_delay.get("observed_sleep_ms") or {}
        if (remote_readiness_stages.get("available") is not True
                or remote_readiness_stages.get("all_three_machines_observed") is not True
                or remote_readiness_stages.get("all_three_machines_completed") is not True
                or remote_readiness_stages.get("all_three_machines_ordered") is not True
                or remote_readiness_stages.get("all_three_machines_fully_correlated") is not True
                or type(remote_readiness_stages.get("selected_source_ids")) is not int
                or remote_readiness_stages["selected_source_ids"] < 3
                or type(remote_readiness_stages.get("fully_correlated_ordered_stage_count")) is not int
                or remote_readiness_stages["fully_correlated_ordered_stage_count"] < 3
                or remote_readiness_stages.get("source_ids_truncated") is not False
                or remote_readiness_stages.get("truncated_event_message_count") != 0):
            remote_latency_failures.append("remote_latency_initial_readiness_stage_trace_incomplete")
        if (type(remote_readiness_delay.get("committed_delayed_transaction_count")) is not int
                or remote_readiness_delay["committed_delayed_transaction_count"] < 1
                or remote_readiness_delay.get("requested_values_within_1800_3000_ms") is not True
                or type(readiness_observed.get("min")) not in {int, float}
                or readiness_observed["min"] < 1700):
            remote_latency_failures.append("remote_latency_initial_readiness_database_delay_not_proven")
        if (remote_latency_evidence.get("healthy_workload_window_seconds") is None
                or remote_latency_evidence["healthy_workload_window_seconds"] < 120):
            remote_latency_failures.append("healthy_workload_window_under_120_seconds")
        observed_delay = remote_delay.get("observed_sleep_ms") or {}
        if (type(remote_delay.get("committed_delayed_transaction_count")) is not int
                or remote_delay["committed_delayed_transaction_count"] < 1
                or remote_delay.get("requested_values_within_1800_3000_ms") is not True
                or type(observed_delay.get("count")) is not int
                or observed_delay["count"] < 1
                or type(observed_delay.get("min")) not in {int, float}
                or observed_delay["min"] < 1700):
            remote_latency_failures.append("remote_transaction_delay_not_proven")
        if (type(api_health.get("sample_count")) is not int or api_health["sample_count"] < 20
                or type(api_health.get("available_sample_count")) is not int
                or api_health["available_sample_count"] < 20
                or type(api_health.get("fresh_sample_count")) is not int
                or api_health["fresh_sample_count"] < 20
                or type(api_health.get("api_process_alive_sample_count")) is not int
                or api_health["api_process_alive_sample_count"] < 20
                or type(api_health.get("gateway_process_alive_sample_count")) is not int
                or api_health["gateway_process_alive_sample_count"] < 20
                or type(api_health.get("coverage_seconds")) not in {int, float}
                or api_health["coverage_seconds"] < 100):
            remote_latency_failures.append("remote_latency_api_health_sampling_incomplete")
        if (type(transaction_timing.get("count")) is not int
                or transaction_timing["count"] < 1
                or type(transaction_timing.get("max")) not in {int, float}
                or transaction_timing["max"] < 1700):
            remote_latency_failures.append("remote_latency_api_transaction_timing_not_proven")
        if (type(remote_queue.get("coverage_seconds")) not in {int, float}
                or remote_queue["coverage_seconds"] < 100
                or type(remote_queue.get("sample_count")) is not int
                or remote_queue["sample_count"] < 90):
            remote_latency_failures.append("remote_latency_queue_sampling_incomplete")
        selected_stage_id_count = remote_stages.get("selected_source_ids")
        complete_stage_id_count = remote_stages.get("complete_required_stage_count")
        ordered_stage_id_count = remote_stages.get("ordered_required_stage_count")
        if (remote_stages.get("available") is not True
                or remote_stages.get("all_three_machines_observed") is not True
                or remote_stages.get("all_three_machines_completed") is not True
                or remote_stages.get("all_three_machines_ordered") is not True
                or remote_stages.get("source_ids_truncated") is not False
                or remote_stages.get("truncated_event_message_count") != 0
                or remote_stages.get("source_manifest_read_succeeded") is not True
                or remote_stages.get("source_manifest_missing_id_count") != 0
                or remote_stages.get("source_manifest_id_match_count") != selected_stage_id_count
                or remote_stages.get("all_three_machines_fully_correlated") is not True
                or type(remote_stages.get("fully_correlated_ordered_stage_count")) is not int
                or remote_stages["fully_correlated_ordered_stage_count"] < 3
                or type(selected_stage_id_count) is not int or selected_stage_id_count < 3
                or type(complete_stage_id_count) is not int
                or complete_stage_id_count != selected_stage_id_count
                or type(ordered_stage_id_count) is not int
                or ordered_stage_id_count != selected_stage_id_count):
            remote_latency_failures.append("remote_latency_per_id_stage_trace_incomplete")
        if remote_clock.get("cross_process_clock_comparable") is not True:
            remote_latency_failures.append("remote_latency_cross_process_clock_comparability_unverified")
        remote_latency_evidence["evidence_failed_conditions"] = remote_latency_failures
        remote_latency_evidence["remote_latency_passed"] = not remote_latency_failures
        write_remote_latency_evidence(
            workdir / "phase252-remote-transaction-latency.json", remote_latency_evidence)
        remote_summary = {
            "status": clean.get("status"), "passed": clean.get("passed"),
            "remote_latency_passed": not remote_latency_failures,
            "evidence_failed_conditions": remote_latency_failures,
            "configured_delay_profiles_ms": remote_latency_evidence.get("configured_delay_profiles_ms"),
            "synthetic_ack_trace_reset": trace_reset,
            "active_latency_window_seconds": remote_latency_evidence.get("active_latency_window_seconds"),
            "healthy_workload_window_seconds": remote_latency_evidence.get("healthy_workload_window_seconds"),
            "initial_readiness": remote_readiness,
            "initial_readiness_recovery_capture": remote_readiness_recovery,
            "per_id_readiness_stage_trace": {key: value for key, value in remote_readiness_stages.items()
                if key != "records"},
            "database_delay": remote_latency_evidence.get("database_delay"),
            "database_activity_during_latency_window": remote_latency_evidence.get(
                "database_activity_during_latency_window"),
            "api_transaction_timing_after": remote_latency_evidence.get("api_transaction_timing_after"),
            "api_health_sampling": remote_latency_evidence.get("api_health_sampling"),
            "queue_during_latency_window": remote_queue_summary,
            "batch_scheduling": remote_latency_evidence.get("batch_scheduling"),
            "per_id_gateway_stage_trace": {key: value for key, value in
                (remote_latency_evidence.get("per_id_gateway_stage_trace") or {}).items()
                if key != "records"},
            "clock_comparability": remote_latency_evidence.get("clock_comparability"),
            "final_queue_zero": remote_latency_evidence.get("final_queue_zero"),
            "scenario_results": clean.get("scenario_results"),
            "connection_budget": clean.get("connection_budget"),
        }
        print("PHASE252_REMOTE_LATENCY_SUMMARY " +
            json.dumps(remote_summary, sort_keys=True, separators=(",", ":")))
    assert (cli_result.returncode == 0) is (clean.get("passed") is True)
    evidence = {"status": clean.get("status"), "passed": clean.get("passed"),
        "cli_exit_code": cli_result.returncode,
        "tested_commit": clean.get("tested_commit"), "github_run_id": clean.get("github_run_id"),
        "run_id": clean.get("run_id"), "failure_stage": clean.get("failure_stage"),
        "failure_code": clean.get("failure_code"),
        "startup_diagnostic": clean.get("startup_diagnostic"),
        "workload_started": clean.get("workload_started"),
        "cleanup_attempted": clean.get("cleanup_attempted"),
        "cleanup_succeeded": clean.get("cleanup_succeeded"),
        "api_process_alive_at_failure": clean.get("api_process_alive_at_failure"),
        "api_process_returncode_at_failure": clean.get("api_process_returncode_at_failure"),
        "api_startup_diagnostic": clean.get("api_startup_diagnostic"),
        "api_readiness": clean.get("api_readiness"),
        "gateway_startup_diagnostic": clean.get("gateway_startup_diagnostic"),
        "gateway_failure_diagnostic": clean.get("gateway_failure_diagnostic"),
        "gateway_process_present_at_failure": clean.get("gateway_process_present_at_failure"),
        "gateway_process_alive_at_failure": clean.get("gateway_process_alive_at_failure"),
        "gateway_process_returncode_at_failure": clean.get("gateway_process_returncode_at_failure"),
        "steady_window_diagnostic": clean.get("steady_window_diagnostic"),
        "cleanup_failure_category": clean.get("cleanup_failure_category"),
        "cleanup_failure_stage": clean.get("cleanup_failure_stage"),
        "cleanup_failure_code": clean.get("cleanup_failure_code"),
        "shutdown_components": clean.get("shutdown_components"),
        "scenario_results": clean.get("scenario_results"),
        "initial_witness_evidence": clean.get("initial_witness_evidence"),
        "initial_queue_drain_evidence": clean.get("initial_queue_drain_evidence"),
        "source_count": clean.get("independent_source_count"),
        "historical_count": clean.get("seeded_historical_count"),
        "ack_count": clean.get("application_ack_count"),
        "telemetry_count": clean.get("telemetry_count"), "receipt_count": clean.get("receipt_count"),
        "connection_budget": clean.get("connection_budget"),
        "final_queue": clean.get("final_queue_measurements"),
        "remote_transaction_latency": remote_summary if remote_latency_evidence is not None else None,
        "failed_condition_count": len(clean.get("failed_conditions", []))}
    print("PHASE252_DISPOSABLE_ACCEPTANCE " + json.dumps(evidence, sort_keys=True, separators=(",", ":")))
    if clean.get("passed") is not True:
        failure_evidence = {
            "failure_category": clean.get("failure_category"),
            "failure_stage": clean.get("failure_stage"),
            "failure_code": clean.get("failure_code"),
            "startup_diagnostic": clean.get("startup_diagnostic"),
            "workload_started": clean.get("workload_started"),
            "cleanup_attempted": clean.get("cleanup_attempted"),
            "seeded_historical_count": clean.get("seeded_historical_count"),
            "api_process_alive_at_failure": clean.get("api_process_alive_at_failure"),
            "api_process_returncode_at_failure": clean.get("api_process_returncode_at_failure"),
            "api_startup_diagnostic": clean.get("api_startup_diagnostic"),
            "api_readiness": clean.get("api_readiness"),
            "gateway_startup_diagnostic": clean.get("gateway_startup_diagnostic"),
            "gateway_failure_diagnostic": clean.get("gateway_failure_diagnostic"),
            "gateway_process_present_at_failure": clean.get("gateway_process_present_at_failure"),
            "gateway_process_alive_at_failure": clean.get("gateway_process_alive_at_failure"),
            "gateway_process_returncode_at_failure": clean.get("gateway_process_returncode_at_failure"),
            "steady_workload_duration_seconds": clean.get("steady_workload_duration_seconds"),
            "steady_window_diagnostic": clean.get("steady_window_diagnostic"),
            "cleanup_failure_category": clean.get("cleanup_failure_category"),
            "cleanup_failure_stage": clean.get("cleanup_failure_stage"),
            "cleanup_failure_code": clean.get("cleanup_failure_code"),
            "cleanup_succeeded": clean.get("cleanup_succeeded"),
            "shutdown_components": clean.get("shutdown_components"),
            "failed_conditions": clean.get("failed_conditions"),
            "remote_latency_evidence_failed_conditions": remote_latency_failures,
            "scenario_results": clean.get("scenario_results"),
            "initial_witness_evidence": clean.get("initial_witness_evidence"),
            "initial_queue_drain_evidence": clean.get("initial_queue_drain_evidence"),
            "steady_workload_duration_seconds": clean.get("steady_workload_duration_seconds"),
            "live_source_ids_during_history": clean.get("live_source_ids_during_history"),
            "historical_acks_during_live_window": clean.get("historical_acks_during_live_window"),
            "independent_source_count": clean.get("independent_source_count"),
            "application_ack_count": clean.get("application_ack_count"),
            "telemetry_count": clean.get("telemetry_count"),
            "receipt_count": clean.get("receipt_count"),
            "final_queue_measurements": clean.get("final_queue_measurements"),
        }
        print("::error title=Phase 2.5.2 disposable acceptance::"
            + json.dumps(failure_evidence, sort_keys=True, separators=(",", ":")), flush=True)
        raise AssertionError("Phase 2.5.2 acceptance failed; sanitized evidence is in the report")
    if remote_latency_failures:
        raise AssertionError("Phase 2.5.2 remote-latency evidence is incomplete; sanitized evidence was retained")
