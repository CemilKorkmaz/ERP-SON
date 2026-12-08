#!/usr/bin/env python3
"""Optional real-path cloud smoke: OPC UA simulator -> Gateway -> SQLite -> FastAPI -> Supabase.

This is not the 600-second direct HTTP benchmark. It uses a fresh runner-temp SQLite file,
scopes all cloud writes to the dedicated phase231 CI fixture, tracks run-generated IDs, and
uses the restricted cleanup identity for compensation. Never run against a factory PLC.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.scripts.cloud_ci_roles import (GATEWAY, MACHINES, PROJECT_REF, TENANT_A, FACTORY)

SHUTDOWN_STAGE_KEYS = (
    "signal_received", "collector_stopped", "drain_started", "drain_finished",
    "sender_workers_stopped", "heartbeat_stopped", "opcua_disconnected", "http_client_closed",
    "sqlite_closed", "main_coroutine_finished", "asyncio_run_shutdown_started",
    "default_executor_shutdown", "process_exited",
)
REPORT_KEYS = (
    "test", "project_ref", "duration_seconds", "simulator_started", "gateway_started",
    "fastapi_ready", "gateway_process_exit_zero", "gateway_exit_code", "shutdown_reason",
    "shutdown_duration_seconds", "queue_drain_duration_seconds", "shutdown_parent_budget_seconds",
    "shutdown_stages", "shutdown_failure_stage", "opcua_disconnect_fallback", "total_generated_messages",
    "unique_telemetry_ids", "unique_receipt_ids", "acknowledged_messages", "pending_messages",
    "in_flight_messages", "in_flight_messages_at_shutdown", "retry_count", "duplicate_count", "duplicate_enqueue_count",
    "lost_unaccounted_messages", "telemetry_count", "receipt_count", "machine_count",
    "source_opcua_only", "message_id_integrity", "gateway_sqlite_queue_start",
    "gateway_sqlite_queue_end", "gateway_sqlite_error_queue_end", "gateway_sqlite_blocked_end",
    "opcua_to_db_persist_ms_p50", "opcua_to_db_persist_ms_p95", "cleanup_attempted",
    "cleanup_succeeded", "e2e_passed", "failed_conditions", "passed", "failure",
)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def shutdown_budget(config: dict) -> float:
    """Collector deadline + queue-drain budget + one bounded HTTP request + small close margin."""
    collector = float(config.get("shutdown_collector_timeout_seconds", 12))
    drain = float(config.get("shutdown_drain_timeout_seconds", 20))
    request = sum(float(config.get(key, default)) for key, default in (
        ("http_connect_timeout_seconds", 2), ("http_read_timeout_seconds", 5),
        ("http_write_timeout_seconds", 5), ("http_pool_timeout_seconds", 2)))
    return round(collector + drain + request + 5, 3)


def sanitized_shutdown_stages(raw: object) -> dict:
    """Keep only the fixed stage names and boolean/numeric timing fields."""
    raw = raw if isinstance(raw, dict) else {}
    result = {}
    for stage in SHUTDOWN_STAGE_KEYS:
        item = raw.get(stage, {})
        item = item if isinstance(item, dict) else {}
        elapsed = item.get("elapsed_seconds")
        duration = item.get("duration_seconds")
        result[stage] = {
            "completed": item.get("completed") is True,
            "elapsed_seconds": elapsed if isinstance(elapsed, (int, float)) else None,
            "duration_seconds": duration if isinstance(duration, (int, float)) else None,
        }
    return result


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    values.sort()
    return round(values[min(len(values) - 1, int((len(values) - 1) * fraction))], 2)


def gateway_config(endpoint: str, sqlite_path: Path, config_path: Path) -> None:
    machines = []
    for machine_id in MACHINES:
        machines.append({"machine_id": machine_id, "tags": [
            {"name": "temperature_actual", "node_id": f"ns=2;s={machine_id}.temperature_actual"},
            {"name": "machine_state", "node_id": f"ns=2;s={machine_id}.machine_state"},
        ]})
    config = {
        "tenant_id": TENANT_A,
        "factory_id": FACTORY,
        "gateway_id": GATEWAY,
        "source": "opcua",
        "transport": "http",
        "backend_url": "http://127.0.0.1:8000",
        "endpoint": endpoint,
        "poll_interval_seconds": 1,
        "timeout_seconds": 3,
        "http_timeout_seconds": 5,
        "http_connect_timeout_seconds": 2,
        "http_read_timeout_seconds": 5,
        "http_write_timeout_seconds": 5,
        "http_pool_timeout_seconds": 2,
        "http_max_connections": 4,
        "http_max_keepalive_connections": 4,
        "batch_size": 10,
        "max_concurrency": 2,
        "live_flush_interval_seconds": 0.2,
        "flush_interval_seconds": 0.5,
        "heartbeat_interval_seconds": 5,
        "metrics_interval_seconds": 10,
        "reconnect_delay_seconds": 0.5,
        "reconnect_max_seconds": 3,
        "sqlite_path": str(sqlite_path),
        "e2e_audit_enabled": True,
        "opcua_disconnect_timeout_seconds": 4,
        "shutdown_collector_timeout_seconds": 12,
        "shutdown_drain_timeout_seconds": 20,
        "shutdown_status_path": str(sqlite_path.with_suffix(".shutdown.json")),
        "machines": machines,
    }
    config_path.write_text(json.dumps(config), encoding="utf-8")
    config_path.chmod(0o600)


def sqlite_in_flight_count(path: Path) -> int:
    if not path.is_file():
        return 0
    try:
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2) as db:
            return int(db.execute("SELECT count(*) FROM outbound WHERE lease_until>?", (time.time(),)).fetchone()[0])
    except sqlite3.OperationalError:
        return 0


def collect_run_rows(engine, started_at: datetime):
    from sqlalchemy import select
    from sqlalchemy.orm import Session
    from backend.app.models import GatewayHealth, Telemetry, TelemetryIngestionReceipt

    with Session(engine) as db:
        telemetry = db.scalars(select(Telemetry).where(
            Telemetry.tenant_id == TENANT_A,
            Telemetry.factory_id == FACTORY,
            Telemetry.gateway_id == GATEWAY,
            Telemetry.gateway_received_at >= started_at,
            Telemetry.source == "opcua",
        ).order_by(Telemetry.gateway_received_at)).all()
        receipts = db.scalars(select(TelemetryIngestionReceipt.message_id).where(
            TelemetryIngestionReceipt.tenant_id == TENANT_A,
            TelemetryIngestionReceipt.factory_id == FACTORY,
            TelemetryIngestionReceipt.gateway_id == GATEWAY,
            TelemetryIngestionReceipt.accepted_at >= started_at,
        )).all()
        health_ids = db.scalars(select(GatewayHealth.id).where(
            GatewayHealth.tenant_id == TENANT_A,
            GatewayHealth.gateway_id == GATEWAY,
            GatewayHealth.observed_at >= started_at,
        )).all()
    return telemetry, set(receipts), set(health_ids)


async def exercise_path(report: dict, cleanup, token: str, tmp: Path) -> None:
    import httpx
    from sqlalchemy import create_engine
    from simulator.server import FactorySimulator
    from gateway.core import StoreAndForward

    endpoint = f"opc.tcp://127.0.0.1:{free_port()}/freeopcua/server/"
    sqlite_path = tmp / "ci-gateway.sqlite3"
    config_path = tmp / "ci-gateway.json"
    status_path = sqlite_path.with_suffix(".shutdown.json")
    gateway_config(endpoint, sqlite_path, config_path)
    gateway_config_values = json.loads(config_path.read_text(encoding="utf-8"))
    parent_shutdown_budget = shutdown_budget(gateway_config_values)
    report["shutdown_parent_budget_seconds"] = parent_shutdown_budget
    async with httpx.AsyncClient(timeout=3) as client:
        response = await client.get("http://127.0.0.1:8000/ready")
        response.raise_for_status()
        report["fastapi_ready"] = True

    simulator = FactorySimulator(seed=231)
    for machine, machine_id in zip(simulator.machines, MACHINES):
        machine.machine_id = machine_id
    await simulator.start(endpoint)
    report["simulator_started"] = True
    tick_stop = asyncio.Event()

    async def tick():
        while not tick_stop.is_set():
            await simulator.step()
            try:
                await asyncio.wait_for(tick_stop.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass

    ticker = asyncio.create_task(tick())
    gateway_env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(ROOT),
        "APP_ENV": "cloud_test",
        "PYTHONUNBUFFERED": "1",
        "GATEWAY_TOKEN": token,
        "GATEWAY_LOG_LEVEL": "INFO",
    }
    proc = None
    gateway_log_path = tmp / "gateway.log"
    gateway_log_path.touch(mode=0o600)
    gateway_log = gateway_log_path.open("wb")
    engine = None
    started_at = datetime.now(timezone.utc)
    start_mono = time.monotonic()
    report["gateway_sqlite_queue_start"] = 0
    shutdown_requested_at = None
    production_stopped = False
    try:
        proc = subprocess.Popen(
            [sys.executable, str(ROOT / "gateway/core.py"), "--config", str(config_path)],
            cwd=ROOT, env=gateway_env, stdin=subprocess.DEVNULL,
            stdout=gateway_log, stderr=subprocess.STDOUT,
        )
        report["gateway_started"] = True
        opcua_pool_size = int(os.environ.get("ERPSON_DB_OPCUA_POOL_SIZE", "1"))
        opcua_max_overflow = int(os.environ.get("ERPSON_DB_OPCUA_MAX_OVERFLOW", "0"))
        if opcua_pool_size != 1 or opcua_max_overflow != 0:
            raise RuntimeError("The optional OPC UA subprocess runtime pool is fixed at one connection with no overflow.")
        opcua_application_name = os.environ.get("ERPSON_DB_ADDITIONAL_RUNTIME_APPLICATION_NAME", "")
        if not re.fullmatch(r"erp-son-ci-opcua-[0-9a-f]{12}", opcua_application_name):
            raise RuntimeError("The optional OPC UA subprocess requires its unique bounded connection label.")
        engine = create_engine(os.environ["DATABASE_URL"],
            connect_args={"connect_timeout": int(os.environ.get("ERPSON_DB_CONNECT_TIMEOUT_SECONDS", "10")),
                "application_name": opcua_application_name},
            pool_size=opcua_pool_size, max_overflow=opcua_max_overflow,
            pool_timeout=float(os.environ.get("ERPSON_DB_POOL_TIMEOUT_SECONDS", "30")),
            pool_pre_ping=True, pool_recycle=1800, pool_reset_on_return="rollback")
        from backend.app.runtime_connection_registry import attach_runtime_engine_registry
        attach_runtime_engine_registry(engine, "opcua_e2e", opcua_application_name)
        deadline = time.monotonic() + 45
        telemetry_rows = []
        receipt_ids: set[str] = set()
        health_ids: set[str] = set()
        target_messages = 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError("gateway_process_exited_before_shutdown")
            telemetry_rows, receipt_ids, health_ids = await asyncio.to_thread(collect_run_rows, engine, started_at)
            cleanup.record([{"message_id": row.message_id} for row in telemetry_rows])
            cleanup.record_health_ids(health_ids)
            by_machine = {row.machine_id for row in telemetry_rows if row.source == "opcua"}
            if by_machine == set(MACHINES) and len({row.message_id for row in telemetry_rows}) >= target_messages:
                # Quiesce the simulator's producer first. Gateway SIGTERM then stops polling and
                # drains the durable queue; the former order kept adding data during termination.
                tick_stop.set()
                await ticker
                production_stopped = True
                report["_production_stopped"] = True
                break
            await asyncio.sleep(0.25)
        if not production_stopped:
            report["failure"] = "message_target_timeout"
    finally:
        if not tick_stop.is_set():
            tick_stop.set()
        await asyncio.gather(ticker, return_exceptions=True)
        production_stopped = production_stopped or ticker.done()
        report["_production_stopped"] = production_stopped
        report["in_flight_messages_at_shutdown"] = sqlite_in_flight_count(sqlite_path)
        if proc is not None and proc.poll() is None:
            import signal
            shutdown_requested_at = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=parent_shutdown_budget)
            except subprocess.TimeoutExpired:
                report["_forced_termination"] = True
                proc.kill()
                proc.wait(timeout=5)
        report["gateway_exit_code"] = proc.returncode if proc is not None else None
        report["gateway_process_exit_zero"] = proc is not None and proc.returncode == 0
        if shutdown_requested_at is not None:
            report["_observed_shutdown_duration_seconds"] = round(time.monotonic() - shutdown_requested_at, 3)
        gateway_log.close()

        status = {}
        if status_path.is_file():
            try:
                status = json.loads(status_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                status = {}
        observed = report.get("_observed_shutdown_duration_seconds")
        elapsed = observed if isinstance(observed, (int, float)) else None
        stage_map = sanitized_shutdown_stages(status.get("shutdown_stages"))
        stage_map["process_exited"] = {
            "completed": proc is not None and proc.poll() is not None,
            "elapsed_seconds": elapsed,
            "duration_seconds": 0.0 if proc is not None and proc.poll() is not None else None,
        }
        status["shutdown_stages"] = stage_map
        status["gateway_exit_code"] = report["gateway_exit_code"]
        status["shutdown_stages"] = stage_map
        try:
            temp_status = status_path.with_suffix(status_path.suffix + ".parent.tmp")
            temp_status.write_text(json.dumps(status, sort_keys=True), encoding="utf-8")
            temp_status.chmod(0o600)
            temp_status.replace(status_path)
        except OSError:
            pass
        report["shutdown_stages"] = stage_map
        failure_stage = status.get("shutdown_failure_stage")
        if report.get("_forced_termination") and failure_stage not in SHUTDOWN_STAGE_KEYS:
            failure_stage = next((name for name in SHUTDOWN_STAGE_KEYS
                                  if name != "process_exited" and not stage_map[name]["completed"]), None)
        report["shutdown_failure_stage"] = failure_stage if failure_stage in SHUTDOWN_STAGE_KEYS else None
        report["opcua_disconnect_fallback"] = status.get("opcua_disconnect_fallback") is True
        report["shutdown_reason"] = "forced_termination" if report.get("_forced_termination") else status.get("shutdown_reason", "status_unavailable")
        report["shutdown_duration_seconds"] = status.get("shutdown_duration_seconds")
        report["queue_drain_duration_seconds"] = status.get("queue_drain_duration_seconds")
        report["gateway_sqlite_queue_start"] = status.get("queue_start", 0)

        if engine is not None:
            # Inventory after the gateway exits but before the scoped compensating cleanup.
            try:
                final_rows, _final_receipts, final_health = await asyncio.to_thread(collect_run_rows, engine, started_at)
                cleanup.record([{"message_id": row.message_id} for row in final_rows])
                cleanup.record_health_ids(final_health)
            except Exception:
                report["_cleanup_inventory_complete"] = False
                if report.get("failure") is None:
                    report["failure"] = "post_run_inventory_failed"
        tick_stop.set()
        await simulator.stop()

    # Inspect the actual durable queue and transactionally recorded gateway audit. It is not
    # inferred from the number of rows that happened to reach PostgreSQL.
    store = StoreAndForward(str(sqlite_path), audit_enabled=True)
    queue_stats = store.metrics()
    queue_ids = store.queue_ids()
    audit = store.audit_summary()
    store.close()
    report["gateway_sqlite_queue_end"] = int(queue_stats["pending"])
    report["gateway_sqlite_error_queue_end"] = int(queue_stats["error_queue"])
    report["gateway_sqlite_blocked_end"] = int(queue_stats["blocked_pending"])
    report["pending_messages"] = int(queue_stats["pending"])
    report["in_flight_messages"] = int(queue_stats["in_flight"])
    report["total_generated_messages"] = len(audit["generated_ids"])
    report["acknowledged_messages"] = len(audit["acknowledged_ids"])
    report["retry_count"] = audit["retry_count"]
    report["duplicate_count"] = audit["duplicate_count"]
    report["duplicate_enqueue_count"] = audit["duplicate_enqueue_count"]

    if engine is None:
        report["failed_conditions"] = ["database_inventory_unavailable"]
        report["e2e_passed"] = False
        report["passed"] = False
        return
    telemetry_rows, receipt_ids, health_ids = await asyncio.to_thread(collect_run_rows, engine, started_at)
    telemetry_ids = {str(row.message_id) for row in telemetry_rows}
    generated_ids = audit["generated_ids"]
    acknowledged_ids = audit["acknowledged_ids"]
    cleanup.record([{"message_id": item} for item in telemetry_ids])
    cleanup.record_health_ids(health_ids)
    machines_seen = {row.machine_id for row in telemetry_rows}
    report["telemetry_count"] = len(telemetry_rows)
    report["receipt_count"] = len(receipt_ids)
    report["unique_telemetry_ids"] = len(telemetry_ids)
    report["unique_receipt_ids"] = len(receipt_ids)
    report["machine_count"] = len(machines_seen)
    report["source_opcua_only"] = bool(telemetry_rows) and all(
        row.source == "opcua" and isinstance(row.values_json, dict)
        and isinstance(row.values_json.get("temperature_actual"), (int, float))
        for row in telemetry_rows
    )
    report["message_id_integrity"] = bool(generated_ids) and (
        generated_ids == telemetry_ids == receipt_ids == acknowledged_ids
    )
    report["lost_unaccounted_messages"] = len(generated_ids - telemetry_ids - queue_ids)
    persistence_ms = []
    for row in telemetry_rows:
        if row.gateway_received_at and row.received_at:
            persistence_ms.append(max(0.0, (row.received_at - row.gateway_received_at).total_seconds() * 1000))
    report["opcua_to_db_persist_ms_p50"] = percentile(persistence_ms, 0.50)
    report["opcua_to_db_persist_ms_p95"] = percentile(persistence_ms, 0.95)
    report["duration_seconds"] = round(time.monotonic() - start_mono, 3)
    failed_conditions = []
    if not production_stopped: failed_conditions.append("producer_not_quiesced")
    if report.get("_forced_termination"): failed_conditions.append("gateway_shutdown_timeout_forced")
    if not report["gateway_process_exit_zero"]: failed_conditions.append("gateway_process_exit_nonzero")
    if report.get("shutdown_reason") != "signal_sigterm": failed_conditions.append("shutdown_signal_not_recorded")
    if not isinstance(report.get("shutdown_duration_seconds"), (int, float)):
        failed_conditions.append("shutdown_duration_unmeasured")
    if not isinstance(report.get("queue_drain_duration_seconds"), (int, float)):
        failed_conditions.append("queue_drain_duration_unmeasured")
    if not all(report["shutdown_stages"].get(name, {}).get("completed") is True
               for name in SHUTDOWN_STAGE_KEYS):
        failed_conditions.append("shutdown_stage_incomplete")
    if not machines_seen == set(MACHINES): failed_conditions.append("machine_coverage_mismatch")
    if not report["source_opcua_only"]: failed_conditions.append("source_or_payload_mismatch")
    if not report["message_id_integrity"]: failed_conditions.append("generated_persisted_receipt_ack_id_mismatch")
    if report["gateway_sqlite_queue_end"] != 0: failed_conditions.append("pending_queue_not_drained")
    if report["gateway_sqlite_error_queue_end"] != 0: failed_conditions.append("error_queue_not_empty")
    if report["gateway_sqlite_blocked_end"] != 0: failed_conditions.append("blocked_queue_not_empty")
    if report["in_flight_messages"] != 0: failed_conditions.append("in_flight_messages_remain")
    if report["lost_unaccounted_messages"] != 0: failed_conditions.append("generated_ids_unaccounted")
    if report.get("failure") == "message_target_timeout": failed_conditions.append("message_target_timeout")
    report["failed_conditions"] = failed_conditions
    report["e2e_passed"] = not failed_conditions
    report["passed"] = report["e2e_passed"]
    engine.dispose()
    if not report["e2e_passed"]:
        report["failure"] = "e2e_assertion_failed"


def main() -> int:
    started = time.monotonic()
    report = {
        "test": "opcua_gateway_sqlite_fastapi_supabase",
        "project_ref": PROJECT_REF,
        "duration_seconds": 0,
        "simulator_started": False,
        "gateway_started": False,
        "fastapi_ready": False,
        "gateway_process_exit_zero": False,
        "gateway_exit_code": None,
        "shutdown_reason": None,
        "shutdown_duration_seconds": None,
        "queue_drain_duration_seconds": None,
        "shutdown_parent_budget_seconds": None,
        "shutdown_stages": sanitized_shutdown_stages({}),
        "shutdown_failure_stage": None,
        "opcua_disconnect_fallback": False,
        "total_generated_messages": 0,
        "unique_telemetry_ids": 0,
        "unique_receipt_ids": 0,
        "acknowledged_messages": 0,
        "pending_messages": None,
        "in_flight_messages": None,
        "in_flight_messages_at_shutdown": None,
        "retry_count": 0,
        "duplicate_count": 0,
        "duplicate_enqueue_count": 0,
        "lost_unaccounted_messages": None,
        "telemetry_count": 0,
        "receipt_count": 0,
        "machine_count": 0,
        "source_opcua_only": False,
        "message_id_integrity": False,
        "gateway_sqlite_queue_start": 0,
        "gateway_sqlite_queue_end": None,
        "gateway_sqlite_error_queue_end": None,
        "gateway_sqlite_blocked_end": None,
        "opcua_to_db_persist_ms_p50": None,
        "opcua_to_db_persist_ms_p95": None,
        "cleanup_attempted": False,
        "cleanup_succeeded": None,
        "e2e_passed": False,
        "failed_conditions": [],
        "passed": False,
        "failure": None,
    }
    cleanup = None
    engine = None
    try:
        if os.getenv("ERPSON_CLOUD_TEST_ENABLE") != "1" or os.getenv("ERPSON_SUPABASE_PROJECT_REF") != PROJECT_REF:
            raise RuntimeError("preflight_scope_blocked")
        token = os.getenv("GATEWAY_TOKEN", "")
        if len(token) < 32 or not os.getenv("DATABASE_URL") or not os.getenv("ERPSON_FIXTURE_DATABASE_URL"):
            raise RuntimeError("cloud_credentials_missing")
        # FixtureCleanup performs read-only grants/RLS/ownership/token/heartbeat checks before
        # simulator or Gateway starts. It does not insert/delete unless run IDs are recorded.
        from scripts.phase231_mac_benchmark import FixtureCleanup
        config = {"tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY,
                  "machines": [{"machine_id": item, "tags": []} for item in MACHINES]}
        cleanup = FixtureCleanup(config, token, "phase231_ci")
        report["cleanup_attempted"] = True
        with tempfile.TemporaryDirectory(prefix="phase231-opcua-e2e-") as temp_dir:
            asyncio.run(exercise_path(report, cleanup, token, Path(temp_dir)))
    except Exception as exc:
        safe_failures = {"preflight_scope_blocked", "cloud_credentials_missing",
                         "gateway_process_exited_before_shutdown", "message_target_timeout",
                         "post_run_inventory_failed"}
        report["failure"] = str(exc) if str(exc) in safe_failures else type(exc).__name__
        report["failed_conditions"] = [report["failure"]]
        report["e2e_passed"] = False
        report["passed"] = False
    finally:
        if cleanup is not None:
            try:
                cleanup_result = bool(cleanup.cleanup())
                report["cleanup_succeeded"] = cleanup_result and report.get("_cleanup_inventory_complete", True)
            except Exception:
                report["cleanup_succeeded"] = False
        report["duration_seconds"] = round(time.monotonic() - started, 3)
        path = Path(os.getenv("ERPSON_CLOUD_E2E_REPORT", "/tmp/cloud-opcua-e2e.json"))
        path.parent.mkdir(parents=True, exist_ok=True)
        sanitized = {key: report.get(key) for key in REPORT_KEYS}
        path.write_text(json.dumps(sanitized, indent=2, sort_keys=True), encoding="utf-8")
        path.chmod(0o600)
        print(json.dumps(sanitized, sort_keys=True))
    return 0 if report["passed"] and report["cleanup_succeeded"] is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
