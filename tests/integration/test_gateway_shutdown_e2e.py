"""Disposable PostgreSQL + real OPC UA simulator regressions for Gateway shutdown/recovery."""
from __future__ import annotations
from gateway_test_process import launch_gateway

import asyncio
import json
import os
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def pg_shutdown_schema():
    if os.getenv("ERPSON_PG_TEST_ENABLE") != "1" or not os.getenv("ERPSON_PG_TEST_URL"):
        pytest.skip("Requires the explicitly enabled disposable PostgreSQL 17 service")
    engine = create_engine(os.environ["ERPSON_PG_TEST_URL"], pool_pre_ping=True)
    schema = "gateway_shutdown_" + uuid.uuid4().hex[:14]
    with engine.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    scoped = create_engine(os.environ["ERPSON_PG_TEST_URL"], pool_pre_ping=True,
                           connect_args={"options": f"-csearch_path={schema}"})
    from backend.app.database import Base
    from backend.app import main
    old_session, old_env, old_rtt = main.SessionLocal, main.APP_ENV, main._test_db_rtt_ms
    Session = sessionmaker(bind=scoped, expire_on_commit=False)
    main.SessionLocal, main.APP_ENV, main._test_db_rtt_ms = Session, "test", 0
    event.listen(scoped, "before_cursor_execute", main._measure_ingest_sql_start)
    event.listen(scoped, "after_cursor_execute", main._measure_ingest_sql_end)
    try:
        Base.metadata.create_all(scoped)
        main.ensure_local_demo_seed()
        yield {"engine": scoped, "session": Session, "main": main, "schema": schema}
    finally:
        main.SessionLocal, main.APP_ENV, main._test_db_rtt_ms = old_session, old_env, old_rtt
        event.remove(scoped, "before_cursor_execute", main._measure_ingest_sql_start)
        event.remove(scoped, "after_cursor_execute", main._measure_ingest_sql_end)
        scoped.dispose()
        with engine.begin() as conn:
            conn.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
        engine.dispose()
TOKEN = "local-disposable-gateway-test-token"
TENANT, FACTORY, GATEWAY = "demo-tenant", "demo-factory", "demo-gateway"
MACHINES = ("furnace-melt-01", "furnace-hold-01", "furnace-homo-01")


@pytest.fixture(scope="module")
def local_ingest_server(pg_shutdown_schema):
    """Run the real batch persistence function over local HTTP; no cloud credentials/network."""
    from fastapi import FastAPI, Header, HTTPException
    import uvicorn

    state = SimpleNamespace(delay=0.0, unavailable=False, drop_first_response=False,
                            request_started=threading.Event(), request_count=0, lock=threading.Lock())
    app = FastAPI()

    @app.get("/ready")
    async def ready():
        return {"ready": True}

    @app.post("/api/telemetry/ingest/batch")
    async def ingest(body: dict, x_gateway_token: str | None = Header(default=None)):
        if x_gateway_token != TOKEN:
            raise HTTPException(401)
        with state.lock:
            state.request_count += 1
            request_number = state.request_count
            unavailable, delay, drop_response = state.unavailable, state.delay, state.drop_first_response
            if drop_response:
                state.drop_first_response = False
        state.request_started.set()
        if unavailable:
            raise HTTPException(503)
        if delay:
            await asyncio.sleep(delay)
        from backend.app.main import TelemetryIn, persist_batch_sync
        messages = [TelemetryIn.model_validate(item) for item in body["messages"]]
        results = await asyncio.to_thread(persist_batch_sync, messages)
        if drop_response and request_number == 1:
            # Commit succeeded, response was lost: retry must be idempotently ACKed as duplicate.
            raise HTTPException(503)
        return {"results": results, "accepted_count": sum(bool(row.get("accepted")) for row in results),
                "rejected_count": sum(not bool(row.get("accepted")) for row in results),
                "performance": {"persistence_ms": 1.0, "db_execute_ms": 1.0,
                                "db_transaction_ms": 1.0, "sql_statements": 8}}

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="error", lifespan="off"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not server.started:
        time.sleep(0.02)
    assert server.started
    state.url = f"http://127.0.0.1:{port}"
    try:
        yield state
    finally:
        server.should_exit = True
        thread.join(timeout=5)


def _config(path: Path, sqlite_path: Path, endpoint: str, base_url: str, drain: float,
            disconnect_timeout: float = 4.0) -> None:
    machines = [{"machine_id": mid, "tags": [
        {"name": "temperature_actual", "node_id": f"ns=2;s={mid}.temperature_actual"},
        {"name": "machine_state", "node_id": f"ns=2;s={mid}.machine_state"},
    ]} for mid in MACHINES]
    config = {
        "tenant_id": TENANT, "factory_id": FACTORY, "gateway_id": GATEWAY,
        "source": "opcua", "transport": "http", "backend_url": base_url,
        "endpoint": endpoint, "poll_interval_seconds": 0.15,
        "timeout_seconds": 2, "http_timeout_seconds": 2,
        "http_connect_timeout_seconds": 0.5, "http_read_timeout_seconds": 2,
        "http_write_timeout_seconds": 1, "http_pool_timeout_seconds": 0.5,
        "http_max_connections": 4, "http_max_keepalive_connections": 4,
        "batch_size": 6, "max_concurrency": 2,
        "live_flush_interval_seconds": 0.05, "flush_interval_seconds": 0.1,
        "heartbeat_interval_seconds": 30, "metrics_interval_seconds": 30,
        "reconnect_delay_seconds": 0.1, "reconnect_max_seconds": 1,
        "sqlite_path": str(sqlite_path), "e2e_audit_enabled": True,
        "opcua_disconnect_timeout_seconds": disconnect_timeout,
        "shutdown_collector_timeout_seconds": 12,
        "shutdown_drain_timeout_seconds": drain,
        "shutdown_status_path": str(sqlite_path.with_suffix(".shutdown.json")),
        "machines": machines,
    }
    path.write_text(json.dumps(config), encoding="utf-8")
    path.chmod(0o600)


def _start_gateway(config_path: Path, disconnect_delay: float = 0.0) -> subprocess.Popen:
    patch_dir = config_path.parent / "subprocess-patches"
    if disconnect_delay > 0:
        patch_dir.mkdir(exist_ok=True)
        patch_source = chr(10).join((
            "import asyncio, os",
            "from asyncua import Client",
            "_disconnect = Client.disconnect",
            "async def _delayed_disconnect(self):",
            "    await asyncio.sleep(float(os.environ['ERPSON_TEST_DISCONNECT_DELAY']))",
            "    await _disconnect(self)",
            "Client.disconnect = _delayed_disconnect",
            "",
        ))
        (patch_dir / "sitecustomize.py").write_text(patch_source, encoding="utf-8")
    pythonpath = os.pathsep.join(([str(patch_dir)] if disconnect_delay > 0 else []) + [str(ROOT)])
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": pythonpath,
           "APP_ENV": "cloud_test", "PYTHONUNBUFFERED": "1",
           "GATEWAY_TOKEN": TOKEN, "GATEWAY_LOG_LEVEL": "CRITICAL",
           "ERPSON_TEST_DISCONNECT_DELAY": str(disconnect_delay)}
    return launch_gateway([sys.executable, str(ROOT / "gateway/core.py"), "--config", str(config_path)],
                            cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


async def _wait_for_async(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await asyncio.to_thread(predicate):
            return True
        await asyncio.sleep(0.04)
    return await asyncio.to_thread(predicate)


def _queue(path: Path):
    from gateway.core import StoreAndForward
    store = StoreAndForward(str(path), audit_enabled=True)
    result = (store.metrics(), store.queue_ids(), store.audit_summary())
    store.close()
    return result


def _live_sqlite_count(path: Path, query: str, params: tuple = ()) -> int:
    if not path.is_file():
        return 0
    try:
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2) as db:
            return int(db.execute(query, params).fetchone()[0])
    except sqlite3.OperationalError:
        return 0


def _assert_shutdown_stages(status: dict) -> None:
    stages = status.get("shutdown_stages", {})
    required = (
        "signal_received", "collector_stopped", "drain_started", "drain_finished",
        "sender_workers_stopped", "heartbeat_stopped", "opcua_disconnected",
        "http_client_closed", "sqlite_closed", "main_coroutine_finished",
        "asyncio_run_shutdown_started", "default_executor_shutdown", "process_exited",
    )
    assert all(stages.get(name, {}).get("completed") is True for name in required), stages
    assert all(isinstance(stages[name].get("elapsed_seconds"), (int, float)) for name in required)


def _persisted_ids(pg_shutdown_schema, ids: set[str]):
    from backend.app.models import Telemetry, TelemetryIngestionReceipt
    Session = pg_shutdown_schema["session"]
    with Session() as db:
        telemetry = set(db.scalars(select(Telemetry.message_id).where(Telemetry.message_id.in_(ids))).all()) if ids else set()
        receipts = set(db.scalars(select(TelemetryIngestionReceipt.message_id).where(
            TelemetryIngestionReceipt.message_id.in_(ids))).all()) if ids else set()
    return telemetry, receipts


async def _run_simulated_gateway(tmp_path: Path, server, stop_during_generation=False,
                                 target_messages=9, timeout=12, drain=5,
                                 disconnect_delay=0.0, disconnect_timeout=4.0):
    from simulator.server import FactorySimulator
    tmp_path.mkdir(parents=True, exist_ok=True)
    from gateway.core import StoreAndForward

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    endpoint = f"opc.tcp://127.0.0.1:{port}/freeopcua/server/"
    simulator = FactorySimulator(seed=231)
    await simulator.start(endpoint)
    sim_stop = asyncio.Event()

    async def tick():
        while not sim_stop.is_set():
            await simulator.step()
            try:
                await asyncio.wait_for(sim_stop.wait(), timeout=0.08)
            except asyncio.TimeoutError:
                pass

    ticker = asyncio.create_task(tick())
    sqlite_path = tmp_path / "gateway.sqlite3"
    config_path = tmp_path / "gateway.json"
    _config(config_path, sqlite_path, endpoint, server.url, drain, disconnect_timeout)
    with server.lock:
        server.request_count = 0
        server.request_started.clear()
    proc = _start_gateway(config_path, disconnect_delay=disconnect_delay)
    in_flight_before_shutdown = None
    try:
        assert await _wait_for_async(lambda: proc.poll() is not None or
                                     _live_sqlite_count(sqlite_path,
                                         "SELECT count(DISTINCT message_id) FROM gateway_audit WHERE event='generated'") >= target_messages, timeout)
        assert proc.poll() is None
        if stop_during_generation:
            # Signal while the OPC UA producer is still changing values; Gateway must quiesce its
            # collector itself, then drain all rows already committed to its SQLite queue.
            in_flight_before_shutdown = _live_sqlite_count(
                sqlite_path, "SELECT count(*) FROM outbound WHERE lease_until>?", (time.time(),))
            proc.terminate()
        else:
            sim_stop.set()
            await ticker
            if target_messages <= 0:
                assert await asyncio.to_thread(server.request_started.wait, timeout)
            in_flight_before_shutdown = _live_sqlite_count(
                sqlite_path, "SELECT count(*) FROM outbound WHERE lease_until>?", (time.time(),))
            proc.terminate()
        try:
            await asyncio.to_thread(proc.wait, timeout=timeout + drain + 5)
        except subprocess.TimeoutExpired:
            proc.kill()
            await asyncio.to_thread(proc.wait, timeout=5)
            raise AssertionError("gateway did not finish its bounded graceful shutdown")
        if not sim_stop.is_set():
            sim_stop.set()
        await asyncio.gather(ticker, return_exceptions=True)
    finally:
        sim_stop.set()
        await asyncio.gather(ticker, return_exceptions=True)
        if proc.poll() is None:
            proc.terminate()
            try: await asyncio.to_thread(proc.wait, timeout=timeout + drain + 5)
            except subprocess.TimeoutExpired:
                proc.kill(); await asyncio.to_thread(proc.wait, timeout=5)
        await simulator.stop()
    metrics, queued_ids, audit = _queue(sqlite_path)
    status_path = sqlite_path.with_suffix(".shutdown.json")
    status = json.loads(status_path.read_text()) if status_path.is_file() else {}
    status.setdefault("shutdown_stages", {})["process_exited"] = {
        "completed": proc.poll() is not None,
        "elapsed_seconds": status.get("shutdown_duration_seconds"),
        "duration_seconds": 0.0,
    }
    status["in_flight_before_shutdown"] = in_flight_before_shutdown
    return proc.returncode, metrics, queued_ids, audit, status, sqlite_path, config_path


def test_real_opcua_gateway_graceful_and_inflight_shutdown(pg_shutdown_schema, local_ingest_server, tmp_path):
    async def scenario():
        # Normal drain and producer-stop-while-data-is-arriving are separate real simulator runs.
        exit_code, metrics, queued, audit, status, sqlite_path, config = await _run_simulated_gateway(
            tmp_path / "normal", local_ingest_server, target_messages=9)
        assert exit_code == 0 and status["shutdown_reason"] == "signal_sigterm"
        _assert_shutdown_stages(status)
        assert metrics["pending"] == metrics["error_queue"] == metrics["blocked_pending"] == metrics["in_flight"] == 0
        assert queued == set()
        assert audit["generated_ids"] == audit["acknowledged_ids"]
        telemetry, receipts = _persisted_ids(pg_shutdown_schema, audit["generated_ids"])
        assert telemetry == receipts == audit["generated_ids"]
        assert status["queue_end"] == 0 and status["drain_timed_out"] is False

        # Delayed real HTTP response proves SIGTERM waits for an in-flight request/DB commit/ACK.
        local_ingest_server.delay = 0.65
        started = threading.Event()
        local_ingest_server.request_started = started
        code2, metrics2, queued2, audit2, status2, _, _ = await _run_simulated_gateway(
            tmp_path / "delayed", local_ingest_server, target_messages=0, timeout=12, drain=4)
        local_ingest_server.delay = 0
        assert code2 == 0 and not queued2 and metrics2["pending"] == 0
        assert status2["in_flight_before_shutdown"] > 0
        assert audit2["generated_ids"] == audit2["acknowledged_ids"]
        assert status2["queue_drain_duration_seconds"] >= 0
        telemetry2, receipts2 = _persisted_ids(pg_shutdown_schema, audit2["generated_ids"])
        assert telemetry2 == receipts2 == audit2["generated_ids"]

        # Signal Gateway while simulated values are still being produced.
        code3, metrics3, queued3, audit3, status3, _, _ = await _run_simulated_gateway(
            tmp_path / "during-production", local_ingest_server, stop_during_generation=True,
            target_messages=9, timeout=12, drain=4)
        assert code3 == 0 and not queued3 and metrics3["pending"] == 0
        assert status3["shutdown_reason"] == "signal_sigterm"
        assert audit3["generated_ids"] == audit3["acknowledged_ids"]

    asyncio.run(scenario())


def test_connection_loss_preserves_sqlite_rows_restart_recovers_and_duplicate_is_idempotent(
        pg_shutdown_schema, local_ingest_server, tmp_path):
    async def scenario():
        local_ingest_server.unavailable = True
        code, metrics, queued, audit, status, sqlite_path, config_path = await _run_simulated_gateway(
            tmp_path / "recover", local_ingest_server, target_messages=9, timeout=12, drain=1)
        if code != 0 or status.get("drain_timed_out") is not True:
            raise AssertionError(
                "connection-loss shutdown diagnostic: "
                f"exit={code}; pending={metrics.get('pending')}; status={status}"
            )
        assert metrics["pending"] > 0 and queued
        assert audit["generated_ids"] >= queued
        persisted, receipts = _persisted_ids(pg_shutdown_schema, audit["generated_ids"])
        assert persisted == receipts == set()
        assert len(audit["generated_ids"] - queued) == 0

        # Recovery on a new Gateway process uses the same durable SQLite DB and original IDs.
        local_ingest_server.unavailable = False
        from simulator.server import FactorySimulator
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        endpoint = f"opc.tcp://127.0.0.1:{port}/freeopcua/server/"
        simulator = FactorySimulator(seed=231)
        await simulator.start(endpoint)
        # Recovery run keeps the collector active until the restored backlog is drained, then
        # sends SIGTERM. Subsequent OPC UA samples are also independently audited and persisted.
        cfg = json.loads(config_path.read_text())
        cfg["endpoint"] = endpoint
        cfg["poll_interval_seconds"] = 0.2
        config_path.write_text(json.dumps(cfg)); config_path.chmod(0o600)
        proc = _start_gateway(config_path)
        try:
            assert await _wait_for_async(lambda: proc.poll() is not None or
                _live_sqlite_count(sqlite_path, "SELECT count(*) FROM outbound") == 0, 12)
            # Allow in-flight ACK completion; no messages are deleted except authenticated ACKs.
            await asyncio.sleep(0.25)
            proc.terminate()
            await asyncio.to_thread(proc.wait, timeout=15)
        finally:
            if proc.poll() is None:
                proc.terminate(); await asyncio.to_thread(proc.wait, timeout=15)
            await simulator.stop()
        metrics2, queued2, audit2 = _queue(sqlite_path)
        assert proc.returncode == 0 and not queued2 and metrics2["pending"] == 0
        assert audit2["generated_ids"] == audit2["acknowledged_ids"]
        telemetry, receipt_ids = _persisted_ids(pg_shutdown_schema, audit2["generated_ids"])
        assert telemetry == receipt_ids == audit2["generated_ids"]

        # Simulate a committed batch whose HTTP response is lost. Retry is DB-idempotent and
        # receives a duplicate ACK; the local SQLite ID is removed only after that ACK.
        local_ingest_server.drop_first_response = True
        code3, metrics3, queued3, audit3, _, _, _ = await _run_simulated_gateway(
            tmp_path / "duplicate", local_ingest_server, target_messages=6, timeout=14, drain=5)
        assert code3 == 0 and not queued3 and metrics3["pending"] == 0
        assert audit3["duplicate_count"] > 0
        assert audit3["generated_ids"] == audit3["acknowledged_ids"]
        telemetry3, receipts3 = _persisted_ids(pg_shutdown_schema, audit3["generated_ids"])
        assert telemetry3 == receipts3 == audit3["generated_ids"]

        # Force a real Gateway subprocess disconnect to exceed its configured short deadline.
        # The UA client must take its bounded socket-close fallback, then continue normal drain.
        code4, metrics4, queued4, audit4, status4, _, _ = await _run_simulated_gateway(
            tmp_path / "delayed-disconnect", local_ingest_server, target_messages=9,
            timeout=12, drain=5, disconnect_delay=0.7, disconnect_timeout=0.2)
        assert code4 == 0 and not queued4 and metrics4["pending"] == 0
        assert status4["opcua_disconnect_fallback"] is True
        assert status4["shutdown_stages"]["opcua_disconnected"]["completed"] is True
        _assert_shutdown_stages(status4)
        assert audit4["generated_ids"] == audit4["acknowledged_ids"]
        telemetry4, receipts4 = _persisted_ids(pg_shutdown_schema, audit4["generated_ids"])
        assert telemetry4 == receipts4 == audit4["generated_ids"]

    asyncio.run(scenario())
