"""Phase 2.3.2 secret-free full Gateway backlog regression on disposable PostgreSQL 17."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, select, text
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))


class ApiFaultAndDelayASGI:
    """Fault injection wrapping the real FastAPI app; no replacement ingest route."""
    def __init__(self, app):
        self.app = app
        self.fail_next_batch = 0
        self.partial_ack_message_id = None
        self.response_delays: list[float] = []
        self.response_delay_cycle: tuple[float, ...] = ()
        self.response_delay_index = 0
        self.observed_delays: list[float] = []
        self.response_summaries: list[dict] = []

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        if path == "/api/telemetry/ingest/batch" and self.fail_next_batch:
            self.fail_next_batch -= 1
            body = b'{"detail":"temporary test transport failure"}'
            await send({"type": "http.response.start", "status": 503,
                        "headers": [(b"content-type", b"application/json"),
                                    (b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
            self.response_summaries.append({"status": 503, "result_statuses": []})
            return
        messages = []
        async def capture(message):
            messages.append(message)
        await self.app(scope, receive, capture)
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
        if delay:
            await asyncio.sleep(delay)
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


@pytest.fixture(scope="module")
def real_api_postgres(tmp_path_factory):
    if os.getenv("ERPSON_PG_TEST_ENABLE") != "1" or not os.getenv("ERPSON_PG_TEST_URL"):
        pytest.skip("requires disposable PostgreSQL 17 and ERPSON_PG_TEST_ENABLE=1")
    from sqlalchemy.engine import make_url
    from backend.app.database import Base, instrument_pool
    from backend.app import main
    from backend.app.models import Factory, Gateway, Machine, PlcDevice, Tenant
    from backend.scripts.cloud_ci_roles import FACTORY, GATEWAY, MACHINES, PLC, TENANT_A

    admin_url = make_url(os.environ["ERPSON_PG_TEST_URL"])
    admin = create_engine(admin_url, pool_pre_ping=True)
    suffix = uuid4().hex[:12]
    schema, role = f"phase232_{suffix}", f"phase232_{suffix}"
    password, app_name = uuid4().hex + uuid4().hex, "erp-son-ci-api-" + suffix
    token = "phase232-disposable-gateway-token-" + uuid4().hex
    tmp = tmp_path_factory.mktemp("gateway-backlog-postgres")
    registry = tmp / "runtime-connections.jsonl"
    with admin.begin() as connection:
        connection.exec_driver_sql(f'CREATE ROLE "{role}" LOGIN PASSWORD \'{password}\' CONNECTION LIMIT 4')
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
    RuntimeSession = sessionmaker(bind=runtime_engine, expire_on_commit=False)
    old_values = (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN,
                  main._test_db_rtt_ms, os.environ.get("ERPSON_DB_PROCESS_LABEL"),
                  os.environ.get("ERPSON_DB_API_APPLICATION_NAME"),
                  os.environ.get("ERPSON_DB_APPLICATION_NAME"),
                  os.environ.get("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"))
    os.environ["ERPSON_DB_PROCESS_LABEL"] = "cloud_api"
    os.environ["ERPSON_DB_API_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_DB_APPLICATION_NAME"] = app_name
    os.environ["ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE"] = str(registry)
    main.engine, main.SessionLocal = runtime_engine, RuntimeSession
    main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms = "cloud_test", token, 0
    instrument_pool(runtime_engine, pool_size=3, max_overflow=0, pool_timeout=20, connect_timeout=5)

    state = ApiFaultAndDelayASGI(main.app)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = int(sock.getsockname()[1])
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(state, host="127.0.0.1", port=port,
                                           log_level="error", lifespan="off"))
    server_thread = threading.Thread(target=server.run, daemon=True)
    server_thread.start()
    deadline = time.monotonic() + 15
    import httpx
    api_url = f"http://127.0.0.1:{port}"
    while time.monotonic() < deadline:
        try:
            response = httpx.get(api_url + "/ready", timeout=1)
            if response.status_code == 200:
                break
        except Exception:
            time.sleep(.05)
    else:
        raise AssertionError("disposable actual FastAPI app did not become ready")
    try:
        yield {"admin": admin, "admin_engine": admin_schema, "AdminSession": AdminSession,
               "runtime_engine": runtime_engine, "RuntimeSession": RuntimeSession,
               "role": role, "schema": schema, "token": token, "app_name": app_name,
               "api_url": api_url, "state": state, "server": server, "server_thread": server_thread,
               "registry": registry, "main": main, "machine_ids": tuple(MACHINES),
               "tenant_id": TENANT_A, "factory_id": FACTORY, "gateway_id": GATEWAY}
    finally:
        server.should_exit = True
        server_thread.join(timeout=10)
        runtime_engine.dispose()
        admin_schema.dispose()
        with admin.begin() as connection:
            connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            connection.exec_driver_sql(f'DROP ROLE "{role}"')
        admin.dispose()
        (main.engine, main.SessionLocal, main.APP_ENV, main.GATEWAY_TOKEN, main._test_db_rtt_ms,
         old_label, old_expected, old_application, old_registry) = old_values
        for key, value in (("ERPSON_DB_PROCESS_LABEL", old_label),
                           ("ERPSON_DB_API_APPLICATION_NAME", old_expected),
                           ("ERPSON_DB_APPLICATION_NAME", old_application),
                           ("ERPSON_CLOUD_RUNTIME_CONNECTIONS_FILE", old_registry)):
            if value is None: os.environ.pop(key, None)
            else: os.environ[key] = value


def _payload(message_id: str, machine_id: str, ctx, *, stamp=None) -> dict:
    now = datetime.now(timezone.utc)
    return {"schema_version": 1, "message_id": message_id,
            "tenant_id": ctx["tenant_id"], "factory_id": ctx["factory_id"],
            "gateway_id": ctx["gateway_id"], "machine_id": machine_id,
            "timestamp": (stamp or now).isoformat(), "gateway_received_at": now.isoformat(),
            "source": "opcua", "quality": "GOOD",
            "values": {"temperature_actual": 710.0, "temperature_target": 750.0,
                       "machine_state": "running"}}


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
    finally:
        stop_watch.set(); watcher.join(timeout=5)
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
    stage_evidence = timing_aggregates(result["sqlite"])
    assert stage_evidence["clock_or_stamp_anomaly_count"] == 0
    assert stage_evidence["source_read_without_durable_enqueue_count"] == 0
    assert stage_evidence["source_read_message_count"] == report["live_source_count"]
    assert stage_evidence["server_receive_timestamp_count"] == report["total_source_ids"]
    assert {"api_authentication_ms", "api_pool_acquisition_ms", "api_transaction_execution_ms", "api_commit_ms"} <= set(stage_evidence["api_reported_stage_durations_ms"])
    assert result["sqlite"]["live_source_manifest_count"] == report["live_source_count"]
    assert stage_evidence["manifest_source_witness_mismatch_count"] == 0
    if slow_success_profile:
        slow_evidence = {"response_delay_seconds_observed": sorted(set(ctx["state"].observed_delays)),
            "demoted_message_count": stage_evidence["demoted_message_count"],
            "live_ack_delay_over_10s_count": stage_evidence["delays"]["over_10s"],
            "live_source_to_ack_p95_ms": stage_evidence["stages"]["source_sample_to_ack_ms"]["p95"],
            "live_delivery_claim_count": stage_evidence["delivery_claimed_by_lane"]["live"],
            "retry_count": report["retry_count"], "http_errors": report["http_errors"]}
        if os.getenv("GITHUB_ACTIONS") == "true":
            print("::notice title=slow-success aggregate evidence::" + json.dumps(slow_evidence, sort_keys=True))
        assert {3.0, 4.0, 6.0} <= set(ctx["state"].observed_delays), slow_evidence
        assert stage_evidence["demoted_message_count"] == 0, slow_evidence
        assert stage_evidence["delays"]["over_10s"] == 0, slow_evidence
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
